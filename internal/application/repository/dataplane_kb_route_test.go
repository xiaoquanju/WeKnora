package repository

import (
	"context"
	"testing"
	"time"

	"github.com/Tencent/WeKnora/internal/dataplane"
	"github.com/Tencent/WeKnora/internal/dataplaneid"
	"github.com/Tencent/WeKnora/internal/types"
	"github.com/google/uuid"
	"github.com/stretchr/testify/require"
	"gorm.io/driver/sqlite"
	"gorm.io/gorm"
)

const (
	dedicatedOwner = uint64(10000)
	sharedOwner    = uint64(20000)
)

// mixedCatalog makes dedicatedOwner dedicated and every other tenant shared.
type mixedCatalog struct{}

func (mixedCatalog) Mode(_ context.Context, tenantID uint64) (types.KnowledgeDataPlaneMode, error) {
	if tenantID == dedicatedOwner {
		return types.KnowledgeDataPlaneDedicated, nil
	}
	return types.KnowledgeDataPlaneShared, nil
}

func (mixedCatalog) Store(_ context.Context, tenantID uint64) (*types.TenantDataStore, error) {
	return &types.TenantDataStore{
		TenantID: tenantID, Status: types.DataStoreActive,
		ConnectionConfig: types.ConnectionConfig{Host: "127.0.0.1", Username: "u", Database: "d"},
	}, nil
}

// setupMixedPlanes returns a control plane holding the shared tenant and a
// dedicated plane for dedicatedOwner, each with one KB. reachable controls
// the access policy for request contexts.
func setupMixedPlanes(t *testing.T, reachable *bool) (*gorm.DB, *gorm.DB, dataplane.Router) {
	t.Helper()
	open := func() *gorm.DB {
		db, err := gorm.Open(sqlite.Open(":memory:"), &gorm.Config{})
		require.NoError(t, err)
		require.NoError(t, db.AutoMigrate(
			&types.Knowledge{}, &types.KnowledgeBase{},
			&types.WikiPage{}, &types.WikiPageRevision{}, &types.WikiFolder{}, &types.WikiPageIssue{},
		))
		return db
	}
	control, dedicated := open(), open()
	router := dataplane.NewRouter(control, dataplane.Options{
		Catalog:  mixedCatalog{},
		OpenPool: func(string) (*gorm.DB, error) { return dedicated, nil },
		AccessPolicy: func(context.Context, uint64) (bool, error) {
			return *reachable, nil
		},
	})
	t.Cleanup(router.Close)
	require.NoError(t, control.Create(&types.KnowledgeBase{ID: "kb-ded", Name: "d", TenantID: dedicatedOwner}).Error)
	require.NoError(t, control.Create(&types.KnowledgeBase{ID: "kb-sh", Name: "s", TenantID: sharedOwner}).Error)
	return control, dedicated, router
}

// sharedTenantRequest is an authenticated request from the shared tenant,
// e.g. a member reading a KB shared to it from the dedicated tenant.
func sharedTenantRequest() context.Context {
	ctx := types.WithCaller(context.Background(), types.Caller{TenantID: sharedOwner, UserID: "u"})
	ctx = types.WithExecutionTenant(ctx, sharedOwner)
	return types.WithDataPlaneIDGuard(ctx)
}

func TestWikiRoutesByKnowledgeBaseOwnerWithoutContextTenant(t *testing.T) {
	reachable := true
	control, dedicated, router := setupMixedPlanes(t, &reachable)
	repo := NewWikiPageRepositoryWithRouter(control, router)
	worker := context.Background() // no tenant, no caller

	// No tenant in ctx: the plane must come from the KB owner.
	page := &types.WikiPage{
		ID: dataplaneid.New(dataplaneid.WikiPage, dedicatedOwner), TenantID: dedicatedOwner, KnowledgeBaseID: "kb-ded",
		Slug: "alpha", Title: "Alpha",
	}
	require.NoError(t, repo.Create(worker, page))
	var count int64
	require.NoError(t, dedicated.Model(&types.WikiPage{}).Where("slug = ?", "alpha").Count(&count).Error)
	require.Equal(t, int64(1), count)
	require.NoError(t, control.Model(&types.WikiPage{}).Where("slug = ?", "alpha").Count(&count).Error)
	require.Zero(t, count)

	got, err := repo.GetBySlug(worker, "kb-ded", "alpha")
	require.NoError(t, err)
	require.Equal(t, page.ID, got.ID)

	pages, total, err := repo.List(worker, &types.WikiPageListRequest{KnowledgeBaseID: "kb-ded"})
	require.NoError(t, err)
	require.Equal(t, int64(1), total)
	require.Len(t, pages, 1)

	// A shared tenant's request for a KB shared from the dedicated tenant
	// lands on the dedicated plane too.
	got, err = repo.GetBySlug(sharedTenantRequest(), "kb-ded", "alpha")
	require.NoError(t, err)
	require.Equal(t, page.ID, got.ID)
}

func TestWikiUnreachableKnowledgeBaseBehavesAsMissing(t *testing.T) {
	reachable := true
	control, _, router := setupMixedPlanes(t, &reachable)
	repo := NewWikiPageRepositoryWithRouter(control, router)
	require.NoError(t, repo.Create(context.Background(), &types.WikiPage{
		ID: dataplaneid.New(dataplaneid.WikiPage, dedicatedOwner), TenantID: dedicatedOwner, KnowledgeBaseID: "kb-ded",
		Slug: "alpha", Title: "Alpha",
	}))

	reachable = false
	ctx := sharedTenantRequest()
	_, err := repo.GetBySlug(ctx, "kb-ded", "alpha")
	require.ErrorIs(t, err, ErrWikiPageNotFound)
	_, missingErr := repo.GetBySlug(context.Background(), "kb-ded", "no-such-slug")
	require.Equal(t, missingErr, err, "must be indistinguishable from a missing row")
}

// A write that resolves its plane from the KB must not disclose that an
// unreachable KB exists either: it fails exactly like a missing row.
func TestWikiCreateOnUnreachableKnowledgeBaseBehavesAsMissing(t *testing.T) {
	reachable := false
	control, dedicated, router := setupMixedPlanes(t, &reachable)
	repo := NewWikiPageRepositoryWithRouter(control, router)
	err := repo.Create(sharedTenantRequest(), &types.WikiPage{
		ID: dataplaneid.New(dataplaneid.WikiPage, dedicatedOwner), KnowledgeBaseID: "kb-ded",
		Slug: "alpha", Title: "Alpha",
	})
	require.ErrorIs(t, err, gorm.ErrRecordNotFound)
	require.NotErrorIs(t, err, dataplane.ErrTenantNotReachable)
	var count int64
	require.NoError(t, dedicated.Model(&types.WikiPage{}).Count(&count).Error)
	require.Zero(t, count)
}

func TestWikiSearchAcrossMergesPlanes(t *testing.T) {
	reachable := true
	control, _, router := setupMixedPlanes(t, &reachable)
	repo := NewWikiPageRepositoryWithRouter(control, router)
	worker := context.Background()
	base := time.Now().Add(-time.Hour)

	create := func(id, kbID, slug, title, content string, at time.Time) {
		t.Helper()
		owner := sharedOwner
		if kbID == "kb-ded" {
			owner = dedicatedOwner
		}
		require.NoError(t, repo.Create(worker, &types.WikiPage{
			ID: id, TenantID: owner, KnowledgeBaseID: kbID, Slug: slug, Title: title, Content: content,
			CreatedAt: at, UpdatedAt: at,
		}))
	}
	// Title hits rank above content hits regardless of plane; ties order by
	// updated_at DESC.
	create(dataplaneid.New(dataplaneid.WikiPage, dedicatedOwner), "kb-ded", "d-title", "needle d", "", base)
	create(dataplaneid.New(dataplaneid.WikiPage, dedicatedOwner), "kb-ded", "d-body", "x", "has needle", base.Add(3*time.Minute))
	create(uuid.NewString(), "kb-sh", "s-title", "needle s", "", base.Add(time.Minute))
	create(uuid.NewString(), "kb-sh", "s-body", "y", "has needle", base.Add(2*time.Minute))

	slugs := func(pages []*types.WikiPage) []string {
		out := make([]string, 0, len(pages))
		for _, p := range pages {
			out = append(out, p.Slug)
		}
		return out
	}

	pages, err := repo.SearchAcross(sharedTenantRequest(), []string{"kb-sh", "kb-ded"}, "needle", 10)
	require.NoError(t, err)
	require.Equal(t, []string{"s-title", "d-title", "d-body", "s-body"}, slugs(pages))

	// The global top-N is cut after merging, not per plane.
	pages, err = repo.SearchAcross(sharedTenantRequest(), []string{"kb-sh", "kb-ded"}, "needle", 3)
	require.NoError(t, err)
	require.Equal(t, []string{"s-title", "d-title", "d-body"}, slugs(pages))

	// An unreachable KB contributes nothing instead of failing the search.
	reachable = false
	pages, err = repo.SearchAcross(sharedTenantRequest(), []string{"kb-sh", "kb-ded"}, "needle", 10)
	require.NoError(t, err)
	require.Equal(t, []string{"s-title", "s-body"}, slugs(pages))
}

func TestRoutableIDOfUnreachableTenantBehavesAsMissing(t *testing.T) {
	reachable := true
	control, dedicated, router := setupMixedPlanes(t, &reachable)
	repo := NewWikiPageRepositoryWithRouter(control, router)
	pageID := dataplaneid.New(dataplaneid.WikiPage, dedicatedOwner)
	require.NoError(t, repo.Create(context.Background(), &types.WikiPage{
		ID: pageID, TenantID: dedicatedOwner, KnowledgeBaseID: "kb-ded", Slug: "alpha", Title: "Alpha",
	}))
	var count int64
	require.NoError(t, dedicated.Model(&types.WikiPage{}).Count(&count).Error)
	require.Equal(t, int64(1), count)

	reachable = false
	_, err := repo.GetByID(sharedTenantRequest(), pageID)
	require.ErrorIs(t, err, ErrWikiPageNotFound)

	groups, err := groupIDsByDataPlane(sharedTenantRequest(), router, control,
		[]string{pageID, uuid.NewString()}, dataplaneid.WikiPage)
	require.NoError(t, err)
	require.Len(t, groups, 1)
	require.Zero(t, groups[0].tenantID, "a legacy UUID stays on the control plane")

	// Background work is never filtered.
	got, err := repo.GetByID(context.Background(), pageID)
	require.NoError(t, err)
	require.Equal(t, pageID, got.ID)
}
