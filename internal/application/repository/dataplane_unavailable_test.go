package repository

import (
	"context"
	"errors"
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

// setupBrokenDedicatedPlane is setupMixedPlanes where the dedicated tenant's
// database is broken: either it cannot be opened, or it opens but every query
// fails (no tables). The shared tenant's rows on the control plane are fine.
func setupBrokenDedicatedPlane(t *testing.T, openFails bool) (*gorm.DB, dataplane.Router) {
	t.Helper()
	open := func(withTables bool) *gorm.DB {
		db, err := gorm.Open(sqlite.Open(":memory:"), &gorm.Config{})
		require.NoError(t, err)
		if withTables {
			require.NoError(t, db.AutoMigrate(&types.Knowledge{}, &types.KnowledgeBase{}, &types.WikiPage{}))
		}
		return db
	}
	control, broken := open(true), open(false)
	router := dataplane.NewRouter(control, dataplane.Options{
		Catalog: mixedCatalog{},
		OpenPool: func(string) (*gorm.DB, error) {
			if openFails {
				return nil, errors.New("connection refused")
			}
			return broken, nil
		},
		AccessPolicy: func(context.Context, uint64) (bool, error) { return true, nil },
	})
	t.Cleanup(router.Close)
	require.NoError(t, control.Create(&types.KnowledgeBase{
		ID: "kb-ded", Name: "d", TenantID: dedicatedOwner, Type: types.KnowledgeBaseTypeDocument,
	}).Error)
	require.NoError(t, control.Create(&types.KnowledgeBase{
		ID: "kb-sh", Name: "s", TenantID: sharedOwner, Type: types.KnowledgeBaseTypeDocument,
	}).Error)
	return control, router
}

// A cross-workspace read that includes a KB of a dedicated workspace whose
// database is down still answers from the other workspaces.
func TestCrossPlaneReadsSkipUnavailableDedicatedPlane(t *testing.T) {
	for _, tc := range []struct {
		name      string
		openFails bool
	}{
		{"plane cannot be opened", true},
		{"plane queries fail", false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			control, router := setupBrokenDedicatedPlane(t, tc.openFails)
			ctx := sharedTenantRequest()
			sharedDoc := uuid.NewString()
			require.NoError(t, control.Create(&types.Knowledge{
				ID: sharedDoc, TenantID: sharedOwner, KnowledgeBaseID: "kb-sh", Type: "file",
				Title: "needle report", FileName: "needle.pdf", CreatedAt: time.Now(),
			}).Error)
			require.NoError(t, control.Create(&types.WikiPage{
				ID: uuid.NewString(), TenantID: sharedOwner, KnowledgeBaseID: "kb-sh",
				Slug: "s", Title: "needle wiki",
			}).Error)

			knowledge := NewKnowledgeRepositoryWithRouter(control, router)
			rows, _, total, err := knowledge.SearchKnowledgeInScopes(ctx, []types.KnowledgeSearchScope{
				{TenantID: sharedOwner, KBID: "kb-sh"}, {TenantID: dedicatedOwner, KBID: "kb-ded"},
			}, "needle", 0, 10, nil)
			require.NoError(t, err)
			require.EqualValues(t, 1, total)
			require.Len(t, rows, 1)
			require.Equal(t, sharedDoc, rows[0].ID)

			batch, err := knowledge.GetKnowledgeBatchByIDOnly(ctx,
				[]string{sharedDoc, dataplaneid.New(dataplaneid.Knowledge, dedicatedOwner)})
			require.NoError(t, err)
			require.Len(t, batch, 1)
			require.Equal(t, sharedDoc, batch[0].ID)

			wiki := NewWikiPageRepositoryWithRouter(control, router)
			pages, err := wiki.SearchAcross(ctx, []string{"kb-sh", "kb-ded"}, "needle", 10)
			require.NoError(t, err)
			require.Len(t, pages, 1)
			require.Equal(t, "s", pages[0].Slug)
		})
	}
}

// Shared tenants all live on the control plane, so a search across several of
// them is one query there, and a scope whose KB belongs to another tenant
// contributes nothing.
func TestSearchKnowledgeInScopesGroupsSharedTenants(t *testing.T) {
	reachable := true
	control, dedicated, router := setupMixedPlanes(t, &reachable)
	require.NoError(t, control.Model(&types.KnowledgeBase{}).Where("1=1").
		Update("type", types.KnowledgeBaseTypeDocument).Error)
	const otherShared = uint64(30000)
	require.NoError(t, control.Create(&types.KnowledgeBase{
		ID: "kb-sh2", Name: "s2", TenantID: otherShared, Type: types.KnowledgeBaseTypeDocument,
	}).Error)
	base := time.Now().Add(-time.Hour)
	add := func(db *gorm.DB, id string, tenant uint64, kb string, at time.Time) {
		require.NoError(t, db.Create(&types.Knowledge{
			ID: id, TenantID: tenant, KnowledgeBaseID: kb, Type: "file", Title: "needle", CreatedAt: at,
		}).Error)
	}
	add(control, "s1", sharedOwner, "kb-sh", base)
	add(control, "s2", otherShared, "kb-sh2", base.Add(time.Minute))
	add(dedicated, dataplaneid.New(dataplaneid.Knowledge, dedicatedOwner), dedicatedOwner, "kb-ded", base.Add(2*time.Minute))

	var controlQueries int
	require.NoError(t, control.Callback().Query().Before("gorm:query").
		Register("count_knowledge_queries", func(db *gorm.DB) {
			if db.Statement.Table == "knowledges" {
				controlQueries++
			}
		}))
	repo := NewKnowledgeRepositoryWithRouter(control, router)
	rows, _, total, err := repo.SearchKnowledgeInScopes(sharedTenantRequest(), []types.KnowledgeSearchScope{
		{TenantID: sharedOwner, KBID: "kb-sh"},
		{TenantID: otherShared, KBID: "kb-sh2"},
		{TenantID: dedicatedOwner, KBID: "kb-ded"},
		{TenantID: sharedOwner, KBID: "kb-sh2"}, // later scope wins: kb-sh2 is otherShared's, mismatch
	}, "needle", 0, 10, nil)
	require.NoError(t, err)
	require.EqualValues(t, 2, total)
	require.Len(t, rows, 2)
	require.Equal(t, "s1", rows[1].ID)
	require.Equal(t, 1, controlQueries, "all shared tenants are one control-plane search")
}
