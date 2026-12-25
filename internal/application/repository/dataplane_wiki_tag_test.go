package repository

import (
	"context"
	"testing"

	"github.com/Tencent/WeKnora/internal/dataplaneid"
	"github.com/Tencent/WeKnora/internal/types"
	"github.com/google/uuid"
	"github.com/stretchr/testify/require"
	"gorm.io/gorm"
)

// dedicatedContext carries the execution tenant that wiki methods use to
// select their data plane handle.
func dedicatedContext(t *testing.T, control *gorm.DB) context.Context {
	t.Helper()
	require.NoError(t, control.Create(&types.KnowledgeBase{ID: "kb-1", TenantID: 10000}).Error)
	return types.WithExecutionTenant(context.Background(), 10000)
}

// newRoutableID builds the tenant-routable ID a service now generates at the
// creation point, so repository writes never rewrite an ID.
func newRoutableID(t *testing.T, kind dataplaneid.Kind) string {
	t.Helper()
	id := dataplaneid.New(kind, 10000)
	return id
}

// A dedicated tenant reading a shared KB it was granted still sees the tags of
// that KB's legacy documents: an unroutable ID always belongs on the control
// plane, never on the caller's own plane.
func TestGetKnowledgeTagsKeepsLegacyIDsOnControlPlane(t *testing.T) {
	control, _, router := setupDataPlaneTest(t)
	ctx := dedicatedContext(t, control)
	legacyKnowledge, legacyTag := uuid.NewString(), uuid.NewString()
	require.NoError(t, control.Create(&types.KnowledgeTag{
		ID: legacyTag, TenantID: 20000, KnowledgeBaseID: "kb-shared", Name: "legacy",
	}).Error)
	require.NoError(t, control.Create(&types.KnowledgeTagRelation{
		KnowledgeID: legacyKnowledge, TagID: legacyTag,
	}).Error)

	repo := NewKnowledgeRepositoryWithRouter(control, router)
	tags, err := repo.GetKnowledgeTags(ctx, []string{legacyKnowledge})
	require.NoError(t, err)
	require.Len(t, tags[legacyKnowledge], 1)
	require.Equal(t, legacyTag, tags[legacyKnowledge][0].ID)
}

// The write side must agree with GetKnowledgeTags: a dedicated caller editing a
// legacy document of a shared KB writes on the control plane, never on its own.
func TestKnowledgeTagWritesKeepLegacyIDsOnControlPlane(t *testing.T) {
	control, dedicated, router := setupDataPlaneTest(t)
	ctx := dedicatedContext(t, control)
	legacyKnowledge, legacyTag := uuid.NewString(), uuid.NewString()
	require.NoError(t, control.Create(&types.KnowledgeTag{
		ID: legacyTag, TenantID: 20000, KnowledgeBaseID: "kb-shared", Name: "legacy",
	}).Error)

	repo := NewKnowledgeRepositoryWithRouter(control, router)
	require.NoError(t, repo.SetKnowledgeTags(ctx, legacyKnowledge, []string{legacyTag}))

	var onControl, onDedicated int64
	require.NoError(t, control.Model(&types.KnowledgeTagRelation{}).
		Where("knowledge_id = ?", legacyKnowledge).Count(&onControl).Error)
	require.NoError(t, dedicated.Model(&types.KnowledgeTagRelation{}).
		Where("knowledge_id = ?", legacyKnowledge).Count(&onDedicated).Error)
	require.Equal(t, int64(1), onControl)
	require.Zero(t, onDedicated)

	tags, err := repo.GetKnowledgeTags(ctx, []string{legacyKnowledge})
	require.NoError(t, err)
	require.Len(t, tags[legacyKnowledge], 1)

	require.NoError(t, repo.DeleteKnowledgeTagRelations(ctx, legacyKnowledge))
	require.NoError(t, control.Model(&types.KnowledgeTagRelation{}).
		Where("knowledge_id = ?", legacyKnowledge).Count(&onControl).Error)
	require.Zero(t, onControl)
}

func TestTagRepositoryRoutesRoutableTagIDs(t *testing.T) {
	control, dedicated, router := setupDataPlaneTest(t)
	ctx := dedicatedContext(t, control)
	repo := NewKnowledgeTagRepositoryWithRouter(control, router)

	tagID := newRoutableID(t, dataplaneid.Tag)
	tag := &types.KnowledgeTag{ID: tagID, TenantID: 10000, KnowledgeBaseID: "kb-1", Name: "tag"}
	require.NoError(t, repo.Create(ctx, tag))
	// The repository must not rewrite a routable ID.
	require.Equal(t, tagID, tag.ID)
	tenantID, ok := dataplaneid.TenantIDForKind(tag.ID, dataplaneid.Tag)
	require.True(t, ok)
	require.Equal(t, uint64(10000), tenantID)

	var onControl int64
	require.NoError(t, control.Model(&types.KnowledgeTag{}).Where("id = ?", tag.ID).Count(&onControl).Error)
	require.Zero(t, onControl)

	got, err := repo.GetByID(ctx, 10000, tagID)
	require.NoError(t, err)
	require.Equal(t, tagID, got.ID)

	byIDs, err := repo.GetByIDs(ctx, 10000, []string{tagID})
	require.NoError(t, err)
	require.Len(t, byIDs, 1)

	// Relations written through the knowledge repository land on the same plane.
	knowledgeID := newRoutableID(t, dataplaneid.Knowledge)
	knowledgeRepo := NewKnowledgeRepositoryWithRouter(control, router)
	require.NoError(t, knowledgeRepo.SetKnowledgeTags(ctx, knowledgeID, []string{tagID}))
	var relation types.KnowledgeTagRelation
	require.NoError(t, dedicated.Where("tag_id = ?", tag.ID).First(&relation).Error)
	require.Equal(t, knowledgeID, relation.KnowledgeID)
	require.Equal(t, tagID, relation.TagID)

	tagsByKnowledge, err := knowledgeRepo.GetKnowledgeTags(ctx, []string{knowledgeID})
	require.NoError(t, err)
	require.Len(t, tagsByKnowledge[knowledgeID], 1)
	require.Equal(t, tagID, tagsByKnowledge[knowledgeID][0].ID)

	counts, err := repo.BatchCountReferences(ctx, 10000, "kb-1", []string{tagID})
	require.NoError(t, err)
	require.Contains(t, counts, tagID)

	require.NoError(t, repo.Delete(ctx, 10000, tagID))
}

func TestWikiRepositoryRoutesRoutableWikiIDs(t *testing.T) {
	control, dedicated, router := setupDataPlaneTest(t)
	ctx := dedicatedContext(t, control)
	repo := NewWikiPageRepositoryWithRouter(control, router)

	pageID := newRoutableID(t, dataplaneid.WikiPage)
	folderID := newRoutableID(t, dataplaneid.WikiPage)
	page := &types.WikiPage{
		ID: pageID, TenantID: 10000, KnowledgeBaseID: "kb-1",
		Slug: "page", FolderID: folderID,
	}
	require.NoError(t, repo.Create(ctx, page))
	require.Equal(t, pageID, page.ID)
	require.Equal(t, folderID, page.FolderID)

	var onControl int64
	require.NoError(t, control.Model(&types.WikiPage{}).Where("id = ?", page.ID).Count(&onControl).Error)
	require.Zero(t, onControl)
	require.NoError(t, dedicated.Model(&types.WikiPage{}).Where("id = ?", page.ID).Count(&onControl).Error)
	require.Equal(t, int64(1), onControl)

	got, err := repo.GetByID(ctx, pageID)
	require.NoError(t, err)
	require.Equal(t, pageID, got.ID)

	folder := &types.WikiFolder{
		ID: folderID, TenantID: 10000, KnowledgeBaseID: "kb-1", Name: "folder",
	}
	require.NoError(t, repo.CreateFolder(ctx, folder))
	require.Equal(t, folderID, folder.ID)
	foundFolder, err := repo.GetFolderByID(ctx, "kb-1", folderID)
	require.NoError(t, err)
	require.Equal(t, folderID, foundFolder.ID)

	issueID := newRoutableID(t, dataplaneid.WikiPage)
	require.NoError(t, repo.CreateIssue(ctx, &types.WikiPageIssue{
		ID: issueID, TenantID: 10000, KnowledgeBaseID: "kb-1", Slug: "page",
	}))
	require.NoError(t, repo.UpdateIssueStatus(ctx, "kb-1", issueID, "resolved"))
	var issues []*types.WikiPageIssue
	require.NoError(t, dedicated.Where("knowledge_base_id = ?", "kb-1").Find(&issues).Error)
	require.Len(t, issues, 1)
	require.Equal(t, issueID, issues[0].ID)
	require.Equal(t, "resolved", issues[0].Status)

	require.NoError(t, repo.DeleteByID(ctx, pageID))
}

func TestWikiAndTagRepositoriesWithoutRouterKeepControlPlane(t *testing.T) {
	control, _, _ := setupDataPlaneTest(t)
	ctx := dedicatedContext(t, control)

	tagID := uuid.New().String()
	require.NoError(t, NewKnowledgeTagRepository(control).Create(ctx, &types.KnowledgeTag{
		ID: tagID, TenantID: 10000, KnowledgeBaseID: "kb-1", Name: "tag",
	}))
	require.False(t, dataplaneid.IsRoutable(tagID))

	pageID := uuid.New().String()
	require.NoError(t, NewWikiPageRepository(control).Create(ctx, &types.WikiPage{
		ID: pageID, TenantID: 10000, KnowledgeBaseID: "kb-1", Slug: "page",
	}))
	require.False(t, dataplaneid.IsRoutable(pageID))
}
