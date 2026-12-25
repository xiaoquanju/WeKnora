package repository

import (
	"context"

	"github.com/Tencent/WeKnora/internal/types"
)

// IsReferencedByKnowledgeBase accepts only explicit bindings to live documents.
// Text mentioning a handle or physical path is never ownership evidence.
func (r *resourceRepository) IsReferencedByKnowledgeBase(
	ctx context.Context, tenantID uint64, kbID, resourceID string,
) (bool, error) {
	if kbID == "" {
		return false, nil
	}
	return r.isBoundToLiveKnowledge(ctx, tenantID, resourceID, kbID)
}

// IsReferencedByTenantKnowledgeBase accepts only explicit bindings to a live
// document of any KB in the tenant. It answers "does this workspace own the
// file through knowledge?", which is the widest scope a caller may grant
// without naming a KB.
func (r *resourceRepository) IsReferencedByTenantKnowledgeBase(
	ctx context.Context, tenantID uint64, resourceID string,
) (bool, error) {
	return r.isBoundToLiveKnowledge(ctx, tenantID, resourceID, "")
}

// boundKnowledgeIDs returns the knowledge documents that explicitly claim
// resourceID. Bindings are control-plane rows, so this runs on the control
// handle even for a dedicated tenant.
func (r *resourceRepository) boundKnowledgeIDs(
	ctx context.Context, tenantID uint64, resourceID string,
) ([]string, error) {
	var ids []string
	err := r.db.WithContext(ctx).Model(&types.ResourceBinding{}).
		Where("resource_id = ? AND owner_type = ? AND tenant_id = ?",
			resourceID, types.ResourceOwnerKnowledge, tenantID).
		Pluck("owner_id", &ids).Error
	return ids, err
}

// liveKnowledgeBaseIDs resolves which knowledge bases still own a live document
// among the bound documents. Documents live on the knowledge plane, so the
// lookup runs on the tenant's plane handle; kbID == "" accepts any KB.
func (r *resourceRepository) liveKnowledgeBaseIDs(
	ctx context.Context, tenantID uint64, knowledgeIDs []string, kbID string,
) ([]string, error) {
	if len(knowledgeIDs) == 0 {
		return nil, nil
	}
	db, err := dbForTenant(ctx, r.router, r.db, tenantID)
	if err != nil {
		return nil, err
	}
	query := db.WithContext(ctx).Model(&types.Knowledge{}).
		Where("tenant_id = ? AND id IN ? AND deleted_at IS NULL", tenantID, knowledgeIDs)
	if kbID != "" {
		query = query.Where("knowledge_base_id = ?", kbID)
	}
	var kbIDs []string
	if err := query.Distinct().Pluck("knowledge_base_id", &kbIDs).Error; err != nil {
		return nil, err
	}
	return kbIDs, nil
}

// liveKnowledgeBaseIDsOnControl keeps only the knowledge bases that are still
// live. A deleted KB never authorizes a reference, so the KB guard stays even
// though it can no longer be a JOIN against the document rows.
func (r *resourceRepository) liveKnowledgeBaseIDsOnControl(
	ctx context.Context, tenantID uint64, kbIDs []string,
) ([]string, error) {
	if len(kbIDs) == 0 {
		return nil, nil
	}
	var live []string
	err := r.db.WithContext(ctx).Model(&types.KnowledgeBase{}).
		Where("tenant_id = ? AND id IN ? AND deleted_at IS NULL", tenantID, kbIDs).
		Pluck("id", &live).Error
	return live, err
}

// isBoundToLiveKnowledge requires a knowledge-owned binding whose knowledge
// document and knowledge base are both live. kbID == "" accepts any live KB of
// the tenant; the KB check stays either way so a deleted KB never authorizes.
func (r *resourceRepository) isBoundToLiveKnowledge(
	ctx context.Context, tenantID uint64, resourceID, kbID string,
) (bool, error) {
	if tenantID == 0 || resourceID == "" {
		return false, nil
	}
	knowledgeIDs, err := r.boundKnowledgeIDs(ctx, tenantID, resourceID)
	if err != nil || len(knowledgeIDs) == 0 {
		return false, err
	}
	kbIDs, err := r.liveKnowledgeBaseIDs(ctx, tenantID, knowledgeIDs, kbID)
	if err != nil || len(kbIDs) == 0 {
		return false, err
	}
	live, err := r.liveKnowledgeBaseIDsOnControl(ctx, tenantID, kbIDs)
	if err != nil {
		return false, err
	}
	return len(live) > 0, nil
}

func (r *resourceRepository) GetMessageFileBindings(
	ctx context.Context, tenantID uint64, resourceID, messageID string,
) (*types.MessageFileBindings, error) {
	result := &types.MessageFileBindings{}
	if tenantID == 0 || resourceID == "" {
		return result, nil
	}
	knowledgeIDs, err := r.boundKnowledgeIDs(ctx, tenantID, resourceID)
	if err != nil {
		return nil, err
	}
	kbIDs, err := r.liveKnowledgeBaseIDs(ctx, tenantID, knowledgeIDs, "")
	if err != nil {
		return nil, err
	}
	live, err := r.liveKnowledgeBaseIDsOnControl(ctx, tenantID, kbIDs)
	if err != nil {
		return nil, err
	}
	result.KnowledgeBaseIDs = live
	if messageID != "" {
		var count int64
		err = r.db.WithContext(ctx).Model(&types.ResourceBinding{}).
			Where("resource_id = ? AND tenant_id = ? AND owner_type = ? AND owner_id = ? AND relation = ?",
				resourceID, tenantID, types.ResourceOwnerMessage, messageID, types.ResourceRelationArtifact).
			Count(&count).Error
		if err != nil {
			return nil, err
		}
		result.MessageArtifact = count > 0
	}
	return result, nil
}
