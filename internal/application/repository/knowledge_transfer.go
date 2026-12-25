package repository

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/Tencent/WeKnora/internal/types"
	"gorm.io/gorm"
)

// ErrKnowledgeTransferConflict indicates the CAS row precondition did not match.
var ErrKnowledgeTransferConflict = errors.New("knowledge changed during transfer")

// UpdateKnowledgeForTransfer is a compare-and-swap checkpoint. Full-row Save
// could resurrect a deleted document or overwrite a concurrently moved row.
// Accounting changes are committed with the checkpoint, making retry cleanup
// safe even if the worker crashes between the database and queue operations.
func (r *knowledgeRepository) UpdateKnowledgeForTransfer(ctx context.Context, before, after *types.Knowledge) error {
	if err := validateTransferCheckpoint(before, after); err != nil {
		return err
	}
	var storedUpdatedAt time.Time
	err := r.withDataThenControl(ctx, before.TenantID, func(tx *gorm.DB) error {
		var err error
		storedUpdatedAt, err = checkpointTransferCAS(tx, before, after)
		return err
	}, func(control *gorm.DB) error {
		return applyTransferStorageDelta(control, before.TenantID, after.StorageSize-before.StorageSize)
	})
	if err == nil {
		after.UpdatedAt = storedUpdatedAt
	}
	return err
}

func validateTransferCheckpoint(before, after *types.Knowledge) error {
	if before == nil || after == nil || before.ID == "" || before.ID != after.ID || before.TenantID == 0 ||
		before.TenantID != after.TenantID {
		return fmt.Errorf("invalid knowledge transfer checkpoint")
	}
	// PostgreSQL persists timestamps at microsecond precision. Keep the returned
	// checkpoint identical to storage so the next CAS in this task can match it.
	after.UpdatedAt = time.Now().UTC().Truncate(time.Microsecond)
	return nil
}

// checkpointTransferCAS moves the document to its new knowledge base on the
// plane that owns it and returns the timestamp actually persisted.
func checkpointTransferCAS(tx *gorm.DB, before, after *types.Knowledge) (time.Time, error) {
	result := tx.Model(&types.Knowledge{}).
		Where("id = ? AND tenant_id = ? AND knowledge_base_id = ? AND parse_status = ? AND "+
			"updated_at = ?",
			before.ID,
			before.TenantID,
			before.KnowledgeBaseID,
			before.ParseStatus,
			before.UpdatedAt).
		Updates(map[string]any{
			"knowledge_base_id": after.KnowledgeBaseID, "parse_status": after.ParseStatus,
			"metadata": after.Metadata, "storage_size": after.StorageSize, "updated_at": after.UpdatedAt,
			"enable_status": after.EnableStatus, "embedding_model_id": after.EmbeddingModelID,
			"description":   after.Description,
			"processed_at":  after.ProcessedAt,
			"error_message": after.ErrorMessage,
		})
	if result.Error != nil {
		return time.Time{}, result.Error
	}
	if result.RowsAffected != 1 {
		return time.Time{}, ErrKnowledgeTransferConflict
	}
	var stored struct{ UpdatedAt time.Time }
	if err := tx.Model(&types.Knowledge{}).Select("updated_at").
		Where("id = ? AND tenant_id = ?", after.ID, after.TenantID).Take(&stored).Error; err != nil {
		return time.Time{}, err
	}
	return stored.UpdatedAt, nil
}

// applyTransferStorageDelta is the control-plane accounting half of a transfer
// checkpoint. It only runs once the CAS has committed.
func applyTransferStorageDelta(control *gorm.DB, tenantID uint64, delta int64) error {
	if delta == 0 {
		return nil
	}
	result := control.Model(&types.Tenant{}).Where("id = ?", tenantID).
		UpdateColumn("storage_used",
			gorm.Expr("CASE WHEN storage_used + ? < 0 THEN 0 ELSE storage_used + ? END",
				delta,
				delta))
	if result.Error != nil {
		return result.Error
	}
	if result.RowsAffected != 1 {
		return fmt.Errorf("transfer tenant not found")
	}
	return nil
}
