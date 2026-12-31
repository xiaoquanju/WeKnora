package repository

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"hash/maphash"
	"strconv"
	"sync"
	"time"

	"github.com/Tencent/WeKnora/internal/common"
	"github.com/Tencent/WeKnora/internal/database/dialect"
	"github.com/Tencent/WeKnora/internal/dataplaneid"
	"github.com/Tencent/WeKnora/internal/logger"
	"github.com/Tencent/WeKnora/internal/types"
	"github.com/Tencent/WeKnora/internal/types/interfaces"
	"gorm.io/gorm"
	"gorm.io/gorm/clause"
)

// KnowledgeIndexStore binds the SQL-visible chunk set, storage accounting and
// the durable handoff to the same database. Vector writes never run under a DB lock.
type KnowledgeIndexStore interface {
	CheckpointMovedParse(ctx context.Context, before, after *types.Knowledge,
		root *types.KnowledgeProcessingSpan, setAttempt func(int) error) error
	AdoptLegacyParse(ctx context.Context, k *types.Knowledge, root *types.KnowledgeProcessingSpan) (int, error)
	IsAdoptedLegacyAttempt(ctx context.Context, id string, attempt int) (bool, error)
	AllowLegacyPostProcess(ctx context.Context, id string, attempt int) (bool, error)
	InstallFileSource(ctx context.Context, k *types.Knowledge, root *types.KnowledgeProcessingSpan,
		values map[string]any) (FileRetirement, error)
	RestoreFileSource(ctx context.Context, k *types.Knowledge, path string, attempt int, values map[string]any) error
	BeginReparse(ctx context.Context, k *types.Knowledge, root *types.KnowledgeProcessingSpan,
		overrides *types.KnowledgeProcessOverrides) error
	CancelParse(ctx context.Context, k *types.Knowledge, attempt int, values map[string]any) error
	FailExhaustedParse(ctx context.Context, k *types.Knowledge, attempt int, message string) (bool, error)
	SaveParseProgress(ctx context.Context, k *types.Knowledge, attempt int) (bool, error)
	SaveAttemptSummary(ctx context.Context, k *types.Knowledge, attempt int,
		create *types.Chunk, updates []*types.Chunk) (bool, error)
	WithAttemptMutation(ctx context.Context, id string, attempt int, mutate func() error) error
	RetireImages(ctx context.Context, id string, attempt int, remove func()) error
	FailPendingParse(ctx context.Context, k *types.Knowledge, attempt int) error
	PublishTableChunks(ctx context.Context, k *types.Knowledge, attempt int, chunks []*types.Chunk) (bool, error)
	StartImage(ctx context.Context, p *types.ImageMultimodalPayload) (bool, error)
	ReleaseImage(ctx context.Context, p types.ImageMultimodalPayload) error
	FinishImage(ctx context.Context, p types.ImageMultimodalPayload,
		chunks []*types.Chunk) (*types.TaskPendingOp, bool, error)
	PublishKnowledgeIndex(ctx context.Context, k *types.Knowledge, attempt int,
		chunks []*types.Chunk, pending *types.TaskPendingOp, images []*types.TaskPendingOp,
		downloadedPath string) (IndexPublication, error)
}

// CheckpointMovedParse must advance the transfer checkpoint and the root
// together. A separate span heartbeat changes updated_at and defeats the
// checkpoint CAS. A losing transfer must not supersede the winner's task.
func (r *knowledgeRepository) CheckpointMovedParse(
	ctx context.Context,
	before, after *types.Knowledge,
	root *types.KnowledgeProcessingSpan,
	setAttempt func(int) error,
) error {
	if root.KnowledgeID != before.ID {
		return errors.New("parse root does not belong to moved document")
	}
	if err := validateTransferCheckpoint(before, after); err != nil {
		return err
	}
	var storedUpdatedAt time.Time
	err := r.runRootPlanes(ctx, root, before,
		controlStep(func(control *gorm.DB) error {
			if err := setAttempt(root.Attempt); err != nil {
				return err
			}
			_, err := (&knowledgeSpanRepository{db: control}).CancelOpenSpansBeforeAttempt(
				ctx, before.ID, root.Attempt, "ATTEMPT_SUPERSEDED", "superseded by a moved document")
			return err
		}),
		dataStep(func(data *gorm.DB) error {
			var err error
			storedUpdatedAt, err = checkpointTransferCAS(data, before, after)
			return err
		}),
		controlStep(func(control *gorm.DB) error {
			return applyTransferStorageDelta(control, before.TenantID, after.StorageSize-before.StorageSize)
		}),
	)
	if err == nil {
		after.UpdatedAt = storedUpdatedAt
	}
	return err
}

// IndexPublication describes the SQL swap and the exact index entries safe to retire.
type IndexPublication struct {
	Applied      bool
	Retired      []string
	StorageDelta int64
}

func lockCurrentAttempt(tx *gorm.DB, id string, attempt int) (bool, error) {
	if err := lockParseAttempt(tx, id); err != nil {
		return false, err
	}
	latest, err := (&knowledgeSpanRepository{db: tx}).LatestAttempt(tx.Statement.Context, id)
	return latest == attempt, err
}

// parseOwnerFence declines a delivery that no longer owns the attempt or that
// already recorded a durable handoff. Both checks are control-plane.
func parseOwnerFence(control *gorm.DB, k *types.Knowledge, attempt int) error {
	valid, err := lockCurrentAttempt(control, k.ID, attempt)
	if err != nil {
		return err
	}
	if !valid {
		return errSkipParseOwner
	}
	var count int64
	if err := control.Model(&types.TaskPendingOp{}).
		Where("tenant_id = ? AND task_type = ? AND scope = ? AND scope_id = ? AND dedup_key = ?",
			k.TenantID, types.TypeKnowledgePostProcess, types.TaskScopeKnowledge, k.ID, strconv.Itoa(attempt)).
		Count(&count).Error; err != nil {
		return err
	}
	if count > 0 {
		return errSkipParseOwner
	}
	return nil
}

// lockParseOwnerRow returns the document this delivery may still mutate, or
// nil when it was cancelled, deleted or replaced by a newer source. A row
// already stamped by a newer attempt declines the delivery with
// errSkipParseOwner (see parseAttemptSuperseded).
func lockParseOwnerRow(tx *gorm.DB, k *types.Knowledge, attempt int) (*types.Knowledge, error) {
	if err := fenceParseAttempt(tx, k.ID, attempt); err != nil {
		return nil, err
	}
	allowed := []string{types.ParseStatusPending, types.ParseStatusProcessing, types.ParseStatusFailed}
	var current types.Knowledge
	err := tx.Clauses(clause.Locking{Strength: "UPDATE"}).
		Where("tenant_id = ? AND knowledge_base_id = ? AND id = ?", k.TenantID, k.KnowledgeBaseID, k.ID).
		Where("parse_status IN ?", allowed).
		Take(&current).Error
	if errors.Is(err, gorm.ErrRecordNotFound) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	matches, err := sameParseSource(k, &current)
	if err != nil || !matches {
		return nil, err
	}
	return &current, nil
}

// withParseOwner serializes with new roots, cancel, deletion and other deliveries.
// A duplicate worker must not regress finalizing or a published processing row.
func (r *knowledgeRepository) withParseOwner(ctx context.Context, k *types.Knowledge, attempt int,
	apply func(*gorm.DB, *types.Knowledge) error,
) error {
	err := r.withPlanes(ctx, k.TenantID, func(control *gorm.DB) error {
		// The attempt fence and the durable handoff live on the control plane.
		// A declined fence must skip the data-plane step entirely, so it is
		// reported as a skip rather than a plain nil.
		return parseOwnerFence(control, k, attempt)
	}, func(tx *gorm.DB) error {
		current, err := lockParseOwnerRow(tx, k, attempt)
		if err != nil || current == nil {
			return err
		}
		return apply(tx, current)
	})
	if errors.Is(err, errSkipParseOwner) {
		// A duplicate delivery must leave the document untouched, not fail.
		return nil
	}
	return err
}

// errSkipParseOwner marks "this delivery is not the owner" without failing the
// caller: a duplicate worker must leave the document untouched.
var errSkipParseOwner = errors.New("parse owner fence declined this delivery")

// ErrReparseSuperseded reports that a newer reparse took the document over
// while this one was still being opened; the newer attempt owns the row.
var ErrReparseSuperseded = errors.New("reparse superseded by a newer attempt")

// BeginReparse commits the new attempt, pending status and Wiki cleanup
// under the same locks. A cancellation can never land between these writes.
func (r *knowledgeRepository) BeginReparse(
	ctx context.Context, k *types.Knowledge, root *types.KnowledgeProcessingSpan,
	overrides *types.KnowledgeProcessOverrides,
) error {
	defer r.lockLiteImages(k.ID)()
	if root.KnowledgeID != k.ID {
		return errors.New("parse root does not belong to document")
	}
	return r.runRootPlanes(ctx, root, k,
		controlStep(func(control *gorm.DB) error {
			if err := retireWikiIngest(ctx, control, k); err != nil {
				return err
			}
			_, err := (&knowledgeSpanRepository{db: control}).CancelOpenSpansBeforeAttempt(ctx, k.ID, root.Attempt,
				"ATTEMPT_SUPERSEDED", "superseded by a newer parse attempt")
			return err
		}),
		dataStep(func(tx *gorm.DB) error {
			// A dedicated tenant commits the stamp above in an earlier
			// transaction. A newer reparse that stamped and started running
			// in between owns the row: resetting it to pending would strand
			// that run.
			if err := fenceParseAttempt(tx, k.ID, root.Attempt); err != nil {
				if errors.Is(err, errSkipParseOwner) {
					return ErrReparseSuperseded
				}
				return err
			}
			values := map[string]any{
				"parse_status": types.ParseStatusPending, "pending_subtasks_count": 0,
				"error_message": "", "updated_at": time.Now().UTC(),
			}
			if overrides != nil {
				// The locked row owns the manual body and unrelated metadata.
				// Merge only the requested settings after validating the revision.
				var current types.Knowledge
				if err := tx.Select("metadata").Where("id = ? AND tenant_id = ?", k.ID, k.TenantID).
					Take(&current).Error; err != nil {
					return err
				}
				if err := current.SetProcessOverrides(overrides); err != nil {
					return err
				}
				values["metadata"] = current.Metadata
			}
			return tx.Model(&types.Knowledge{}).
				Where("tenant_id = ? AND knowledge_base_id = ? AND id = ?", k.TenantID, k.KnowledgeBaseID, k.ID).
				Updates(values).Error
		}),
	)
}

// CancelParse removes the Wiki slot under the same fence as the cancellation.
// Queue cleanup outside SQL must use the captured attempt as its upper bound.
func (r *knowledgeRepository) CancelParse(
	ctx context.Context, k *types.Knowledge, attempt int, values map[string]any,
) error {
	return r.withPlanes(ctx, k.TenantID, func(control *gorm.DB) error {
		valid, err := lockCurrentAttempt(control, k.ID, attempt)
		if err != nil {
			return err
		}
		if !valid {
			return errors.New("parse changed before cancellation")
		}
		return retireWikiIngest(ctx, control, k)
	}, func(tx *gorm.DB) error {
		superseded, err := parseAttemptSuperseded(tx, k.ID, attempt)
		if err != nil {
			return err
		}
		if superseded {
			return errors.New("parse changed before cancellation")
		}
		res := tx.Model(&types.Knowledge{}).
			Where("tenant_id = ? AND knowledge_base_id = ? AND id = ?", k.TenantID, k.KnowledgeBaseID, k.ID).
			Where("parse_status NOT IN ?", []string{
				types.ParseStatusCompleted, types.ParseStatusFailed, types.ParseStatusDeleting,
			}).Updates(values)
		if res.Error != nil {
			return res.Error
		}
		if res.RowsAffected != 1 {
			return errors.New("knowledge changed before cancellation")
		}
		return nil
	})
}

// FailExhaustedParse preserves an unacknowledged handoff even on the last
// broker delivery. Recovery will enqueue it again with a fresh task ID.
func (r *knowledgeRepository) FailExhaustedParse(
	ctx context.Context, k *types.Knowledge, attempt int, message string,
) (bool, error) {
	failed := false
	err := r.withPlanes(ctx, k.TenantID, func(control *gorm.DB) error {
		valid, err := lockDeliveryAttempt(control, k.ID, attempt)
		if err != nil {
			return err
		}
		if !valid {
			// A declined fence must skip the data-plane CAS entirely: this
			// delivery no longer owns the attempt, so failing the row would
			// kill a run that is still healthy.
			return errSkipParseOwner
		}
		// The durable handoff decides whether this delivery may fail the row.
		pending, err := hasPendingPostProcess(ctx, control, k.TenantID, k.ID)
		if err != nil {
			return err
		}
		if pending {
			return errSkipParseOwner
		}
		return nil
	}, func(tx *gorm.DB) error {
		if err := fenceParseAttempt(tx, k.ID, attempt); err != nil {
			return err
		}
		res := tx.Model(&types.Knowledge{}).
			Where("tenant_id = ? AND knowledge_base_id = ? AND id = ?", k.TenantID, k.KnowledgeBaseID, k.ID).
			Where("parse_status = ? AND updated_at = ?", k.ParseStatus, k.UpdatedAt).
			Updates(map[string]any{
				"parse_status": types.ParseStatusFailed, "error_message": common.CleanInvalidUTF8(message),
			})
		failed = res.RowsAffected == 1
		return res.Error
	})
	if errors.Is(err, errSkipParseOwner) {
		return false, nil
	}
	return failed && err == nil, err
}

// FailPendingParse does not downgrade a delivery that actually reached a worker.
func (r *knowledgeRepository) FailPendingParse(ctx context.Context, k *types.Knowledge, attempt int) error {
	return r.withParseOwner(ctx, k, attempt, func(tx *gorm.DB, current *types.Knowledge) error {
		return tx.Model(current).Where("parse_status = ?", types.ParseStatusPending).Updates(map[string]any{
			"parse_status": types.ParseStatusFailed, "error_message": common.CleanInvalidUTF8(k.ErrorMessage),
		}).Error
	})
}

// FileRetirement captures exactly the old source's assets before another
// replacement can publish to the same document ID.
type FileRetirement struct {
	Applied   bool
	ChunkIDs  []string
	ImageInfo []string
}

// InstallFileSource retires the previous file immediately, unlike an in-place
// reparse. Never run document-wide cleanup after releasing this lock.
func (r *knowledgeRepository) InstallFileSource(
	ctx context.Context, k *types.Knowledge, root *types.KnowledgeProcessingSpan, values map[string]any,
) (FileRetirement, error) {
	var retired FileRetirement
	var retiredSize int64
	defer r.lockLiteImages(k.ID)()
	if root.KnowledgeID != k.ID {
		return retired, errors.New("parse root does not belong to replaced document")
	}
	err := r.runRootPlanes(ctx, root, k,
		controlStep(func(control *gorm.DB) error {
			return retireWikiIngest(ctx, control, k)
		}),
		dataStep(func(tx *gorm.DB) error {
			// CreateRoot locked and checked the path and source. Heartbeats
			// change updated_at during uploads. Compare the actual upload inputs
			// and debit the size visible now, not the pre-upload snapshot.
			var current types.Knowledge
			if err := tx.Where("tenant_id = ? AND knowledge_base_id = ? AND id = ?",
				k.TenantID, k.KnowledgeBaseID, k.ID).Take(&current).Error; err != nil {
				return err
			}
			if current.FileHash != k.FileHash || current.FileName != k.FileName ||
				current.FolderPath != k.FolderPath || current.Title != k.Title ||
				current.EmbeddingModelID != k.EmbeddingModelID || !bytes.Equal(current.Metadata, k.Metadata) {
				return errors.New("source changed during file replacement")
			}
			values["storage_size"] = 0
			values["description"] = ""
			values["profile"] = nil
			values["summary_status"] = types.SummaryStatusNone
			values["processed_at"] = nil
			values["pending_subtasks_count"] = 0
			res := tx.Model(&types.Knowledge{}).
				Where("id = ? AND tenant_id = ? AND knowledge_base_id = ? AND file_path = ?",
					k.ID, k.TenantID, k.KnowledgeBaseID, k.FilePath).Updates(values)
			if res.Error != nil {
				return res.Error
			}
			if res.RowsAffected != 1 {
				return errors.New("source changed during file replacement")
			}
			if err := tx.Model(&types.Chunk{}).
				Where("tenant_id = ? AND knowledge_id = ? AND image_info <> ''", k.TenantID, k.ID).
				Pluck("image_info", &retired.ImageInfo).Error; err != nil {
				return err
			}
			if err := retireIndexChunks(ctx, tx, k, &retired.ChunkIDs); err != nil {
				return err
			}
			retiredSize = current.StorageSize
			return nil
		}),
		controlStep(func(control *gorm.DB) error {
			if err := applyIndexStorageDelta(control, k.TenantID, -retiredSize); err != nil {
				return err
			}
			_, err := (&knowledgeSpanRepository{db: control}).CancelOpenSpansBeforeAttempt(ctx, k.ID, root.Attempt,
				"ATTEMPT_SUPERSEDED", "superseded by a replaced file")
			retired.Applied = err == nil
			return err
		}),
	)
	return retired, err
}

// RestoreFileSource may undo only the installation that failed to enqueue.
// A new reparse can own the very same path.
func (r *knowledgeRepository) RestoreFileSource(
	ctx context.Context, k *types.Knowledge, path string, attempt int, values map[string]any,
) error {
	return r.withPlanes(ctx, k.TenantID, func(control *gorm.DB) error {
		valid, err := lockCurrentAttempt(control, k.ID, attempt)
		if err != nil {
			return err
		}
		if !valid {
			return errors.New("file replacement superseded")
		}
		return nil
	}, func(tx *gorm.DB) error {
		superseded, err := parseAttemptSuperseded(tx, k.ID, attempt)
		if err != nil {
			return err
		}
		if superseded {
			return errors.New("file replacement superseded")
		}
		res := tx.Model(&types.Knowledge{}).
			Where("id = ? AND tenant_id = ? AND knowledge_base_id = ? AND file_path = ?",
				k.ID, k.TenantID, k.KnowledgeBaseID, path).
			Where("parse_status IN ?", []string{types.ParseStatusPending, types.ParseStatusFailed}).
			Updates(values)
		if res.Error != nil {
			return res.Error
		}
		if res.RowsAffected != 1 {
			return errors.New("source changed during file replacement")
		}
		return nil
	})
}

func retireIndexChunks(ctx context.Context, tx *gorm.DB, k *types.Knowledge, ids *[]string) error {
	if err := tx.Model(&types.Chunk{}).Where("tenant_id = ? AND knowledge_id = ?", k.TenantID, k.ID).
		Pluck("id", ids).Error; err != nil {
		return err
	}
	return (&chunkRepository{db: tx}).DeleteChunksByKnowledgeID(ctx, k.TenantID, k.ID)
}

func applyIndexStorageDelta(tx *gorm.DB, tenantID uint64, delta int64) error {
	if delta == 0 {
		return nil
	}
	q := tx.Model(&types.Tenant{}).Where("id = ?", tenantID)
	if delta > 0 {
		q = q.Where("storage_quota <= 0 OR storage_used + ? <= storage_quota", delta)
	}
	res := q.UpdateColumn("storage_used",
		gorm.Expr("CASE WHEN storage_used + ? < 0 THEN 0 ELSE storage_used + ? END", delta, delta))
	if res.Error != nil {
		return res.Error
	}
	if res.RowsAffected != 1 {
		return errors.New("tenant missing or storage quota exceeded during publication")
	}
	return nil
}

// Wiki ingest is keyed by document, not attempt. Scrub it only while the
// pending transition still owns the document. Retracts must survive.
func retireWikiIngest(ctx context.Context, tx *gorm.DB, k *types.Knowledge) error {
	return (&taskPendingOpsRepository{db: tx}).DeleteByDedupKey(ctx, types.TypeWikiIngest,
		types.TaskScopeKnowledgeBase, k.KnowledgeBaseID, k.ID, "ingest")
}

// Lite has one process and a single SQLite writer. The resource catalog
// itself needs that writer to release bindings, so use bounded local locks
// for the gap between checking the attempt and deleting the image bytes.
var (
	liteImageLocks [256]sync.Mutex
	liteImageSeed  = maphash.MakeSeed()
)

func (r *knowledgeRepository) lockLiteImages(id string) func() {
	if !dialect.IsSQLite(r.db) {
		return func() {}
	}
	lock := &liteImageLocks[maphash.String(liteImageSeed, id)%uint64(len(liteImageLocks))]
	lock.Lock()
	return lock.Unlock
}

// RetireImages prevents a new parse from reusing a content-addressed handle
// while the previous attempt is releasing the same document's binding.
func (r *knowledgeRepository) RetireImages(ctx context.Context, id string, attempt int, remove func()) error {
	if !dialect.IsSQLite(r.db) {
		return r.WithAttemptMutation(ctx, id, attempt, func() error {
			remove()
			return nil
		})
	}
	defer r.lockLiteImages(id)()
	latest, err := (&knowledgeSpanRepository{db: r.db}).LatestAttempt(ctx, id)
	if err == nil && latest == attempt {
		remove()
	}
	return err
}

// Graph nodes and image bindings are keyed by document ID. Keep the attempt fence until
// each bounded mutation finishes so a newer root cannot publish in between.
func (r *knowledgeRepository) WithAttemptMutation(
	ctx context.Context, id string, attempt int, mutate func() error,
) error {
	// The attempt fence lives on the control plane; mutate() only touches
	// resources outside SQL.
	return r.db.WithContext(ctx).Transaction(func(tx *gorm.DB) error {
		valid, err := lockDeliveryAttempt(tx, id, attempt)
		if err != nil || !valid {
			return err
		}
		return mutate()
	})
}

// SaveAttemptSummary prevents a late LLM response (including a retryable
// failure) from overwriting the replacement document's profile.
func (r *knowledgeRepository) SaveAttemptSummary(
	ctx context.Context, k *types.Knowledge, attempt int, create *types.Chunk, updates []*types.Chunk,
) (bool, error) {
	saved := false
	err := r.withPlanes(ctx, k.TenantID, func(control *gorm.DB) error {
		valid, err := lockDeliveryAttempt(control, k.ID, attempt)
		if err != nil {
			return err
		}
		if !valid {
			return errSkipParseOwner
		}
		return nil
	}, func(tx *gorm.DB) error {
		if err := fenceParseAttempt(tx, k.ID, attempt); err != nil {
			return err
		}
		res := tx.Model(&types.Knowledge{}).
			Where("tenant_id = ? AND knowledge_base_id = ? AND id = ?", k.TenantID, k.KnowledgeBaseID, k.ID).
			Updates(map[string]any{
				"description": k.Description, "profile": k.Profile,
				"summary_status": k.SummaryStatus, "updated_at": k.UpdatedAt,
			})
		if res.Error != nil || res.RowsAffected != 1 {
			return res.Error
		}
		if create != nil {
			if create.TenantID != k.TenantID || create.KnowledgeID != k.ID ||
				create.KnowledgeBaseID != k.KnowledgeBaseID || create.ChunkType != types.ChunkTypeSummary {
				return errors.New("summary chunk does not belong to published document")
			}
			if err := (&chunkRepository{db: tx}).CreateChunks(ctx, []*types.Chunk{create}); err != nil {
				return err
			}
		}
		for _, c := range updates {
			// Save would insert a missing chunk, reviving a retired summary.
			res := tx.Model(&types.Chunk{}).
				Where("tenant_id = ? AND knowledge_base_id = ?", k.TenantID, k.KnowledgeBaseID).
				Where("knowledge_id = ?", k.ID).
				Where("id = ? AND chunk_type = ?", c.ID, types.ChunkTypeSummary).
				Updates(map[string]any{
					"content": c.Content, "source_content": c.SourceContent,
					"is_enabled": c.IsEnabled, "updated_at": c.UpdatedAt,
				})
			if res.Error != nil {
				return res.Error
			}
			if res.RowsAffected != 1 {
				return errors.New("summary chunk changed during refresh")
			}
		}
		saved = true
		return nil
	})
	if errors.Is(err, errSkipParseOwner) {
		return false, nil
	}
	return saved && err == nil, err
}

// SaveParseProgress only updates worker-owned columns. A stale worker must not
// restore old source metadata, quota, enablement or a user-edited title.
func (r *knowledgeRepository) SaveParseProgress(
	ctx context.Context, k *types.Knowledge, attempt int,
) (bool, error) {
	// A moved or pre-upgrade worker can enter without BeginReparse.
	if k.ParseStatus == types.ParseStatusProcessing {
		defer r.lockLiteImages(k.ID)()
	}
	saved := false
	err := r.withParseOwner(ctx, k, attempt, func(tx *gorm.DB, current *types.Knowledge) error {
		values := map[string]any{
			"parse_status": k.ParseStatus, "error_message": common.CleanInvalidUTF8(k.ErrorMessage),
			"updated_at": time.Now().UTC(),
		}
		// Preserve user edits while filling in previously missing URL metadata.
		if k.ParseStatus == types.ParseStatusProcessing {
			if current.Type == "url" && (current.Title == "" || current.Title == current.Source) && k.Title != "" {
				values["title"] = k.Title
			}
			if current.Type == "file_url" && current.FileType == "" && k.FileType != "" {
				values["file_type"] = k.FileType
				if current.FileName == "" {
					values["file_name"] = k.FileName
				}
			}
		}
		res := tx.Model(current).Updates(values)
		saved = res.RowsAffected == 1
		return res.Error
	})
	return saved, err
}

// PublishKnowledgeIndex switches from old to new UUIDs only after all windows
// have been indexed. On a failed COMMIT the outcome may be ambiguous, so Applied
// stays true if the callback finished: never compensate possibly live UUIDs.
//
// The chunk swap and the document row are knowledge-plane; tenant accounting and
// the durable handoff are control-plane. A shared tenant keeps one transaction;
// a dedicated tenant fences, commits the swap, then records accounting and the
// handoff, so a losing fence can never leave an outbox row behind.
func (r *knowledgeRepository) PublishKnowledgeIndex(
	ctx context.Context,
	k *types.Knowledge,
	attempt int,
	chunks []*types.Chunk,
	pending *types.TaskPendingOp,
	images []*types.TaskPendingOp,
	downloadedPath string,
) (IndexPublication, error) {
	var result IndexPublication
	published := false
	// Superseded-row GC compares replacement.created_at to old.deleted_at.
	now := time.Now().UTC()
	err := runPlaneSteps(ctx, r.router, r.db, k.TenantID,
		controlStep(func(control *gorm.DB) error {
			return parseOwnerFence(control, k, attempt)
		}),
		dataStep(func(tx *gorm.DB) error {
			current, err := lockParseOwnerRow(tx, k, attempt)
			if err != nil || current == nil {
				return err
			}
			if current.ParseStatus != types.ParseStatusProcessing {
				return nil
			}
			for _, c := range chunks {
				if c == nil || c.TenantID != k.TenantID || c.KnowledgeID != k.ID ||
					c.KnowledgeBaseID != k.KnowledgeBaseID {
					return errors.New("chunk does not belong to published document")
				}
			}
			if err := retireIndexChunks(ctx, tx, k, &result.Retired); err != nil {
				return err
			}
			repo := chunkRepository{db: tx}
			for _, c := range chunks {
				c.CreatedAt = now
				c.UpdatedAt = now
			}
			if err := repo.CreateChunks(ctx, chunks); err != nil {
				return fmt.Errorf("publish chunks: %w", err)
			}
			result.StorageDelta = k.StorageSize - current.StorageSize
			values := map[string]any{
				"storage_size": k.StorageSize, "parse_status": k.ParseStatus, "summary_status": k.SummaryStatus,
				"enable_status": k.EnableStatus, "embedding_model_id": k.EmbeddingModelID,
				"description": k.Description, "profile": k.Profile,
				"processed_at": k.ProcessedAt, "updated_at": now, "error_message": k.ErrorMessage,
			}
			if k.Type == "file_url" && downloadedPath != "" {
				values["file_path"] = downloadedPath
				k.FilePath = downloadedPath
			}
			if err := tx.Model(current).Updates(values).Error; err != nil {
				return err
			}
			published = true
			return nil
		}),
		controlStep(func(control *gorm.DB) error {
			if !published {
				return nil
			}
			if err := applyIndexStorageDelta(control, k.TenantID, result.StorageDelta); err != nil {
				return err
			}
			if pending != nil {
				pending.TaskType = types.TypeKnowledgePostProcess
				pending.TenantID = k.TenantID
				pending.Scope = types.TaskScopeKnowledge
				pending.ScopeID = k.ID
				pending.Op = "publish"
				if len(images) > 0 {
					pending.Op = "await_images"
					for _, img := range images {
						img.TaskType = types.TypeImageMultimodal
						img.TenantID = k.TenantID
						img.Scope = types.TaskScopeKnowledge
						img.ScopeID = k.ID
						img.Op = "image"
						img.DedupKey = strconv.Itoa(attempt)
						img.EnqueuedAt = now
						img.ClaimedAt = &now
					}
					if err := control.CreateInBatches(images, 100).Error; err != nil {
						return fmt.Errorf("record image tasks: %w", err)
					}
				}
				pending.DedupKey = strconv.Itoa(attempt)
				pending.EnqueuedAt = now
				// Give the publishing worker time to retire the graph before replay.
				pending.ClaimedAt = &now
				if err := control.Create(pending).Error; err != nil {
					return fmt.Errorf("record post-process handoff: %w", err)
				}
			}
			result.Applied = true
			return nil
		}),
	)
	if errors.Is(err, errSkipParseOwner) {
		return result, nil
	}
	return result, err
}

// AdoptLegacyParse decides ownership under the same lock as CreateRoot.
// A pre-upgrade retry can reuse its adopted root, but must never allocate a
// newer attempt over a task that already has an explicit version.
func (r *knowledgeRepository) AdoptLegacyParse(
	ctx context.Context, k *types.Knowledge, root *types.KnowledgeProcessingSpan,
) (int, error) {
	var attempt int
	allocate := false
	// decide takes the fence and reads the latest root. It runs again right
	// before the allocation: a dedicated tenant releases the fence between
	// steps, and a versioned root committed in that gap must not be
	// superseded by an adopted one.
	decide := func(control *gorm.DB) error {
		attempt, allocate = 0, false
		if err := lockParseAttempt(control, k.ID); err != nil {
			return err
		}
		var latest types.KnowledgeProcessingSpan
		if err := control.Select("attempt", "metadata").
			Where("knowledge_id = ? AND kind = ?", k.ID, types.SpanKindRoot).
			Order("attempt DESC").Limit(1).Find(&latest).Error; err != nil {
			return err
		}
		if latest.Metadata["versioned_handoff"] == true {
			if latest.Metadata["adopted_legacy"] == true {
				attempt = latest.Attempt
			}
			return nil
		}
		allocate = true
		if root.Metadata == nil {
			root.Metadata = types.JSONMap{}
		}
		root.Metadata["adopted_legacy"] = true
		return nil
	}
	err := runPlaneSteps(ctx, r.router, r.db, k.TenantID,
		controlStep(decide),
		dataStep(func(data *gorm.DB) error {
			if !allocate {
				return nil
			}
			return validateRootSource(data, root, k)
		}),
		controlStep(func(control *gorm.DB) error {
			if !allocate {
				return nil
			}
			if err := decide(control); err != nil || !allocate {
				return err
			}
			if err := allocateRoot(ctx, control, root); err != nil {
				return err
			}
			attempt = root.Attempt
			_, err := (&knowledgeSpanRepository{db: control}).CancelOpenSpansBeforeAttempt(ctx, k.ID, attempt,
				"ATTEMPT_SUPERSEDED", "superseded by a legacy parse")
			return err
		}),
		dataStep(func(data *gorm.DB) error {
			if !allocate {
				return nil
			}
			return stampParseAttempt(data, k.ID, attempt)
		}),
	)
	return attempt, err
}

// IsAdoptedLegacyAttempt reports whether attempt was created by AdoptLegacyParse
// for a pre-upgrade task whose queued payload carried attempt=0.
func (r *knowledgeRepository) IsAdoptedLegacyAttempt(ctx context.Context, id string, attempt int) (bool, error) {
	var root types.KnowledgeProcessingSpan
	err := r.db.WithContext(ctx).Select("metadata").Where("knowledge_id = ? AND attempt = ? AND kind = ?",
		id, attempt, types.SpanKindRoot).Limit(1).Find(&root).Error
	return root.Metadata["adopted_legacy"] == true, err
}

// AllowLegacyPostProcess prevents a pre-upgrade task from borrowing a
// versioned root while it is still building a replacement index.
func (r *knowledgeRepository) AllowLegacyPostProcess(ctx context.Context, id string, attempt int) (bool, error) {
	var root types.KnowledgeProcessingSpan
	err := r.db.WithContext(ctx).Select("metadata").Where("knowledge_id = ? AND attempt = ? AND kind = ?",
		id, attempt, types.SpanKindRoot).Limit(1).Find(&root).Error
	return root.Metadata["versioned_handoff"] != true, err
}

// Unversioned deliveries can finish pre-upgrade work only. Recheck under
// the root lock even if a service already checked before doing slow work.
func lockDeliveryAttempt(tx *gorm.DB, id string, attempt int) (bool, error) {
	if attempt > 0 {
		return lockCurrentAttempt(tx, id, attempt)
	}
	if err := lockParseAttempt(tx, id); err != nil {
		return false, err
	}
	ctx := tx.Statement.Context
	latest, err := (&knowledgeSpanRepository{db: tx}).LatestAttempt(ctx, id)
	if err != nil || latest == 0 {
		return err == nil, err
	}
	return (&knowledgeRepository{db: tx}).AllowLegacyPostProcess(ctx, id, latest)
}

// commitPostProcess acknowledges the outbox entry together with the
// processing -> finalizing/completed CAS. An enqueue ACK alone cannot
// guarantee delivery, particularly when Lite restarts with an empty queue.
//
// The attempt fence and the outbox row are control-plane, while apply() runs
// against the knowledge plane. On a shared tenant both live in one database
// and stay in a single transaction; on a dedicated tenant the fence is checked
// first, the CAS commits on the data plane, and only a promoted CAS
// acknowledges the outbox entry. That ack is best effort: once the CAS has
// committed, the delivery reports the promotion even if the ack fails.
func commitPostProcess(
	ctx context.Context,
	router interfaces.DataPlaneRouter,
	control *gorm.DB,
	id string,
	attempt int,
	apply func(*gorm.DB) (bool, error),
) (bool, error) {
	var promoted bool
	ack := func(tx *gorm.DB) error {
		if !promoted || attempt <= 0 {
			return nil
		}
		return tx.Where("task_type = ? AND scope = ? AND scope_id = ? AND op = ? AND dedup_key = ?",
			types.TypeKnowledgePostProcess, types.TaskScopeKnowledge, id, "publish", strconv.Itoa(attempt)).
			Delete(&types.TaskPendingOp{}).Error
	}

	// The split path is for a dedicated plane only. A routable ID of a shared
	// tenant lives on the control plane and must keep the single transaction:
	// splitting it would ack the outbox in a separate commit for no reason and
	// lose the atomicity the shared path has always had.
	tenantID, routable := dataplaneid.TenantIDForKind(id, dataplaneid.Knowledge)
	dedicated := false
	if routable {
		var err error
		if dedicated, err = dedicatedPlane(ctx, router, tenantID); err != nil {
			return false, err
		}
	}
	if !dedicated {
		err := control.WithContext(ctx).Transaction(func(tx *gorm.DB) error {
			valid, err := lockDeliveryAttempt(tx, id, attempt)
			if err != nil || !valid {
				return err
			}
			promoted, err = apply(tx)
			if err != nil {
				return err
			}
			return ack(tx)
		})
		return promoted && err == nil, err
	}

	dataDB, err := router.ForTenant(ctx, tenantID)
	if err != nil {
		return false, err
	}
	if err := control.WithContext(ctx).Transaction(func(tx *gorm.DB) error {
		valid, err := lockDeliveryAttempt(tx, id, attempt)
		if err != nil {
			return err
		}
		if !valid {
			// Declined fences must not reach apply(): the single-database path
			// returns early inside one transaction, and the split path has to
			// stop here or it would promote a superseded delivery.
			return errSkipParseOwner
		}
		return nil
	}); err != nil {
		if errors.Is(err, errSkipParseOwner) {
			return false, nil
		}
		return false, err
	}
	if err := dataDB.WithContext(ctx).Transaction(func(tx *gorm.DB) error {
		// The control-plane fence above was released when its transaction
		// committed; a newer root may have been stamped since.
		superseded, err := parseAttemptSuperseded(tx, id, attempt)
		if err != nil || superseded {
			return err
		}
		var applyErr error
		promoted, applyErr = apply(tx)
		return applyErr
	}); err != nil {
		return false, err
	}
	// The CAS above is committed: from here on the promotion is a fact. A
	// failed ack must not be reported as a failure, or the retry would find
	// the row already past processing, read that as "cancelled" and skip the
	// enrichment fan-out, stranding the document in finalizing. The outbox
	// row left behind is harmless: the post-process replay sweep deletes any
	// entry whose document is no longer processing.
	if err := control.WithContext(context.WithoutCancel(ctx)).Transaction(ack); err != nil {
		logger.Warnf(ctx, "[KnowledgePostProcess] ack outbox for %s attempt %d failed after the data-plane "+
			"promotion committed; the replay sweep will drop it: %v", id, attempt, err)
	}
	return promoted, nil
}

// hasPendingPostProcess reports whether the document still owns a durable
// post-process handoff for its current attempt. Both inputs are control-plane
// tables, so this replaces the cross-database EXISTS of
// ExcludePendingPostProcess for dedicated tenants.
func hasPendingPostProcess(
	ctx context.Context, control *gorm.DB, tenantID uint64, knowledgeID string,
) (bool, error) {
	var latest int
	if err := control.WithContext(ctx).Model(&types.KnowledgeProcessingSpan{}).
		Where("knowledge_id = ?", knowledgeID).
		Select("COALESCE(MAX(attempt), 0)").Scan(&latest).Error; err != nil {
		return false, err
	}
	var count int64
	err := control.WithContext(ctx).Model(&types.TaskPendingOp{}).
		Where("tenant_id = ? AND task_type = ? AND scope = ? AND scope_id = ? AND op IN ? AND dedup_key = ?",
			tenantID, types.TypeKnowledgePostProcess, types.TaskScopeKnowledge, knowledgeID,
			[]string{"publish", "await_images"}, strconv.Itoa(latest)).
		Count(&count).Error
	return count > 0, err
}

// PendingPostProcessKnowledgeIDs returns the subset of ids that still own a
// durable post-process handoff. Sweeps that run across planes use it to keep
// the control-plane predicate out of a data-plane query.
func PendingPostProcessKnowledgeIDs(
	ctx context.Context, control *gorm.DB, tenantID uint64, ids []string,
) (map[string]bool, error) {
	pending := make(map[string]bool, len(ids))
	if len(ids) == 0 {
		return pending, nil
	}
	type attemptRow struct {
		KnowledgeID string `gorm:"column:knowledge_id"`
		Attempt     int    `gorm:"column:attempt"`
	}
	var attempts []attemptRow
	if err := control.WithContext(ctx).Model(&types.KnowledgeProcessingSpan{}).
		Select("knowledge_id, MAX(attempt) AS attempt").
		Where("knowledge_id IN ?", ids).
		Group("knowledge_id").Scan(&attempts).Error; err != nil {
		return nil, err
	}
	if len(attempts) == 0 {
		return pending, nil
	}
	byID := make(map[string]int, len(attempts))
	for _, row := range attempts {
		byID[row.KnowledgeID] = row.Attempt
	}
	// Only the key columns are projected: scanning the whole row would drag the
	// jsonb payload through the driver, which fails outright on drivers that
	// hand back a plain string for JSON columns.
	type opKey struct {
		ScopeID  string `gorm:"column:scope_id"`
		DedupKey string `gorm:"column:dedup_key"`
	}
	var ops []opKey
	if err := control.WithContext(ctx).Model(&types.TaskPendingOp{}).
		Select("scope_id, dedup_key").
		Where("tenant_id = ? AND task_type = ? AND scope = ? AND scope_id IN ? AND op IN ?",
			tenantID, types.TypeKnowledgePostProcess, types.TaskScopeKnowledge, ids,
			[]string{"publish", "await_images"}).
		Find(&ops).Error; err != nil {
		return nil, err
	}
	for _, op := range ops {
		if latest, ok := byID[op.ScopeID]; ok && op.DedupKey == strconv.Itoa(latest) {
			pending[op.ScopeID] = true
		}
	}
	return pending, nil
}

// ExcludePendingPostProcess keeps the startup reset and stalled-work sweep
// from failing documents whose current attempt still has a durable handoff.
func ExcludePendingPostProcess(q *gorm.DB) *gorm.DB {
	return q.Where(`NOT (parse_status = ? AND EXISTS (
   SELECT 1 FROM task_pending_ops AS pending
   WHERE pending.task_type = ? AND pending.scope = ? AND pending.op IN ('publish','await_images')
   AND pending.scope_id = knowledges.id AND pending.tenant_id = knowledges.tenant_id
   AND pending.dedup_key = CAST(COALESCE((SELECT MAX(attempt) FROM knowledge_processing_spans
       WHERE knowledge_id = knowledges.id),0) AS TEXT)
 ))`, types.ParseStatusProcessing, types.TypeKnowledgePostProcess, types.TaskScopeKnowledge)
}

func pendingImages(db *gorm.DB, p types.ImageMultimodalPayload) *gorm.DB {
	return db.Model(&types.TaskPendingOp{}).Where(
		"tenant_id = ? AND task_type = ? AND scope = ? AND scope_id = ? AND dedup_key = ? AND op = ?",
		p.TenantID, types.TypeImageMultimodal, types.TaskScopeKnowledge,
		p.KnowledgeID, strconv.Itoa(p.Attempt), "image")
}

// StartImage fences replays and extends the delivery lease over the image
// handler's 30-minute timeout. Older deliveries must not drain the new lease.
//
// The slot lives on the control plane while the liveness guard reads the
// knowledge row, so a dedicated tenant checks the document first and only then
// takes the lease: a document that stopped processing must not extend a lease.
func (r *knowledgeRepository) StartImage(ctx context.Context, p *types.ImageMultimodalPayload) (bool, error) {
	// A backlogged delivery may take a newer waiting lease. Always issue a new
	// epoch on start, including to the newest delivery. No queued payload can
	// then acknowledge the worker's slot or bypass its in-flight deadline.
	now := time.Now().UTC()
	live := false
	var claimed types.TaskPendingOp
	err := runPlaneSteps(ctx, r.router, r.db, p.TenantID,
		dataStep(func(data *gorm.DB) error {
			var count int64
			q := data.Model(&types.Knowledge{}).
				Where("id = ? AND tenant_id = ? AND knowledge_base_id = ? AND deleted_at IS NULL"+
					" AND parse_status = ?",
					p.KnowledgeID, p.TenantID, p.KnowledgeBaseID, types.ParseStatusProcessing)
			if p.Attempt > 0 {
				// A delivery of a superseded attempt must not extend a lease.
				q = q.Where("parse_attempt <= ?", p.Attempt)
			}
			err := q.Count(&count).Error
			live = err == nil && count == 1
			return err
		}),
		controlStep(func(control *gorm.DB) error {
			if !live {
				return nil
			}
			q := pendingImages(control.WithContext(ctx), *p).Model(&claimed)
			res := q.Clauses(clause.Returning{Columns: []clause.Column{{Name: "claim_epoch"}, {Name: "fail_count"}}}).
				Where("id = ? AND claim_epoch >= ? AND (claimed_at IS NULL OR claimed_at <= ?)",
					p.PendingOpID, p.ClaimEpoch, now).
				UpdateColumns(map[string]any{
					"claimed_at": now.Add(30 * time.Minute), "claim_epoch": gorm.Expr("claim_epoch + 1"),
				})
			if res.RowsAffected == 1 {
				p.ClaimEpoch = claimed.ClaimEpoch
				p.PriorFailures = claimed.FailCount
			}
			live = res.RowsAffected == 1
			return res.Error
		}),
	)
	return live && err == nil, err
}

// ReleaseImage allows a broker retry immediately. A crash instead leaves the
// slot leased until recovery. Count failed executions, never time in the queue.
func (r *knowledgeRepository) ReleaseImage(ctx context.Context, p types.ImageMultimodalPayload) error {
	return pendingImages(r.db.WithContext(ctx), p).
		Where("id = ? AND claim_epoch = ?", p.PendingOpID, p.ClaimEpoch).
		UpdateColumns(map[string]any{
			"claimed_at": time.Now().UTC(), "claim_epoch": gorm.Expr("claim_epoch + 1"),
			"fail_count": gorm.Expr("fail_count + 1"),
		}).Error
}

// A pre-upgrade image may be halfway through OCR when a new parse starts.
// Check its source again under the publication lock, including older payloads
// that carry no attempt. Their original fan-in still lives in Redis.
//
// The attempt fence is control-plane; the legacy parent-chunk probe reads the
// knowledge plane, so it is returned as a separate step instead of running
// inside the fence.
func lockImageAttempt(control *gorm.DB, p types.ImageMultimodalPayload) (bool, error) {
	if p.PendingOpID != 0 {
		return lockCurrentAttempt(control, p.KnowledgeID, p.Attempt)
	}
	if err := lockParseAttempt(control, p.KnowledgeID); err != nil {
		return false, err
	}
	ctx := control.Statement.Context
	latest, err := (&knowledgeSpanRepository{db: control}).LatestAttempt(ctx, p.KnowledgeID)
	if err != nil || (p.Attempt > 0 && latest != p.Attempt) {
		return false, err
	}
	allowed, err := (&knowledgeRepository{db: control}).AllowLegacyPostProcess(ctx, p.KnowledgeID, latest)
	if err != nil || !allowed || p.ChunkID == "" {
		return allowed, err
	}
	return true, nil
}

// legacyImageParentExists reports whether a pre-upgrade payload's source chunk
// is still the document's live copy.
func legacyImageParentExists(data *gorm.DB, p types.ImageMultimodalPayload) (bool, error) {
	var parents int64
	err := data.Model(&types.Chunk{}).
		Where("id = ? AND knowledge_id = ? AND knowledge_base_id = ? AND tenant_id = ?",
			p.ChunkID, p.KnowledgeID, p.KnowledgeBaseID, p.TenantID).Count(&parents).Error
	return parents == 1, err
}

// errImageSlotLost marks a delivery whose durable slot was already consumed by
// another worker, so the chunks it staged must be withdrawn.
var errImageSlotLost = errors.New("image slot already consumed")

// FinishImage deletes exactly one durable slot. The last one makes the
// existing post-process op deliverable in the same transaction.
//
// The attempt fence and the durable slots are control-plane; the document lock
// and the generated chunks are knowledge-plane. A shared tenant keeps one
// transaction. A dedicated tenant fences, stages the chunks, then consumes the
// slot, and withdraws the staged chunks when the slot turns out to be lost —
// a crash between the two commits leaves the slot leased for recovery instead
// of publishing chunks nobody owns.
func (r *knowledgeRepository) FinishImage(
	ctx context.Context,
	p types.ImageMultimodalPayload,
	chunks []*types.Chunk,
) (*types.TaskPendingOp, bool, error) {
	var ready *types.TaskPendingOp
	applied := false
	fenced := false
	slotConsumed := false
	var staged []string
	err := runPlaneSteps(ctx, r.router, r.db, p.TenantID,
		controlStep(func(control *gorm.DB) error {
			valid, err := lockImageAttempt(control, p)
			fenced = err == nil && valid
			return err
		}),
		dataStep(func(data *gorm.DB) error {
			if !fenced {
				return nil
			}
			if p.PendingOpID == 0 {
				exists, err := legacyImageParentExists(data, p)
				if err != nil || !exists {
					fenced = false
					return err
				}
			}
			superseded, err := parseAttemptSuperseded(data, p.KnowledgeID, p.Attempt)
			if err != nil {
				return err
			}
			if superseded {
				fenced = false
				return nil
			}
			var current types.Knowledge
			err = data.Clauses(clause.Locking{Strength: "UPDATE"}).Select("id").
				Where("id = ? AND tenant_id = ? AND knowledge_base_id = ? AND parse_status = ?",
					p.KnowledgeID, p.TenantID, p.KnowledgeBaseID, types.ParseStatusProcessing).
				Take(&current).Error
			if errors.Is(err, gorm.ErrRecordNotFound) {
				fenced = false
				return nil
			}
			if err != nil {
				return err
			}
			for _, c := range chunks {
				if c == nil || c.TenantID != p.TenantID || c.KnowledgeID != p.KnowledgeID ||
					c.KnowledgeBaseID != p.KnowledgeBaseID || c.ParentChunkID != p.ChunkID {
					return errors.New("image chunk does not belong to pending task")
				}
				staged = append(staged, c.ID)
			}
			if len(chunks) > 0 {
				if err := (&chunkRepository{db: data}).CreateChunks(ctx, chunks); err != nil {
					return err
				}
			}
			return nil
		}),
		controlStep(func(control *gorm.DB) error {
			if !fenced {
				return nil
			}
			if p.PendingOpID == 0 {
				applied = true
				return nil
			}
			res := pendingImages(control, p).Where("id = ? AND claim_epoch = ?", p.PendingOpID, p.ClaimEpoch).
				Delete(&types.TaskPendingOp{})
			if res.Error != nil {
				return res.Error
			}
			if res.RowsAffected == 0 {
				return errImageSlotLost
			}
			slotConsumed = true
			var count int64
			if err := pendingImages(control, p).Count(&count).Error; err != nil || count > 0 {
				applied = err == nil
				return err
			}
			var op types.TaskPendingOp
			err := control.Clauses(clause.Locking{Strength: "UPDATE"}).
				Where("tenant_id = ? AND task_type = ? AND scope = ? AND scope_id = ? AND dedup_key = ? AND op = ?",
					p.TenantID, types.TypeKnowledgePostProcess, types.TaskScopeKnowledge,
					p.KnowledgeID, strconv.Itoa(p.Attempt), "await_images").
				Take(&op).Error
			if err != nil {
				return err
			}
			if err := control.Model(&op).
				Updates(map[string]any{"op": "publish", "claimed_at": time.Now().UTC()}).
				Error; err != nil {
				return err
			}
			ready = &op
			applied = true
			return nil
		}),
	)
	// A lost slot must not leave the chunks this delivery already staged.
	if err != nil && !slotConsumed && len(staged) > 0 {
		r.withdrawStagedImageChunks(ctx, p.TenantID, staged)
	}
	if errors.Is(err, errImageSlotLost) {
		return nil, false, nil
	}
	return ready, applied, err
}

// withdrawStagedImageChunks removes chunks a delivery staged before its slot
// was found consumed. Best effort: the vector index cleanup stays with the
// caller, which knows the engine that staged it.
func (r *knowledgeRepository) withdrawStagedImageChunks(ctx context.Context, tenantID uint64, ids []string) {
	data, err := dbForTenant(ctx, r.router, r.db, tenantID)
	if err != nil {
		return
	}
	_ = data.WithContext(ctx).Where("id IN ?", ids).Delete(&types.Chunk{}).Error
}

// PublishTableChunks accepts at most one set of generated table chunks for
// the active index. A later reparse or a concurrent duplicate may win first.
func (r *knowledgeRepository) PublishTableChunks(
	ctx context.Context,
	k *types.Knowledge,
	attempt int,
	chunks []*types.Chunk,
) (bool, error) {
	applied := false
	err := r.withPlanes(ctx, k.TenantID, func(control *gorm.DB) error {
		valid, err := lockDeliveryAttempt(control, k.ID, attempt)
		if err != nil {
			return err
		}
		if !valid {
			return errSkipParseOwner
		}
		return nil
	}, func(tx *gorm.DB) error {
		if err := fenceParseAttempt(tx, k.ID, attempt); err != nil {
			return err
		}
		var current types.Knowledge
		err := tx.Clauses(clause.Locking{Strength: "UPDATE"}).
			Where("tenant_id = ? AND knowledge_base_id = ? AND id = ?", k.TenantID, k.KnowledgeBaseID, k.ID).
			Where("parse_status IN ?", []string{
				types.ParseStatusProcessing, types.ParseStatusFinalizing, types.ParseStatusCompleted,
			}).
			Take(&current).Error
		if errors.Is(err, gorm.ErrRecordNotFound) {
			return nil
		}
		if err != nil {
			return err
		}
		matches, err := sameParseSource(k, &current)
		if err != nil || !matches {
			return err
		}
		var count int64
		if err := tx.Model(&types.Chunk{}).
			Where("tenant_id = ? AND knowledge_id = ? AND chunk_type IN ?", k.TenantID, k.ID,
				[]types.ChunkType{
					types.ChunkTypeTableSummary,
					types.ChunkTypeTableColumn,
				}).
			Count(&count).
			Error; err != nil ||
			count > 0 {
			return err
		}
		for _, c := range chunks {
			if c == nil || c.TenantID != k.TenantID || c.KnowledgeBaseID != k.KnowledgeBaseID ||
				c.KnowledgeID != k.ID {
				return errors.New("table chunk does not belong to published document")
			}
		}
		if err := (&chunkRepository{db: tx}).CreateChunks(ctx, chunks); err != nil {
			return err
		}
		applied = true
		return nil
	})
	if errors.Is(err, errSkipParseOwner) {
		return false, nil
	}
	return applied, err
}
