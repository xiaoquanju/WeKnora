package service

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"sort"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/Tencent/WeKnora/internal/types"
	"github.com/hibiken/asynq"
)

// DocumentWikiStartRequest bounds one operator request, not the automatic worker pool.
type DocumentWikiStartRequest struct {
	KnowledgeID     string `json:"knowledge_id,omitempty"`
	KnowledgeBaseID string `json:"knowledge_base_id,omitempty"`
	Search          string `json:"search,omitempty"`
	Count           int    `json:"count"`
}

// Valid rejects unbounded requests and ambiguous single-document batches.
func (r DocumentWikiStartRequest) Valid() bool {
	return r.Count >= 1 && r.Count <= 100 && validWikiStartKnowledgeID(r.KnowledgeID) &&
		validWikiStartKnowledgeID(r.KnowledgeBaseID) &&
		utf8.RuneCountInString(r.Search) <= 200 && (r.KnowledgeID == "" || r.Count == 1)
}

// DocumentWikiStartResult reports queue acceptance, never completed Wiki generation.
type DocumentWikiStartResult struct {
	Requested     int `json:"requested"`
	Started       int `json:"started"`
	AlreadyQueued int `json:"already_queued"`
}

// wikiStartCandidate is one document whose durable Wiki op may be re-armed.
type wikiStartCandidate struct {
	id              string
	tenantID        uint64
	knowledgeBaseID string
	anchorID        int64
}

// StartWiki re-arms existing operations without rewriting their payload or failure budget.
func (s *DocumentProgressService) StartWiki(
	ctx context.Context, request DocumentWikiStartRequest,
) (*DocumentWikiStartResult, error) {
	if !request.Valid() {
		return nil, errors.New("invalid Wiki start request")
	}
	if s.task == nil {
		return nil, errors.New("wiki task queue is unavailable")
	}
	result := &DocumentWikiStartResult{Requested: request.Count}
	// Bound candidate scans even when many older rows already have a trigger.
	// Documents on an unreachable dedicated plane are skipped (and logged by
	// documents); they cannot be re-armed until the plane is back anyway.
	docs, _, err := s.documents(ctx, DocumentProgressFilter{
		KnowledgeBaseID: request.KnowledgeBaseID, Search: request.Search, Status: "all",
	}, request.KnowledgeID)
	if err != nil {
		return nil, err
	}
	states, err := s.loadStates(ctx, docs)
	if err != nil {
		return nil, err
	}
	stale := time.Now().UTC().Add(-wikiClaimLifetime())
	candidates := make([]wikiStartCandidate, 0, len(docs))
	for _, doc := range docs {
		state, ok := states[doc.ID]
		if !ok {
			continue
		}
		if doc.ParseStatus != types.ParseStatusCompleted && doc.ParseStatus != types.ParseStatusFinalizing {
			continue
		}
		if state.kb == nil || !state.kb.IsWikiAutoGenerateEnabled() {
			continue
		}
		anchorID, found := state.anchorOpID(doc)
		if !found || state.hasClaimedOp(doc, stale) {
			continue
		}
		candidates = append(candidates, wikiStartCandidate{
			id:              doc.ID,
			tenantID:        doc.TenantID,
			knowledgeBaseID: doc.KnowledgeBaseID,
			anchorID:        anchorID,
		})
	}
	sort.SliceStable(candidates, func(i, j int) bool {
		if candidates[i].anchorID != candidates[j].anchorID {
			return candidates[i].anchorID < candidates[j].anchorID
		}
		return candidates[i].id < candidates[j].id
	})
	if len(candidates) > 1000 {
		candidates = candidates[:1000]
	}
	type kbLangKey struct {
		tenantID uint64
		kbID     string
	}
	langCache := make(map[kbLangKey]string)
	for _, candidate := range candidates {
		if result.Started >= request.Count {
			break
		}
		lk := kbLangKey{tenantID: candidate.tenantID, kbID: candidate.knowledgeBaseID}
		lang, cached := langCache[lk]
		if !cached {
			lang = WikiPendingLanguage(ctx, s.db, candidate.tenantID, candidate.knowledgeBaseID)
			langCache[lk] = lang
		}
		payload := WikiIngestPayload{
			TenantID: candidate.tenantID, KnowledgeBaseID: candidate.knowledgeBaseID, KnowledgeID: candidate.id,
			Language: lang,
		}
		raw, err := json.Marshal(payload)
		if err != nil {
			return result, err
		}
		identity := fmt.Sprintf("%d:%s:%s:%d",
			candidate.tenantID, candidate.knowledgeBaseID, candidate.id, candidate.anchorID)
		digest := sha256.Sum256([]byte(identity))
		task := asynq.NewTask(types.TypeWikiIngest, raw, asynq.Queue(types.QueueWiki),
			asynq.MaxRetry(wikiIngestMaxRetry), asynq.Timeout(WikiIngestTimeout()))
		_, err = s.task.Enqueue(task, asynq.TaskID(fmt.Sprintf("wiki-start-%x", digest[:16])))
		if errors.Is(err, asynq.ErrTaskIDConflict) || errors.Is(err, asynq.ErrDuplicateTask) {
			result.AlreadyQueued++
			continue
		}
		if err != nil {
			return result, fmt.Errorf("enqueue Wiki start: %w", err)
		}
		result.Started++
	}
	return result, nil
}

func validWikiStartKnowledgeID(id string) bool {
	return len(id) <= 64 && strings.TrimSpace(id) == id
}
