// Package dataplaneid implements tenant-routable identifiers for entities
// stored on a knowledge data plane.
//
// A routable ID encodes the owning tenant directly in the string so a data
// plane router can pick the right database without consulting a side index in
// the control-plane database. The format is fixed width and deliberately fits
// the existing VARCHAR(36) columns used by knowledges, chunks, wiki_pages and
// knowledge_tags:
//
//	<2-char kind prefix><16-char lowercase hex tenant id>_<17-char random>
//	 e.g. kg0000000000002710_9ZkQ2vLm8RbT4xN3a
//
// That is exactly 36 bytes, the same width as a canonical UUID string, so no
// schema change is required. The 17 base62 characters carry ~101 bits of
// randomness from crypto/rand.
//
// Legacy (UUID) identifiers are not routable: Parse reports them as such and
// ID-only lookups fall back to the control-plane database, where every shared
// tenant's rows live.
package dataplaneid

import (
	"crypto/rand"
	"errors"
	"fmt"
	"strconv"
	"strings"
)

// Kind identifies the entity family encoded in a routable ID.
type Kind string

const (
	// Knowledge is the prefix family for knowledges.id.
	Knowledge Kind = "kg"
	// Chunk is the prefix family for chunks.id.
	Chunk Kind = "ck"
	// WikiPage is the prefix family for wiki_pages.id.
	WikiPage Kind = "wp"
	// Tag is the prefix family for knowledge_tags.id.
	Tag Kind = "tg"
)

const (
	prefixLen  = 2
	tenantLen  = 16
	randomLen  = 17
	totalLen   = prefixLen + tenantLen + 1 + randomLen // 36
	base62Mask = 248                                   // 62 * 4, largest multiple of 62 fitting in a byte
)

const (
	alphabet = "0123456789ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz"
	hexLower = "0123456789abcdef"
)

var (
	// ErrNotRoutable means the ID is not a dataplane ID (typically a legacy
	// UUID). Callers should fall back to the shared database.
	ErrNotRoutable = errors.New("dataplaneid: not a routable id")
	// ErrMalformed means the ID looks like a dataplane ID but is corrupt.
	ErrMalformed = errors.New("dataplaneid: malformed routable id")
	// ErrUnknownKind means the encoded family is not one of the known kinds.
	ErrUnknownKind = errors.New("dataplaneid: unknown id kind")
)

// KnownKinds returns every supported ID family.
func KnownKinds() []Kind {
	return []Kind{Knowledge, Chunk, WikiPage, Tag}
}

func validKind(k Kind) bool {
	for _, known := range KnownKinds() {
		if k == known {
			return true
		}
	}
	return false
}

// New builds a routable ID for the given entity family and tenant.
//
// It panics on an unknown kind: kinds are compile-time constants at every call
// site, so a bad kind is a programming error rather than a runtime condition.
// Randomness comes from crypto/rand, which since Go 1.24 panics instead of
// returning an error when the system source fails.
func New(kind Kind, tenantID uint64) string {
	if !validKind(kind) {
		panic(fmt.Sprintf("%v: %q", ErrUnknownKind, kind))
	}
	return fmt.Sprintf("%s%016x_%s", kind, tenantID, randomString())
}

// NewKnowledgeID builds a routable knowledge ID.
func NewKnowledgeID(tenantID uint64) string { return New(Knowledge, tenantID) }

// NewChunkID builds a routable chunk ID.
func NewChunkID(tenantID uint64) string { return New(Chunk, tenantID) }

// NewWikiPageID builds a routable wiki page/folder/revision/issue ID.
func NewWikiPageID(tenantID uint64) string { return New(WikiPage, tenantID) }

// NewTagID builds a routable knowledge tag ID.
func NewTagID(tenantID uint64) string { return New(Tag, tenantID) }

func randomString() string {
	out := make([]byte, randomLen)
	buf := make([]byte, randomLen*2)
	for i := range out {
		for {
			// Rejection sampling keeps every base62 character equally likely.
			if _, err := rand.Read(buf[:1]); err != nil {
				panic(fmt.Sprintf("dataplaneid: generate random suffix: %v", err))
			}
			b := buf[0]
			if b < base62Mask {
				out[i] = alphabet[int(b)%len(alphabet)]
				break
			}
		}
	}
	return string(out)
}

// IsRoutable reports whether id is a well-formed routable ID of any kind.
func IsRoutable(id string) bool {
	_, _, err := Parse(id)
	return err == nil
}

// Parse returns the entity family and owning tenant encoded in id.
// Legacy UUIDs and arbitrary strings yield ErrNotRoutable; strings that carry
// a known prefix but are corrupt yield ErrMalformed or ErrUnknownKind.
func Parse(id string) (Kind, uint64, error) {
	if len(id) != totalLen || id[prefixLen+tenantLen] != '_' {
		return "", 0, ErrNotRoutable
	}
	kind := Kind(id[:prefixLen])
	if !validKind(kind) {
		return "", 0, ErrNotRoutable
	}
	tenantHex := id[prefixLen : prefixLen+tenantLen]
	for _, c := range tenantHex {
		if !strings.ContainsRune(hexLower, c) {
			return "", 0, ErrMalformed
		}
	}
	parsed, err := strconv.ParseUint(tenantHex, 16, 64)
	if err != nil {
		return "", 0, ErrMalformed
	}
	for _, c := range id[prefixLen+tenantLen+1:] {
		if !strings.ContainsRune(alphabet, c) {
			return "", 0, ErrMalformed
		}
	}
	return kind, parsed, nil
}

// TenantID extracts the owning tenant from any routable ID. The boolean is
// false for legacy IDs, which tells the router to use the shared database.
func TenantID(id string) (uint64, bool) {
	_, tenantID, err := Parse(id)
	return tenantID, err == nil
}

// TenantIDForKind extracts the owning tenant only when id belongs to kind.
// A routable ID of a different family is treated as not routable so callers
// never route a chunk lookup through a knowledge-shaped ID by accident.
func TenantIDForKind(id string, kind Kind) (uint64, bool) {
	parsedKind, tenantID, err := Parse(id)
	if err != nil || parsedKind != kind {
		return 0, false
	}
	return tenantID, true
}
