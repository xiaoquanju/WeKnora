package dataplaneid

import (
	"testing"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"
)

func TestNewProducesRoutable36ByteIDs(t *testing.T) {
	cases := []struct {
		kind Kind
		gen  func(uint64) string
	}{
		{Knowledge, NewKnowledgeID},
		{Chunk, NewChunkID},
		{WikiPage, NewWikiPageID},
		{Tag, NewTagID},
	}
	for _, tc := range cases {
		t.Run(string(tc.kind), func(t *testing.T) {
			id := tc.gen(10000)
			require.Len(t, id, 36, "must fit the existing VARCHAR(36) columns")

			kind, tenantID, err := Parse(id)
			require.NoError(t, err)
			require.Equal(t, tc.kind, kind)
			require.Equal(t, uint64(10000), tenantID)
			require.True(t, IsRoutable(id))

			extracted, ok := TenantIDForKind(id, tc.kind)
			require.True(t, ok)
			require.Equal(t, uint64(10000), extracted)

			_, wrongKind := TenantIDForKind(id, Chunk)
			if tc.kind != Chunk {
				require.False(t, wrongKind)
			}
		})
	}
}

func TestNewEncodesFullUint64Tenant(t *testing.T) {
	id := New(Knowledge, ^uint64(0))
	_, tenantID, err := Parse(id)
	require.NoError(t, err)
	require.Equal(t, ^uint64(0), tenantID)
}

func TestNewPanicsOnUnknownKind(t *testing.T) {
	require.Panics(t, func() { New(Kind("zz"), 1) })
}

func TestParseRejectsLegacyAndCorruptIDs(t *testing.T) {
	legacy := uuid.New().String()
	require.Len(t, legacy, 36)

	for name, id := range map[string]string{
		"legacy uuid":  legacy,
		"empty":        "",
		"short":        "kg0000000000002710_abc",
		"long":         "kg0000000000002710_abcdefghijklmnopqrstu",
		"unknown kind": "zz0000000000002710_" + "abcdefghijklmnopq",
	} {
		t.Run(name, func(t *testing.T) {
			_, _, err := Parse(id)
			require.ErrorIs(t, err, ErrNotRoutable)
			_, ok := TenantID(id)
			require.False(t, ok)
			require.False(t, IsRoutable(id))
		})
	}

	for name, id := range map[string]string{
		"bad tenant hex":  "kgZZZZZZZZZZZZZZZZ_abcdefghijklmnopq",
		"uppercase hex":   "kg000000000000271A_abcdefghijklmnopq",
		"bad random char": "kg0000000000002710_abcdefghijklmnop-",
	} {
		t.Run(name, func(t *testing.T) {
			_, _, err := Parse(id)
			require.ErrorIs(t, err, ErrMalformed)
			require.False(t, IsRoutable(id))
		})
	}
}

func TestGeneratedIDsAreUnique(t *testing.T) {
	seen := make(map[string]struct{}, 2000)
	for i := 0; i < 2000; i++ {
		id := NewChunkID(10000)
		_, duplicate := seen[id]
		require.False(t, duplicate)
		seen[id] = struct{}{}
	}
}
