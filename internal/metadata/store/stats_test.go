package store

import (
	"context"
	"strings"
	"testing"
	"time"

	"github.com/dgraph-io/badger/v4"
	castorv1 "github.com/tharunn0/castor/api/gen/go/castor/v1"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"
)

const mib = 1 << 20

func putRecords(t *testing.T, s *Store, records map[string]proto.Message) {
	t.Helper()
	err := s.DB().Update(func(txn *badger.Txn) error {
		for k, m := range records {
			val, err := proto.Marshal(m)
			if err != nil {
				return err
			}
			if err := txn.Set([]byte(k), val); err != nil {
				return err
			}
		}
		return nil
	})
	if err != nil {
		t.Fatalf("seed records: %v", err)
	}
}

func hashOf(c byte) string { return strings.Repeat(string(c), 64) }

func TestStorageStats_Empty(t *testing.T) {
	st, err := newTestStore(t).StorageStats(context.Background(), 3)
	if err != nil {
		t.Fatalf("StorageStats: %v", err)
	}
	if want := (StorageStats{TargetReplicas: 3}); st != want {
		t.Fatalf("stats = %+v, want zeros", st)
	}
}

func TestStorageStats_Synthetic(t *testing.T) {
	s := newTestStore(t)
	three := []string{"d0:9101", "d1:9101", "d2:9101"}
	older := time.Date(2026, 11, 7, 22, 30, 0, 0, time.UTC)
	newer := older.Add(time.Hour)

	putRecords(t, s, map[string]proto.Message{
		string(BucketKey("live")):    &castorv1.BucketRecord{Name: "live"},
		string(BucketKey("other")):   &castorv1.BucketRecord{Name: "other"},
		string(BucketKey("removed")): &castorv1.BucketRecord{Name: "removed", IsDeleted: true},

		// Two objects sharing chunks a and b: 8 MiB logical each, 3 refs each.
		string(ManifestKey("live", "x")): &castorv1.ManifestRecord{Status: "committed", Size: 8 * mib, ChunkIds: []string{hashOf('a'), hashOf('b'), hashOf('c')}},
		string(ManifestKey("live", "y")): &castorv1.ManifestRecord{Status: "committed", Size: 8 * mib, ChunkIds: []string{hashOf('a'), hashOf('b'), hashOf('d')}},
		string(ManifestKey("live", "z")): &castorv1.ManifestRecord{Status: "deleted", Size: 99 * mib, ChunkIds: []string{hashOf('e')}},

		// Live chunks: a,b fully replicated; c under-replicated; d with no replicas.
		string(ChunkKey(hashOf('a'))): &castorv1.ChunkLocationRecord{Size: 4 * mib, RefCount: 2, Nodes: three},
		string(ChunkKey(hashOf('b'))): &castorv1.ChunkLocationRecord{Size: 2 * mib, RefCount: 2, Nodes: three},
		string(ChunkKey(hashOf('c'))): &castorv1.ChunkLocationRecord{Size: 2 * mib, RefCount: 1, Nodes: three[:2]},
		string(ChunkKey(hashOf('d'))): &castorv1.ChunkLocationRecord{Size: 2 * mib, RefCount: 1},
		// Quarantined chunks: their replicas still count as stored.
		string(ChunkKey(hashOf('e'))): &castorv1.ChunkLocationRecord{Size: 1 * mib, Nodes: three, OrphanedAt: timestamppb.New(newer)},
		string(ChunkKey(hashOf('f'))): &castorv1.ChunkLocationRecord{Size: 3 * mib, Nodes: three[:1], OrphanedAt: timestamppb.New(older)},

		// Only pending uploads count; completed/aborted sessions are history.
		string(MultipartKey("u1")):        &castorv1.MultipartRecord{Status: "pending"},
		string(MultipartKey("u2")):        &castorv1.MultipartRecord{Status: "completed"},
		string(MultipartKey("u3")):        &castorv1.MultipartRecord{Status: "aborted"},
		string(MultipartPartKey("u1", 1)): &castorv1.PartRecord{UploadId: "u1", PartNumber: 1},
	})

	st, err := s.StorageStats(context.Background(), 3)
	if err != nil {
		t.Fatalf("StorageStats: %v", err)
	}

	want := StorageStats{
		Buckets:               2,
		Objects:               2,
		DeletedObjects:        1,
		ChunkRefs:             6,
		LogicalBytes:          16 * mib,
		UniqueChunks:          4,
		UniqueBytes:           10 * mib,
		StoredBytes:           (4+2)*mib*3 + 2*mib*2 + 0 + 1*mib*3 + 3*mib*1,
		TargetReplicas:        3,
		UnderReplicatedChunks: 1,
		ZeroReplicaChunks:     1,
		QuarantineChunks:      2,
		QuarantineBytes:       4 * mib,
		PendingUploads:        1,
	}
	if st.OldestOrphanedAt == nil || !st.OldestOrphanedAt.Equal(older) {
		t.Fatalf("OldestOrphanedAt = %v, want %v", st.OldestOrphanedAt, older)
	}
	st.OldestOrphanedAt = nil
	if st != want {
		t.Fatalf("stats =\n%+v\nwant\n%+v", st, want)
	}
}

func TestStorageStats_DedupThroughCommits(t *testing.T) {
	s := newTestStore(t)
	ctx := context.Background()
	if _, err := s.CreateBucket(ctx, "b", "owner", nil); err != nil {
		t.Fatalf("CreateBucket: %v", err)
	}

	// The same 9 MiB object (4 + 4 + 1 MiB chunks) stored under two keys.
	sizes := map[string]int64{hashOf('1'): 4 * mib, hashOf('2'): 4 * mib, hashOf('3'): 1 * mib}
	ids := []string{hashOf('1'), hashOf('2'), hashOf('3')}
	placements := make([]*castorv1.ChunkPlacement, 0, len(ids))
	for _, id := range ids {
		placements = append(placements, &castorv1.ChunkPlacement{ChunkHash: id, Size: sizes[id], NodeAddresses: []string{"d0", "d1", "d2"}})
	}
	for _, key := range []string{"copy-1", "copy-2"} {
		if _, err := s.CommitManifest(ctx, &castorv1.CommitManifestRequest{
			Bucket: "b", Key: key, Size: 9 * mib, ChunkIds: ids, ChunkPlacements: placements,
		}); err != nil {
			t.Fatalf("CommitManifest %s: %v", key, err)
		}
	}

	st, err := s.StorageStats(ctx, 3)
	if err != nil {
		t.Fatalf("StorageStats: %v", err)
	}
	if st.Objects != 2 || st.ChunkRefs != 6 || st.UniqueChunks != 3 {
		t.Fatalf("objects/refs/unique = %d/%d/%d, want 2/6/3", st.Objects, st.ChunkRefs, st.UniqueChunks)
	}
	if st.LogicalBytes != 18*mib || st.UniqueBytes != 9*mib || st.StoredBytes != 27*mib {
		t.Fatalf("logical/unique/stored = %d/%d/%d", st.LogicalBytes, st.UniqueBytes, st.StoredBytes)
	}

	// Deleting one copy drops it to a tombstone; the chunks stay live via the other.
	if err := s.DeleteManifest(ctx, "b", "copy-1"); err != nil {
		t.Fatalf("DeleteManifest: %v", err)
	}
	st, err = s.StorageStats(ctx, 3)
	if err != nil {
		t.Fatalf("StorageStats: %v", err)
	}
	if st.Objects != 1 || st.DeletedObjects != 1 || st.UniqueChunks != 3 || st.QuarantineChunks != 0 {
		t.Fatalf("after delete: %+v", st)
	}
}

func TestStorageStats_CanceledContext(t *testing.T) {
	s := newTestStore(t)
	putRecords(t, s, map[string]proto.Message{string(BucketKey("b")): &castorv1.BucketRecord{Name: "b"}})

	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if _, err := s.StorageStats(ctx, 3); err == nil {
		t.Fatal("expected context error")
	}
}
