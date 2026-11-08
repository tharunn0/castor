package store

import (
	"context"
	"time"

	"github.com/dgraph-io/badger/v4"
	castorv1 "github.com/tharunn0/castor/api/gen/go/castor/v1"
	"google.golang.org/protobuf/proto"
)

// StorageStats summarises the metadata keyspace. All fields come from one
// read transaction, so they are mutually consistent.
type StorageStats struct {
	Buckets        int64
	Objects        int64
	DeletedObjects int64
	ChunkRefs      int64
	LogicalBytes   int64

	// Live chunks: ref_count > 0, one copy each.
	UniqueChunks int64
	UniqueBytes  int64
	// StoredBytes is size × replicas over every chunk record, quarantined
	// ones included, because their replicas stay on disk until GC.
	StoredBytes int64

	TargetReplicas        int
	UnderReplicatedChunks int64
	ZeroReplicaChunks     int64

	QuarantineChunks int64
	QuarantineBytes  int64
	OldestOrphanedAt *time.Time

	PendingUploads int64
}

func (s *Store) StorageStats(ctx context.Context, targetReplicas int) (StorageStats, error) {
	st := StorageStats{TargetReplicas: targetReplicas}

	err := s.db.View(func(txn *badger.Txn) error {
		var bucket castorv1.BucketRecord
		if err := scanPrefix(ctx, txn, BucketPrefix(), &bucket, func() {
			if !bucket.IsDeleted {
				st.Buckets++
			}
		}); err != nil {
			return err
		}

		var manifest castorv1.ManifestRecord
		if err := scanPrefix(ctx, txn, AllManifestsPrefix(), &manifest, func() {
			switch manifest.Status {
			case "committed":
				st.Objects++
				st.LogicalBytes += manifest.Size
				st.ChunkRefs += int64(len(manifest.ChunkIds))
			case "deleted":
				st.DeletedObjects++
			}
		}); err != nil {
			return err
		}

		var chunk castorv1.ChunkLocationRecord
		if err := scanPrefix(ctx, txn, ChunkPrefix(), &chunk, func() {
			replicas := len(chunk.Nodes)
			st.StoredBytes += chunk.Size * int64(replicas)
			if chunk.RefCount <= 0 {
				st.QuarantineChunks++
				st.QuarantineBytes += chunk.Size
				if chunk.OrphanedAt != nil {
					t := chunk.OrphanedAt.AsTime().UTC()
					if st.OldestOrphanedAt == nil || t.Before(*st.OldestOrphanedAt) {
						st.OldestOrphanedAt = &t
					}
				}
				return
			}
			st.UniqueChunks++
			st.UniqueBytes += chunk.Size
			switch {
			case replicas == 0:
				st.ZeroReplicaChunks++
			case replicas < targetReplicas:
				st.UnderReplicatedChunks++
			}
		}); err != nil {
			return err
		}

		var upload castorv1.MultipartRecord
		return scanPrefix(ctx, txn, MultipartPrefix(), &upload, func() {
			if upload.Status == "pending" {
				st.PendingUploads++
			}
		})
	})
	if err != nil {
		return StorageStats{}, err
	}
	return st, nil
}

// scanPrefix decodes every value under prefix into msg (reset per item) and
// calls visit after each decode.
func scanPrefix(ctx context.Context, txn *badger.Txn, prefix []byte, msg proto.Message, visit func()) error {
	opts := badger.DefaultIteratorOptions
	opts.Prefix = prefix
	it := txn.NewIterator(opts)
	defer it.Close()

	for it.Seek(prefix); it.ValidForPrefix(prefix); it.Next() {
		if err := ctx.Err(); err != nil {
			return err
		}
		proto.Reset(msg)
		if err := it.Item().Value(func(val []byte) error {
			return proto.Unmarshal(val, msg)
		}); err != nil {
			return err
		}
		visit()
	}
	return nil
}
