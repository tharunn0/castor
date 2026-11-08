package storage

import (
	"bytes"
	"context"
	"crypto/rand"
	"errors"
	"os"
	"path/filepath"
	"sync"
	"testing"
)

func newCounterStore(t *testing.T) *Storage {
	t.Helper()
	s, err := New(t.TempDir(), MaxChunkSize)
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	return s
}

func randomBytes(t *testing.T, n int) ([]byte, string) {
	t.Helper()
	buf := make([]byte, n)
	if _, err := rand.Read(buf); err != nil {
		t.Fatalf("rand: %v", err)
	}
	return buf, hashGen(buf)
}

func assertCounters(t *testing.T, s *Storage, chunks int64, staging int32) {
	t.Helper()
	if got := s.ChunkCount(); got != chunks {
		t.Fatalf("ChunkCount = %d, want %d", got, chunks)
	}
	if got := s.StagingFiles(); got != staging {
		t.Fatalf("StagingFiles = %d, want %d", got, staging)
	}
}

func TestCounters_WriteDuplicateDelete(t *testing.T) {
	s := newCounterStore(t)
	ctx := context.Background()
	data, hash := randomBytes(t, 1<<20)

	if _, err := s.WriteChunk(ctx, bytes.NewReader(data), hash); err != nil {
		t.Fatalf("write: %v", err)
	}
	assertCounters(t, s, 1, 0)

	if _, err := s.WriteChunk(ctx, bytes.NewReader(data), hash); err != nil {
		t.Fatalf("duplicate write: %v", err)
	}
	assertCounters(t, s, 1, 0)

	other, otherHash := randomBytes(t, 1<<20)
	if _, err := s.WriteChunk(ctx, bytes.NewReader(other), otherHash); err != nil {
		t.Fatalf("second chunk: %v", err)
	}
	assertCounters(t, s, 2, 0)

	if deleted, err := s.DeleteChunk(hash); err != nil || !deleted {
		t.Fatalf("delete = %v, %v", deleted, err)
	}
	assertCounters(t, s, 1, 0)

	if deleted, err := s.DeleteChunk(hash); err != nil || deleted {
		t.Fatalf("second delete = %v, %v; want not deleted", deleted, err)
	}
	assertCounters(t, s, 1, 0)
}

func TestCounters_FailedWriteLeavesCountsUnchanged(t *testing.T) {
	s := newCounterStore(t)
	data, _ := randomBytes(t, 1<<20)

	_, err := s.WriteChunk(context.Background(), bytes.NewReader(data), hashGen([]byte("other")))
	if !errors.Is(err, ErrHashMismatch) {
		t.Fatalf("err = %v, want ErrHashMismatch", err)
	}
	assertCounters(t, s, 0, 0)
}

func TestCounters_ConcurrentIdenticalWritesCountOnce(t *testing.T) {
	s := newCounterStore(t)
	data, hash := randomBytes(t, 256<<10)

	var wg sync.WaitGroup
	errs := make(chan error, 16)
	for range 16 {
		wg.Go(func() {
			if _, err := s.WriteChunk(context.Background(), bytes.NewReader(data), hash); err != nil {
				errs <- err
			}
		})
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		t.Fatalf("write: %v", err)
	}

	assertCounters(t, s, 1, 0)
	got, err := os.ReadFile(filepath.Join(s.chunkPath, hash[:2], hash))
	if err != nil || !bytes.Equal(got, data) {
		t.Fatalf("chunk content mismatch (err %v)", err)
	}
}

func TestSeedCounters(t *testing.T) {
	root := t.TempDir()
	ctx := context.Background()

	writer, err := New(root, MaxChunkSize)
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	for range 3 {
		data, hash := randomBytes(t, 64<<10)
		if _, err := writer.WriteChunk(ctx, bytes.NewReader(data), hash); err != nil {
			t.Fatalf("write: %v", err)
		}
	}
	// Leftovers of an interrupted upload, plus a file that is not a staging file.
	if err := os.WriteFile(filepath.Join(root, "staging", "interrupted"+tmpSuffix), []byte("x"), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(root, "staging", "notes.txt"), []byte("x"), 0o644); err != nil {
		t.Fatal(err)
	}

	restarted, err := New(root, MaxChunkSize)
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	assertCounters(t, restarted, 0, 0)
	if err := restarted.SeedCounters(ctx); err != nil {
		t.Fatalf("SeedCounters: %v", err)
	}
	assertCounters(t, restarted, 3, 1)
}

func TestCommitChunk(t *testing.T) {
	dir := t.TempDir()
	final := filepath.Join(dir, "final")

	first := filepath.Join(dir, "a.tmp")
	if err := os.WriteFile(first, []byte("original"), 0o644); err != nil {
		t.Fatal(err)
	}
	created, err := commitChunk(first, final)
	if err != nil || !created {
		t.Fatalf("first commit = %v, %v; want created", created, err)
	}

	second := filepath.Join(dir, "b.tmp")
	if err := os.WriteFile(second, []byte("replacement"), 0o644); err != nil {
		t.Fatal(err)
	}
	created, err = commitChunk(second, final)
	if err != nil || created {
		t.Fatalf("second commit = %v, %v; want existing", created, err)
	}
	if got, _ := os.ReadFile(final); string(got) != "original" {
		t.Fatalf("final = %q, want the existing chunk kept", got)
	}
}
