package storage

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"log/slog"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"time"

	"github.com/google/uuid"
	"github.com/tharunn0/castor/internal/data/telemetry"
)

const (
	tmpSuffix = ".tmp"
)

type Storage struct {
	rootDir string

	chunkPath   string
	stagingPath string

	MaxChunkSize int

	logger  *slog.Logger
	metrics *telemetry.DataMetrics

	chunkCount   atomic.Int64
	stagingFiles atomic.Int32
}

type Option func(*Storage)

func WithLogger(logger *slog.Logger) Option {
	return func(s *Storage) {
		s.logger = logger
	}
}

func WithMetrics(metrics *telemetry.DataMetrics) Option {
	return func(s *Storage) {
		s.metrics = metrics
	}
}

func New(rootDir string, size int, opts ...Option) (*Storage, error) {
	stagingDir := filepath.Join(rootDir, "staging")
	chunkDir := filepath.Join(rootDir, "chunk")

	if err := os.MkdirAll(stagingDir, 0755); err != nil {
		return nil, fmt.Errorf("create staging directory: %w", err)
	}

	if err := os.MkdirAll(chunkDir, 0755); err != nil {
		return nil, fmt.Errorf("create chunks directory: %w", err)
	}

	s := &Storage{
		rootDir:      rootDir,
		chunkPath:    chunkDir,
		stagingPath:  stagingDir,
		MaxChunkSize: size,
		logger:       slog.Default(),
	}

	for _, opt := range opts {
		opt(s)
	}
	if s.logger == nil {
		s.logger = slog.Default()
	}

	return s, nil
}

type WriteResult struct {
	Hash string
	Path string
	Size int
}

type ReadResult struct {
	io.Reader
	io.Closer
	Hash string
	Path string
	Data []byte
	Size int
}

func (s *Storage) WriteChunk(ctx context.Context, r io.Reader, hashHex string) (*WriteResult, error) {
	start := time.Now()

	stagingPath := filepath.Join(s.stagingPath, uuid.New().String()+tmpSuffix)

	f, err := os.Create(stagingPath)
	if err != nil {
		if s.metrics != nil && s.metrics.ChunkWritesTotal != nil {
			s.metrics.ChunkWritesTotal.WithLabelValues("error").Inc()
		}
		s.logger.Error("staging file create/write error", "error", err)
		return nil, err
	}
	s.stagingFiles.Add(1)
	defer func() {
		if err := f.Close(); err != nil {
			s.logger.Error("staging file close error", "error", err)
		}
		_ = os.Remove(stagingPath)
		s.stagingFiles.Add(-1)
	}()

	lReader := io.LimitReader(r, int64(s.MaxChunkSize)+1)

	hasher := sha256.New()
	mw := io.MultiWriter(f, hasher)

	n, err := io.Copy(mw, lReader)
	if err != nil {
		if s.metrics != nil && s.metrics.ChunkWritesTotal != nil {
			s.metrics.ChunkWritesTotal.WithLabelValues("error").Inc()
		}
		s.logger.Error("staging file create/write error", "error", err)
		return nil, fmt.Errorf("failed to read chunk body : %v", err)
	}

	if n > int64(s.MaxChunkSize) {
		if s.metrics != nil && s.metrics.ChunkWritesTotal != nil {
			s.metrics.ChunkWritesTotal.WithLabelValues("error").Inc()
		}
		return nil, ErrChunkSizeTooLarge
	}

	hashb := hasher.Sum(nil)
	computedHash := hex.EncodeToString(hashb[:])

	if computedHash != hashHex {
		if s.metrics != nil {
			if s.metrics.ChecksumMismatchesTotal != nil {
				s.metrics.ChecksumMismatchesTotal.Inc()
			}
			if s.metrics.ChunkWritesTotal != nil {
				s.metrics.ChunkWritesTotal.WithLabelValues("error").Inc()
			}
		}
		s.logger.Error("chunk checksum mismatch", "expected", hashHex, "computed", computedHash, "size", n)
		return nil, ErrHashMismatch
	}

	if err := f.Sync(); err != nil {
		if s.metrics != nil && s.metrics.ChunkWritesTotal != nil {
			s.metrics.ChunkWritesTotal.WithLabelValues("error").Inc()
		}
		s.logger.Error("staging file sync error", "error", err)
		return nil, err
	}

	finalPath := chunkPath(s.chunkPath, computedHash)

	created, err := commitChunk(stagingPath, finalPath)
	if err != nil {
		if s.metrics != nil && s.metrics.ChunkWritesTotal != nil {
			s.metrics.ChunkWritesTotal.WithLabelValues("error").Inc()
		}
		s.logger.Error("staging file create/write error", "error", err)
		return nil, err
	}
	if created {
		s.chunkCount.Add(1)
	}

	if dir, err := os.Open(filepath.Dir(finalPath)); err == nil {
		if err := dir.Sync(); err != nil {
			s.logger.Error("dir sync error", "error", err)
		}
		if err := dir.Close(); err != nil {
			s.logger.Error("dir close error", "error", err)
		}
	}

	if s.metrics != nil {
		if s.metrics.ChunkWriteDuration != nil {
			s.metrics.ChunkWriteDuration.Observe(time.Since(start).Seconds())
		}
		if s.metrics.ChunkWritesTotal != nil {
			s.metrics.ChunkWritesTotal.WithLabelValues("success").Inc()
		}
	}

	return &WriteResult{
		Hash: computedHash,
		Path: finalPath,
		Size: int(n),
	}, nil
}

func (s *Storage) ReadChunk(hash string) (io.ReadCloser, error) {
	chunkPath := filepath.Join(s.chunkPath, string(hash[:2]), hash)

	if _, err := os.Stat(chunkPath); err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return nil, ErrChunkNotExist
		}
		return nil, err
	}

	f, err := os.Open(chunkPath)
	if err != nil {
		return nil, err
	}

	return &ReadResult{
		Reader: f,
		Closer: f,
	}, nil
}

func (s *Storage) ChunkExists(hash string) bool {
	if len(hash) != 64 {
		return false
	}
	if _, err := hex.DecodeString(hash); err != nil {
		return false
	}

	targetPath := filepath.Join(s.chunkPath, hash[:2], hash)
	info, err := os.Stat(targetPath)
	return err == nil && !info.IsDir()
}

func (s *Storage) DeleteChunk(hash string) (bool, error) {
	if len(hash) != 64 {
		return false, ErrInvalidHash
	}
	if _, err := hex.DecodeString(hash); err != nil {
		return false, ErrInvalidHash
	}

	targetPath := filepath.Join(s.chunkPath, hash[:2], hash)

	if err := os.Remove(targetPath); err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return false, nil
		}
		return false, fmt.Errorf("remove chunk: %w", err)
	}
	s.chunkCount.Add(-1)

	if dir, err := os.Open(filepath.Dir(targetPath)); err == nil {
		_ = dir.Sync()
		_ = dir.Close()
	}

	return true, nil
}

type ChunkWalkFunc func(hash string, path string) error

func (s *Storage) ScanChunks(ctx context.Context, fn ChunkWalkFunc) error {
	if ctx != nil && ctx.Err() != nil {
		return ctx.Err()
	}

	entries, err := os.ReadDir(s.chunkPath)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return nil
		}
		return fmt.Errorf("read chunk directory: %w", err)
	}

	for _, shard := range entries {
		if ctx != nil && ctx.Err() != nil {
			return ctx.Err()
		}
		if !shard.IsDir() {
			continue
		}
		shardName := shard.Name()
		if len(shardName) != 2 {
			continue
		}
		if _, err := hex.DecodeString(shardName); err != nil {
			continue
		}

		shardDir := filepath.Join(s.chunkPath, shardName)
		chunkEntries, err := os.ReadDir(shardDir)
		if err != nil {
			if errors.Is(err, os.ErrNotExist) {
				continue
			}
			return fmt.Errorf("read shard directory %s: %w", shardName, err)
		}

		for _, chunkEntry := range chunkEntries {
			if ctx != nil && ctx.Err() != nil {
				return ctx.Err()
			}
			if chunkEntry.IsDir() {
				continue
			}

			chunkName := chunkEntry.Name()
			if len(chunkName) != 64 {
				continue
			}
			if _, err := hex.DecodeString(chunkName); err != nil {
				continue
			}
			if chunkName[:2] != shardName {
				continue
			}

			chunkFilePath := filepath.Join(shardDir, chunkName)
			if err := fn(chunkName, chunkFilePath); err != nil {
				return err
			}
		}
	}

	return nil
}

// commitChunk publishes a verified staging file at finalPath and reports
// whether it created a new chunk. os.Link fails atomically when the chunk
// already exists, so concurrent writes of the same chunk count it once; the
// existing file is kept because its content is identical by hash.
func commitChunk(stagingPath, finalPath string) (bool, error) {
	err := os.Link(stagingPath, finalPath)
	if err == nil {
		return true, nil
	}
	if errors.Is(err, fs.ErrExist) {
		return false, nil
	}

	// Filesystems without hard links: rename, and count by a prior stat.
	_, statErr := os.Stat(finalPath)
	if err := os.Rename(stagingPath, finalPath); err != nil {
		return false, err
	}
	return errors.Is(statErr, fs.ErrNotExist), nil
}

// SeedCounters sets the in-memory inventory from disk. Call it once at
// startup before serving writes; concurrent writes would be overwritten.
func (s *Storage) SeedCounters(ctx context.Context) error {
	var chunks int64
	if err := s.ScanChunks(ctx, func(string, string) error {
		chunks++
		return nil
	}); err != nil {
		return err
	}

	entries, err := os.ReadDir(s.stagingPath)
	if err != nil && !errors.Is(err, fs.ErrNotExist) {
		return fmt.Errorf("read staging directory: %w", err)
	}
	var staging int32
	for _, e := range entries {
		if !e.IsDir() && strings.HasSuffix(e.Name(), tmpSuffix) {
			staging++
		}
	}

	s.chunkCount.Store(chunks)
	s.stagingFiles.Store(staging)
	return nil
}

func (s *Storage) ChunkCount() int64 { return s.chunkCount.Load() }

func (s *Storage) StagingFiles() int32 { return s.stagingFiles.Load() }

func chunkPath(path, hashHex string) string {
	if len(hashHex) < 2 {
		return ""
	}

	shard := string(hashHex[:2])
	_ = os.MkdirAll(filepath.Join(path, shard), 0755)

	return filepath.Join(path, shard, hashHex)
}

func hashGen(data []byte) string {
	b := sha256.Sum256(data)
	return hex.EncodeToString(b[:])
}

var (
	ErrChunkNotExist = errors.New("chunk does not exist")

	ErrChunkSizeTooLarge = errors.New("chunk size is too large")

	ErrHashMismatch = errors.New("expected and computed hash do not match")

	ErrInvalidHash = errors.New("invalid chunk hash")
)
