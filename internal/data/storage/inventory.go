package storage

import (
	"context"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"strings"
	"syscall"
	"time"
)

// Inventory is an on-disk census of this node's chunks and staging files.
type Inventory struct {
	ChunkCount        int64
	ChunkBytes        int64
	StagingFiles      int64
	StagingBytes      int64
	StaleStagingFiles int64
	StaleStagingBytes int64
}

// Inventory walks the chunk tree and lists staging. Staging files older than
// staleAfter are reported as stale (likely interrupted uploads); nothing is
// deleted.
func (s *Storage) Inventory(ctx context.Context, staleAfter time.Duration) (Inventory, error) {
	var inv Inventory
	err := s.ScanChunks(ctx, func(_ string, path string) error {
		info, err := os.Stat(path)
		if err != nil {
			// Deleted by GC between listing and stat.
			if errors.Is(err, fs.ErrNotExist) {
				return nil
			}
			return err
		}
		inv.ChunkCount++
		inv.ChunkBytes += info.Size()
		return nil
	})
	if err != nil {
		return Inventory{}, err
	}

	entries, err := os.ReadDir(s.stagingPath)
	if err != nil && !errors.Is(err, fs.ErrNotExist) {
		return Inventory{}, fmt.Errorf("read staging directory: %w", err)
	}
	cutoff := time.Now().Add(-staleAfter)
	for _, e := range entries {
		if e.IsDir() || !strings.HasSuffix(e.Name(), tmpSuffix) {
			continue
		}
		info, err := e.Info()
		if err != nil {
			// The write finished (or failed) and removed it meanwhile.
			if errors.Is(err, fs.ErrNotExist) {
				continue
			}
			return Inventory{}, err
		}
		inv.StagingFiles++
		inv.StagingBytes += info.Size()
		if info.ModTime().Before(cutoff) {
			inv.StaleStagingFiles++
			inv.StaleStagingBytes += info.Size()
		}
	}
	return inv, nil
}

// FSStats describes the filesystem holding the data directory.
type FSStats struct {
	Type        string
	TotalBytes  uint64
	FreeBytes   uint64
	UsedBytes   uint64
	InodesTotal uint64
	InodesFree  uint64
	InodesUsed  uint64
}

func (s *Storage) FilesystemStats() (FSStats, error) {
	var st syscall.Statfs_t
	if err := syscall.Statfs(s.rootDir, &st); err != nil {
		return FSStats{}, err
	}
	bsize := uint64(st.Bsize)
	// Free matches GetDiskStats (blocks available to unprivileged users), so
	// this view agrees with heartbeats and placement.
	return FSStats{
		Type:        fsTypeName(uint32(st.Type)),
		TotalBytes:  st.Blocks * bsize,
		FreeBytes:   st.Bavail * bsize,
		UsedBytes:   (st.Blocks - st.Bfree) * bsize,
		InodesTotal: st.Files,
		InodesFree:  st.Ffree,
		InodesUsed:  st.Files - st.Ffree,
	}, nil
}

// ChunkRoot is the directory chunks are stored under.
func (s *Storage) ChunkRoot() string { return s.chunkPath }

// Filesystem magic numbers from statfs(2).
var fsMagic = map[uint32]string{
	0xEF53:     "ext4", // shared by ext2/3/4
	0x58465342: "xfs",
	0x01021994: "tmpfs",
	0x794C7630: "overlay",
	0x9123683E: "btrfs",
	0x2FC12FC1: "zfs",
	0x6969:     "nfs",
}

func fsTypeName(magic uint32) string {
	if name, ok := fsMagic[magic]; ok {
		return name
	}
	return fmt.Sprintf("0x%x", magic)
}
