package storage

import (
	"bytes"
	"context"
	"os"
	"path/filepath"
	"testing"
	"time"
)

func TestInventory(t *testing.T) {
	s := newCounterStore(t)
	ctx := context.Background()

	var wantBytes int64
	for _, n := range []int{64 << 10, 128 << 10, 1 << 20} {
		data, hash := randomBytes(t, n)
		if _, err := s.WriteChunk(ctx, bytes.NewReader(data), hash); err != nil {
			t.Fatalf("write: %v", err)
		}
		wantBytes += int64(n)
	}

	staging := filepath.Join(s.rootDir, "staging")
	writeFile := func(name string, size int, age time.Duration) {
		t.Helper()
		p := filepath.Join(staging, name)
		if err := os.WriteFile(p, make([]byte, size), 0o644); err != nil {
			t.Fatal(err)
		}
		mt := time.Now().Add(-age)
		if err := os.Chtimes(p, mt, mt); err != nil {
			t.Fatal(err)
		}
	}
	writeFile("fresh"+tmpSuffix, 100, time.Minute)
	writeFile("stale-1"+tmpSuffix, 200, 2*time.Hour)
	writeFile("stale-2"+tmpSuffix, 300, 3*time.Hour)
	writeFile("README", 999, 5*time.Hour) // not a staging file

	inv, err := s.Inventory(ctx, time.Hour)
	if err != nil {
		t.Fatalf("Inventory: %v", err)
	}
	want := Inventory{
		ChunkCount: 3, ChunkBytes: wantBytes,
		StagingFiles: 3, StagingBytes: 600,
		StaleStagingFiles: 2, StaleStagingBytes: 500,
	}
	if inv != want {
		t.Fatalf("inventory = %+v, want %+v", inv, want)
	}

	// Nothing is cleaned up by the scan.
	if _, err := os.Stat(filepath.Join(staging, "stale-1"+tmpSuffix)); err != nil {
		t.Fatalf("stale file removed: %v", err)
	}
}

func TestInventory_Empty(t *testing.T) {
	inv, err := newCounterStore(t).Inventory(context.Background(), time.Hour)
	if err != nil {
		t.Fatalf("Inventory: %v", err)
	}
	if inv != (Inventory{}) {
		t.Fatalf("inventory = %+v, want zeros", inv)
	}
}

func TestInventory_CanceledContext(t *testing.T) {
	s := newCounterStore(t)
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if _, err := s.Inventory(ctx, time.Hour); err == nil {
		t.Fatal("expected context error")
	}
}

func TestFilesystemStats(t *testing.T) {
	s := newCounterStore(t)

	fs, err := s.FilesystemStats()
	if err != nil {
		t.Fatalf("FilesystemStats: %v", err)
	}
	if fs.Type == "" {
		t.Fatal("empty filesystem type")
	}
	if fs.TotalBytes == 0 || fs.FreeBytes > fs.TotalBytes || fs.UsedBytes > fs.TotalBytes {
		t.Fatalf("bytes total/free/used = %d/%d/%d", fs.TotalBytes, fs.FreeBytes, fs.UsedBytes)
	}
	if fs.InodesTotal > 0 && fs.InodesUsed+fs.InodesFree != fs.InodesTotal {
		t.Fatalf("inodes total/free/used = %d/%d/%d", fs.InodesTotal, fs.InodesFree, fs.InodesUsed)
	}

	disk, err := s.GetDiskStats()
	if err != nil {
		t.Fatalf("GetDiskStats: %v", err)
	}
	if fs.TotalBytes != disk.TotalBytes {
		t.Fatalf("total %d disagrees with GetDiskStats %d", fs.TotalBytes, disk.TotalBytes)
	}
}

func TestFSTypeName(t *testing.T) {
	tests := map[uint32]string{
		0xEF53:     "ext4",
		0x58465342: "xfs",
		0x01021994: "tmpfs",
		0x794C7630: "overlay",
		0x9123683E: "btrfs",
		0x12345678: "0x12345678",
	}
	for magic, want := range tests {
		if got := fsTypeName(magic); got != want {
			t.Errorf("fsTypeName(%#x) = %q, want %q", magic, got, want)
		}
	}
}
