package server

import (
	"errors"
	"path/filepath"
	"testing"
	"time"

	"github.com/auzzybuilds/pocketkv/internal/store"
)

func TestRecordedBackgroundFsyncErrorFailsNextCommand(t *testing.T) {
	srv, err := New(Options{
		DataDir:     t.TempDir(),
		AppendOnly:  true,
		AppendFsync: "everysec",
	})
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	defer func() { _ = srv.Close() }()

	srv.aof.mu.Lock()
	srv.aof.lastErr = errors.New("simulated background fsync failure")
	srv.aof.mu.Unlock()

	// A read must fail stop too, not only a later mutation.
	reply, _ := srv.execute([]string{"GET", "anything"})
	expectError(t, reply, "MISCONF")
	if srv.fatalError() == nil {
		t.Fatal("fatal error was not recorded after background fsync failure")
	}
	next, _ := srv.execute([]string{"PING"})
	expectError(t, next, "MISCONF")
}

func TestSnapshotLoadCountsOnlyLiveEntries(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, snapshotFilename)
	now := time.Now().UnixMilli()
	if err := writeSnapshot(path, []store.Entry{
		{Key: "live", Value: []byte("1")},
		{Key: "expired", Value: []byte("2"), ExpiresAt: now - 1000},
	}); err != nil {
		t.Fatalf("writeSnapshot: %v", err)
	}
	target := store.New()
	loaded, err := loadSnapshot(path, target)
	if err != nil {
		t.Fatalf("loadSnapshot: %v", err)
	}
	if loaded != 1 || target.DBSize() != 1 {
		t.Fatalf("loaded = %d, DBSize = %d, want 1 and 1", loaded, target.DBSize())
	}
}
