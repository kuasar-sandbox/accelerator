package fs

import (
	"bytes"
	"context"
	"errors"
	"os"
	"path/filepath"
	"syscall"
	"testing"
	"time"

	"github.com/kuasar-sandbox/accelerator/pkg/store"
)

func TestAtomicRename(t *testing.T) {
	root := t.TempDir()
	s, err := New(Config{Root: root, AtomicRename: true})
	check := func(err error) {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
	}
	check(err)
	b := []byte("complete")
	k := contentKey(b)
	const part = store.PartitionChunk
	path := s.objectPath(part, testGeneration, k)
	open := func() store.PutHandle {
		t.Helper()
		h, e := s.OpenPut(testGeneration, part, k, int64Pointer(int64(len(b))))
		check(e)
		_, e = h.Write(b)
		check(e)
		return h
	}
	expect := func(want []byte) {
		t.Helper()
		got, e := os.ReadFile(path)
		check(e)
		if !bytes.Equal(got, want) {
			t.Fatalf("got %q want %q", got, want)
		}
	}
	first := open()
	if _, e := os.Stat(path); !os.IsNotExist(e) {
		t.Fatalf("premature visibility: %v", e)
	}
	check(first.Abort())
	check(os.WriteFile(path, b[:2], 0644))
	a, c, d, f := open(), open(), open(), open()
	expect(b[:2])
	stats, e := s.GenerationStats(context.Background(), testGeneration)
	check(e)
	if stats[part] != 1 {
		t.Fatal(stats)
	}
	for i, h := range []store.PutHandle{a, c} {
		fresh, e := h.Commit(k, k)
		check(e)
		if fresh != (i == 0) {
			t.Fatalf("writer %d: fresh=%v", i, fresh)
		}
		expect(b)
	}
	check(d.Abort())
	if _, e := f.Commit(k, store.ContentKey{}); !errors.Is(e, ErrKeyMismatch) {
		t.Fatal(e)
	}
	expect(b)
	fresh, e := open().Commit(k, k)
	check(e)
	if fresh {
		t.Fatal("expected dedup")
	}
	files, e := os.ReadDir(filepath.Dir(path))
	check(e)
	if len(files) != 1 {
		t.Fatal(files)
	}
}

func TestAtomicConflictUsesWrittenSizeWithoutReadingWinner(t *testing.T) {
	s, err := New(Config{Root: t.TempDir(), AtomicRename: true})
	if err != nil {
		t.Fatal(err)
	}
	b := []byte("correct")
	k := contentKey(b)
	h, err := s.OpenPut(testGeneration, store.PartitionChunk, k, nil)
	if err != nil {
		t.Fatal(err)
	}
	if _, err = h.Write(b); err != nil {
		t.Fatal(err)
	}
	path := s.objectPath(store.PartitionChunk, testGeneration, k)
	if err = os.WriteFile(path, []byte("corrupt"), 0644); err != nil {
		t.Fatal(err)
	}
	if fresh, err := h.Commit(k, k); fresh || err != nil {
		t.Fatalf("fresh=%v err=%v", fresh, err)
	}
	if got, err := os.ReadFile(path); err != nil || string(got) != "corrupt" {
		t.Fatalf("existing file changed: %q err=%v", got, err)
	}
	files, err := os.ReadDir(filepath.Dir(path))
	if err != nil || len(files) != 1 || files[0].Name() != filepath.Base(path) {
		t.Fatalf("files=%v err=%v", files, err)
	}
}

func stagedObject(t *testing.T, s *Store) *PutHandle {
	t.Helper()
	b := []byte("complete")
	h, err := s.OpenPut(testGeneration, store.PartitionChunk, contentKey(b), nil)
	if err != nil {
		t.Fatal(err)
	}
	if _, err = h.Write(b); err != nil {
		t.Fatal(err)
	}
	return h.(*PutHandle)
}

func atomicStore(t *testing.T) *Store {
	t.Helper()
	s, err := New(Config{Root: t.TempDir(), AtomicRename: true})
	if err != nil {
		t.Fatal(err)
	}
	return s
}

func checkPublished(t *testing.T, h *PutHandle) {
	t.Helper()
	got, err := os.ReadFile(h.finalPath)
	if err != nil || contentKey(got) != h.key {
		t.Fatalf("published content %q: %v", got, err)
	}
	files, err := os.ReadDir(filepath.Dir(h.finalPath))
	if err != nil || len(files) != 1 {
		t.Fatalf("files=%v err=%v", files, err)
	}
}

func TestAtomicRenameConcurrentCommit(t *testing.T) {
	s := atomicStore(t)
	handles := []*PutHandle{stagedObject(t, s), stagedObject(t, s)}
	ready := make(chan struct{}, 2)
	release := make(chan struct{})
	s.ops.rename = func(from, to string) error {
		ready <- struct{}{}
		<-release
		return os.Rename(from, to)
	}
	type result struct {
		fresh bool
		err   error
	}
	results := make(chan result, 2)
	for _, h := range handles {
		go func() { fresh, err := h.Commit(h.key, h.key); results <- result{fresh, err} }()
	}
	// Both writers must pass the destination and identity checks before either rename.
	timeout := time.After(5 * time.Second)
	for range handles {
		select {
		case <-ready:
		case <-timeout:
			close(release)
			t.Fatal("writers did not reach rename")
		}
	}
	close(release)
	for range handles {
		if r := <-results; !r.fresh || r.err != nil {
			t.Fatalf("commit: %+v", r)
		}
	}
	checkPublished(t, handles[0])
}

func TestAtomicRenameReplacedStage(t *testing.T) {
	s := atomicStore(t)
	h := stagedObject(t, s)
	if err := os.Remove(h.uploadPath); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(h.uploadPath, []byte("replaced"), 0644); err != nil {
		t.Fatal(err)
	}
	if fresh, err := h.Commit(h.key, h.key); fresh || err == nil {
		t.Fatalf("fresh=%v err=%v", fresh, err)
	}
	if _, err := os.Stat(h.finalPath); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("unexpected final path: %v", err)
	}
	if b, err := os.ReadFile(h.uploadPath); err != nil || string(b) != "replaced" {
		t.Fatalf("replacement %q: %v", b, err)
	}
}

func TestAtomicRenameAmbiguousResult(t *testing.T) {
	for _, tc := range []struct {
		name      string
		renameErr error
		winner    string
		syncErr   error
		wantErr   error
	}{
		{"success", nil, "complete", nil, nil},
		{"lost-reply", syscall.ENOENT, "complete", nil, nil},
		{"stale", syscall.ESTALE, "complete", nil, nil},
		{"exists", syscall.EEXIST, "complete", nil, nil},
		{"missing", syscall.ENOENT, "", nil, syscall.ENOENT},
		{"short", syscall.ESTALE, "short", nil, syscall.ESTALE},
		{"io-error", syscall.EIO, "complete", nil, syscall.EIO},
		{"sync-failure", nil, "complete", syscall.EIO, syscall.EIO},
		{"recovered-sync-failure", syscall.ENOENT, "complete", syscall.EIO, syscall.EIO},
	} {
		t.Run(tc.name, func(t *testing.T) {
			s := atomicStore(t)
			h := stagedObject(t, s)
			s.ops.rename = func(from, to string) error {
				if tc.renameErr == nil || tc.renameErr == syscall.ENOENT && tc.winner != "" {
					if err := os.Rename(from, to); err != nil {
						t.Fatal(err)
					}
				} else if tc.winner != "" {
					if err := os.WriteFile(to, []byte(tc.winner), 0644); err != nil {
						t.Fatal(err)
					}
				}
				return tc.renameErr
			}
			syncs := 0
			s.ops.syncDir = func(dir string) error {
				syncs++
				if dir != filepath.Dir(h.finalPath) {
					t.Fatalf("sync wrong directory %s", dir)
				}
				if tc.syncErr != nil {
					return tc.syncErr
				}
				return syncDirectory(dir)
			}
			fresh, err := h.Commit(h.key, h.key)
			if fresh != (tc.renameErr == nil && tc.syncErr == nil) || !errors.Is(err, tc.wantErr) {
				t.Fatalf("fresh=%v err=%v", fresh, err)
			}
			wantSyncs := 0
			if tc.winner == "complete" && tc.renameErr != syscall.EIO {
				wantSyncs = 1
			}
			if syncs != wantSyncs {
				t.Fatalf("syncs=%d want %d", syncs, wantSyncs)
			}
			if tc.winner == "complete" {
				checkPublished(t, h)
			}
		})
	}
}
