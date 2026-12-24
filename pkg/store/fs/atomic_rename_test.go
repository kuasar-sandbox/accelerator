package fs

import (
	"bytes"
	"context"
	"errors"
	"os"
	"path/filepath"
	"sync"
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
	s.ops.link = func(from, to string) error {
		ready <- struct{}{}
		<-release
		return os.Link(from, to)
	}
	type result struct {
		fresh bool
		err   error
	}
	results := make(chan result, 2)
	for _, h := range handles {
		go func() { fresh, err := h.Commit(h.key, h.key); results <- result{fresh, err} }()
	}
	// Both writers must reach the link operation.
	timeout := time.After(5 * time.Second)
	for range handles {
		select {
		case <-ready:
		case <-timeout:
			close(release)
			t.Fatal("writers did not reach link")
		}
	}
	close(release)
	count := 0
	for range handles {
		r := <-results
		if r.err != nil {
			t.Fatal(r.err)
		}
		if r.fresh {
			count++
		}
	}
	if count != 1 {
		t.Fatalf("expected a single winner, got %d", count)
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
			if err := os.WriteFile(h.finalPath, []byte("bad"), 0644); err != nil {
				t.Fatal(err)
			}
			s.ops.rename = func(from, to string) error {
				if tc.winner == "" {
					if err := os.Remove(to); err != nil {
						t.Fatal(err)
					}
				}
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

func TestLinkReplay(t *testing.T) {
	s := atomicStore(t)
	h := stagedObject(t, s)
	s.ops.link = func(from, to string) error {
		if err := os.Link(from, to); err != nil {
			t.Fatal(err)
		}
		return syscall.EEXIST
	}
	synced := false
	s.ops.syncDir = func(string) error { synced = true; return nil }
	if fresh, err := h.Commit(h.key, h.key); fresh || err != nil || !synced {
		t.Fatalf("fresh=%v err=%v synced=%v", fresh, err, synced)
	}
	checkPublished(t, h)
}

func TestLinkPublicationFailures(t *testing.T) {
	for _, tc := range []struct {
		name             string
		linkErr, syncErr error
	}{
		{"unsupported", syscall.EOPNOTSUPP, nil},
		{"unconfirmed", syscall.EEXIST, nil},
		{"directory-sync", nil, syscall.EIO},
	} {
		t.Run(tc.name, func(t *testing.T) {
			s := atomicStore(t)
			h := stagedObject(t, s)
			s.ops.rename = func(string, string) error { t.Fatal("unexpected repair"); return nil }
			if tc.linkErr != nil {
				s.ops.link = func(string, string) error { return tc.linkErr }
			}
			s.ops.syncDir = func(string) error { return tc.syncErr }
			want := tc.linkErr
			if want == nil {
				want = tc.syncErr
			}
			if fresh, err := h.Commit(h.key, h.key); fresh || !errors.Is(err, want) {
				t.Fatalf("fresh=%v err=%v", fresh, err)
			}
			if tc.linkErr == nil {
				checkPublished(t, h)
				return
			}
			entries, err := os.ReadDir(filepath.Dir(h.finalPath))
			if err != nil || len(entries) != 0 {
				t.Fatalf("entries=%v err=%v", entries, err)
			}
		})
	}
}

// Repairs use rename, so simultaneous repairs can both be new writes.
// Force both through the last check before allowing either to publish.
func TestAtomicRenameConcurrentRepair(t *testing.T) {
	s := atomicStore(t)
	a, b := stagedObject(t, s), stagedObject(t, s)
	if err := os.WriteFile(a.finalPath, []byte("x"), 0644); err != nil {
		t.Fatal(err)
	}
	ready := make(chan struct{}, 2)
	release := make(chan struct{})
	s.ops.rename = func(from, to string) error {
		ready <- struct{}{}
		<-release
		return os.Rename(from, to)
	}
	var wg sync.WaitGroup
	for _, h := range []*PutHandle{a, b} {
		wg.Add(1)
		go func() {
			defer wg.Done()
			if fresh, err := h.Commit(h.key, h.key); !fresh || err != nil {
				t.Errorf("repair fresh=%v err=%v", fresh, err)
			}
		}()
	}
	timeout := time.After(5 * time.Second)
	for range 2 {
		select {
		case <-ready:
		case <-timeout:
			close(release)
			wg.Wait()
			t.Fatal("repairs did not reach rename")
		}
	}
	close(release)
	wg.Wait()
	checkPublished(t, a)
}

func TestAtomicRenameRepairRecheck(t *testing.T) {
	s := atomicStore(t)
	a, b := stagedObject(t, s), stagedObject(t, s)
	if err := os.WriteFile(a.finalPath, []byte("x"), 0644); err != nil {
		t.Fatal(err)
	}
	s.ops.lstat = func(path string) (os.FileInfo, error) {
		info, err := os.Lstat(path)
		if path == a.finalPath {
			s.ops.lstat = os.Lstat
			if fresh, e := b.Commit(b.key, b.key); !fresh || e != nil {
				t.Fatalf("first repair fresh=%v err=%v", fresh, e)
			}
		}
		return info, err
	}
	if fresh, err := a.Commit(a.key, a.key); fresh || err != nil {
		t.Fatalf("late repair fresh=%v err=%v", fresh, err)
	}
	checkPublished(t, a)
	st, err := os.Stat(a.finalPath)
	if err != nil || !os.SameFile(st, b.identity) {
		t.Fatalf("winner replaced: %v", err)
	}
}

func TestLinkCleanupFailure(t *testing.T) {
	for _, failSync := range []bool{false, true} {
		s := atomicStore(t)
		h := stagedObject(t, s)
		s.ops.remove = func(string) error { return syscall.EACCES }
		synced := false
		s.ops.syncDir = func(dir string) error {
			synced = true
			if failSync {
				return syscall.EIO
			}
			return syncDirectory(dir)
		}
		fresh, err := h.Commit(h.key, h.key)
		if !synced || fresh == failSync || (failSync && !errors.Is(err, syscall.EIO)) || (!failSync && err != nil) {
			t.Fatalf("failSync=%v fresh=%v synced=%v err=%v", failSync, fresh, synced, err)
		}
		if err := os.Remove(h.uploadPath); err != nil {
			t.Fatal(err)
		}
		checkPublished(t, h)
	}
}
