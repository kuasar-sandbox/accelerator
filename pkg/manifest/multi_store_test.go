package manifest

import (
	"bytes"
	"context"
	"crypto/sha256"
	"errors"
	"net"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/kuasar-sandbox/accelerator/pkg/store"
	client "github.com/kuasar-sandbox/accelerator/pkg/store/client"
	storefs "github.com/kuasar-sandbox/accelerator/pkg/store/fs"
	"github.com/kuasar-sandbox/accelerator/pkg/store/pb"
	server "github.com/kuasar-sandbox/accelerator/pkg/store/server"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

func testStoreEndpoint(t *testing.T, gen store.Generation, options ...grpc.ServerOption) string {
	t.Helper()
	backend, err := storefs.New(storefs.Config{Root: t.TempDir()})
	if err != nil {
		t.Fatal(err)
	}
	storeServer, err := server.New(server.Options{Backend: backend, VerifyKey: true, Generations: func() []store.Generation { return []store.Generation{gen} }})
	if err != nil {
		t.Fatal(err)
	}
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	srv := grpc.NewServer(options...)
	pb.RegisterStoreServer(srv, storeServer)
	go func() { _ = srv.Serve(l) }()
	t.Cleanup(srv.Stop)
	return l.Addr().String()
}

func TestMultiStoreSelection(t *testing.T) {
	cfg, err := ParseConfig([]byte("store: {endpoint: original, targets: {a: /a.sock, b: /b.sock, alias: 'unix:///a.sock'}}"))
	if err != nil {
		t.Fatal(err)
	}
	if got, err := cfg.Store.ResolveStores(" b, a ", ""); err != nil || !slices.Equal(got, []string{"b", "a"}) || cfg.Store.Endpoint != "original" {
		t.Fatal(got, err)
	}
	for _, selection := range []string{"", "a,", "b,,a", "a,a", "a,alias", "x", "/a.sock"} {
		if _, err := cfg.Store.ResolveStores(selection, WriteAny); err == nil {
			t.Errorf("accepted %q", selection)
		}
	}
	if _, err := cfg.Store.ResolveStores("a", "quorum"); err == nil {
		t.Fatal("unknown write policy")
	}
	cfg.Store.Targets = map[string]string{"a": testStoreEndpoint(t, "G1"), "b": testStoreEndpoint(t, "G2")}
	if w, e := cfg.NewMultiStoreWriter(t.Context(), "a,b", WriteAny, nil); e == nil {
		w.Close()
		t.Fatal("incompatible generation")
	}
}

type barrierStream struct {
	grpc.ServerStream
	wait func(context.Context) error
}

func (s *barrierStream) RecvMsg(m any) error {
	if err := s.ServerStream.RecvMsg(m); err != nil {
		return err
	}
	if frame, ok := m.(*pb.PutRequest); ok && len(frame.GetData()) > 0 {
		return s.wait(s.Context())
	}
	return nil
}

// A sequential implementation times out on its first data frame.
func TestMultiStoreConcurrentAndDedup(t *testing.T) {
	var arrivals atomic.Int32
	ready := make(chan struct{})
	endpoint := func() string {
		var first atomic.Bool
		return testStoreEndpoint(t, "G1", grpc.StreamInterceptor(func(srv any, stream grpc.ServerStream, _ *grpc.StreamServerInfo, handler grpc.StreamHandler) error {
			return handler(srv, &barrierStream{stream, func(ctx context.Context) error {
				if first.CompareAndSwap(false, true) && arrivals.Add(1) == 2 {
					close(ready)
				}
				select {
				case <-ready:
					return nil
				case <-ctx.Done():
					return ctx.Err()
				}
			}})
		}))
	}
	cfg := Config{Store: StoreConfig{Pool: 2, Timeout: "5s", Targets: map[string]string{"a": endpoint(), "b": endpoint()}}}
	ctx := t.Context()
	w, err := cfg.NewMultiStoreWriter(ctx, "a,b", WriteAll, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer w.Close()
	ad, err := w.AdmitWrite(ctx)
	if err != nil {
		t.Fatal(err)
	}
	data := bytes.Repeat([]byte{91}, 1<<20)
	key := store.ContentKey(sha256.Sum256(data))
	for _, want := range []bool{true, false} {
		if fresh, e := w.Put(ctx, ad, store.PartitionChunk, key, data); fresh != want || e != nil {
			t.Fatal(fresh, e)
		}
	}
	if arrivals.Load() != 2 || !slices.Equal(w.ActiveStores(), []string{"a", "b"}) {
		t.Fatal("missing store")
	}
	for _, ep := range cfg.Store.Targets {
		c, err := client.New(ep, 1, 3*time.Second)
		if err != nil {
			t.Fatal(err)
		}
		ok, b, e := c.Get(ctx, store.PartitionChunk, key)
		c.Close()
		if e != nil || !ok || !bytes.Equal(data, b) {
			t.Fatalf("readback: %v", e)
		}
	}
}

func TestMultiStoreNoSplitSuccess(t *testing.T) {
	ctx := t.Context()
	failures := func(fail *atomic.Bool) grpc.ServerOption {
		return grpc.StreamInterceptor(func(srv any, stream grpc.ServerStream, info *grpc.StreamServerInfo, next grpc.StreamHandler) error {
			if fail.Load() && strings.HasSuffix(info.FullMethod, "/Put") {
				return status.Error(codes.Unavailable, "write failed")
			}
			return next(srv, stream)
		})
	}
	var a, b atomic.Bool
	cfg := Config{Store: StoreConfig{Pool: 1, Timeout: "3s", Targets: map[string]string{"a": testStoreEndpoint(t, "G", failures(&a)), "b": testStoreEndpoint(t, "G", failures(&b))}}}
	a.Store(true)
	var warnings atomic.Int32
	for _, policy := range []string{"", WriteAll, WriteAny} {
		w, e := cfg.NewMultiStoreWriter(ctx, "a,b", policy, func(string, error) { warnings.Add(1) })
		if e != nil {
			t.Fatal(e)
		}
		defer w.Close()
		ad, e := w.AdmitWrite(ctx)
		if e != nil {
			t.Fatal(e)
		}
		data := []byte("chunk")
		k := store.ContentKey(sha256.Sum256(data))
		_, e = w.Put(ctx, ad, store.PartitionChunk, k, data)
		if policy != WriteAny {
			if e == nil {
				t.Fatal("all succeeded")
			}
			continue
		}
		if e != nil || !slices.Equal(w.ActiveStores(), []string{"b"}) {
			t.Fatal(e, w.ActiveStores())
		}
		a.Store(false)
		b.Store(true)
		if _, e = w.Put(ctx, ad, store.PartitionManifest, k, data); e == nil || len(w.ActiveStores()) != 0 {
			t.Fatal("split success")
		}
	}
	if warnings.Load() != 4 {
		t.Fatal(warnings.Load())
	}
}

func TestMultiStoreAdmissionAndCancellation(t *testing.T) {
	offline := testStoreEndpoint(t, "G", grpc.UnaryInterceptor(func(context.Context, any, *grpc.UnaryServerInfo, grpc.UnaryHandler) (any, error) {
		return nil, status.Error(codes.Unavailable, "offline")
	}))
	cfg := Config{Store: StoreConfig{Pool: 1, Timeout: "2s", Targets: map[string]string{"a": offline, "b": testStoreEndpoint(t, "G")}}}
	if w, e := cfg.NewMultiStoreWriter(t.Context(), "a,b", "", nil); e == nil {
		w.Close()
		t.Fatal("default must require both stores")
	}
	w, err := cfg.NewMultiStoreWriter(t.Context(), "a,b", WriteAny, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer w.Close()
	if !slices.Equal(w.ActiveStores(), []string{"b"}) {
		t.Fatal(w.ActiveStores())
	}
	ctx, cancel := context.WithCancel(t.Context())
	if err := w.RunOnStores(ctx, func(string) error { cancel(); return nil }); !errors.Is(err, context.Canceled) {
		t.Fatal(err)
	}
}

func TestMultiStoreReadFallback(t *testing.T) {
	a, b := testStoreEndpoint(t, "G"), testStoreEndpoint(t, "G")
	cfg := Config{Store: StoreConfig{Targets: map[string]string{"a": a, "b": b}}}
	w, e := cfg.NewMultiStoreWriter(t.Context(), "b", WriteAny, nil)
	if e != nil {
		t.Fatal(e)
	}
	defer w.Close()
	ad, e := w.AdmitWrite(t.Context())
	if e != nil {
		t.Fatal(e)
	}
	data := []byte("B only")
	key := store.ContentKey(sha256.Sum256(data))
	if _, e = w.Put(t.Context(), ad, store.PartitionChunk, key, data); e != nil {
		t.Fatal(e)
	}
	for _, ep := range []string{a, "127.0.0.1:0"} {
		c, e := client.New("read-fallback:"+ep+","+b, 1, 2*time.Second)
		if e != nil {
			t.Fatal(e)
		}
		defer c.Close()
		if ok, got, err := c.Get(t.Context(), store.PartitionChunk, key); !ok || err != nil || !bytes.Equal(data, got) {
			t.Fatal(ok, err)
		}
		if ok, _, err := c.Get(t.Context(), store.PartitionManifest, key); ok || (err != nil) != (ep != a) {
			t.Fatal(ok, err)
		}
	}
}

func TestMultiStoreFallbackKeepsWritesOnFirstEndpoint(t *testing.T) {
	ctx := t.Context()
	a, b := testStoreEndpoint(t, "G"), testStoreEndpoint(t, "G")
	c, err := client.New("read-fallback:"+a+","+b, 1, time.Second)
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	ad, err := c.AdmitWrite(ctx)
	if err != nil {
		t.Fatal(err)
	}
	data := []byte("legacy publication")
	key := store.ContentKey(sha256.Sum256(data))
	if _, err = c.Put(ctx, ad, store.PartitionChunk, key, data); err != nil {
		t.Fatal(err)
	}
	for _, ep := range []string{a, b} {
		direct, err := client.New(ep, 1, time.Second)
		if err != nil {
			t.Fatal(err)
		}
		ok, _, e := direct.Get(ctx, store.PartitionChunk, key)
		direct.Close()
		if e != nil || ok != (ep == a) {
			t.Fatalf("endpoint %q found=%v: %v", ep, ok, e)
		}
	}
	// Do not hide a terminal read error behind a successful second origin.
	bad := testStoreEndpoint(t, "G", grpc.StreamInterceptor(func(any, grpc.ServerStream, *grpc.StreamServerInfo, grpc.StreamHandler) error {
		return status.Error(codes.InvalidArgument, "bad request")
	}))
	reader, err := client.New("read-fallback:"+bad+","+a, 1, time.Second)
	if err != nil {
		t.Fatal(err)
	}
	defer reader.Close()
	if ok, _, e := reader.Get(ctx, store.PartitionChunk, key); ok || status.Code(e) != codes.InvalidArgument {
		t.Fatalf("permanent error hidden: %v", e)
	}
}

func TestMultiStoreCancelWaitingPut(t *testing.T) {
	entered, release := make(chan struct{}), make(chan struct{})
	ep := testStoreEndpoint(t, "G", grpc.StreamInterceptor(func(srv any, stream grpc.ServerStream, info *grpc.StreamServerInfo, next grpc.StreamHandler) error {
		if strings.HasSuffix(info.FullMethod, "/Put") {
			close(entered)
			select {
			case <-release:
			case <-stream.Context().Done():
				return stream.Context().Err()
			}
		}
		return next(srv, stream)
	}))
	cfg := Config{Store: StoreConfig{Targets: map[string]string{"a": ep}}}
	w, err := cfg.NewMultiStoreWriter(t.Context(), "a", WriteAll, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer w.Close()
	ad, err := w.AdmitWrite(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	data := []byte("held upload")
	key := store.ContentKey(sha256.Sum256(data))
	first := make(chan error, 1)
	go func() { _, e := w.Put(t.Context(), ad, store.PartitionChunk, key, data); first <- e }()
	select {
	case <-entered:
	case <-time.After(3 * time.Second):
		t.Fatal("first upload did not start")
	}
	// This request must return before the first upload is released, without
	// dropping the healthy destination that still owns the stripe.
	wait, cancel := context.WithTimeout(t.Context(), 30*time.Millisecond)
	defer cancel()
	second := make(chan error, 1)
	go func() { _, e := w.Put(wait, ad, store.PartitionChunk, key, data); second <- e }()
	select {
	case e := <-second:
		if !errors.Is(e, context.DeadlineExceeded) {
			t.Errorf("waiting put: %v", e)
		}
	case <-time.After(2 * time.Second):
		t.Error("waiting Put ignored cancellation")
	}
	close(release)
	if err := <-first; err != nil {
		t.Fatal(err)
	}
	if !slices.Equal(w.ActiveStores(), []string{"a"}) {
		t.Fatal("canceled waiter dropped destination")
	}
}
