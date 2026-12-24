package site

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	remote "github.com/bazelbuild/remote-apis/build/bazel/remote/execution/v2"
	"github.com/buildbarn/bb-storage/pkg/blobstore"
	"github.com/buildbarn/bb-storage/pkg/blobstore/buffer"
	"github.com/buildbarn/bb-storage/pkg/blobstore/grpcservers"
	"github.com/buildbarn/bb-storage/pkg/blobstore/local"
	"github.com/buildbarn/bb-storage/pkg/blobstore/slicing"
	"github.com/buildbarn/bb-storage/pkg/clock"
	"github.com/buildbarn/bb-storage/pkg/digest"
	pb "github.com/buildbarn/bb-storage/pkg/proto/blobstore/local"
	"github.com/buildbarn/bb-storage/pkg/util"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
)

// Real Buildbarn block allocator, record array, epoch machinery and CAS
// reader. Only the devices and persistent state store are test doubles.
type countedDevice struct {
	*os.File
	writes, reads atomic.Int64
	failed        atomic.Bool
	readDelay     time.Duration
	readFail      atomic.Bool
	corrupt       atomic.Bool
}

func (dev *countedDevice) WriteAt(b []byte, off int64) (int, error) {
	dev.writes.Add(1)
	return dev.File.WriteAt(b, off)
}
func (dev *countedDevice) ReadAt(b []byte, off int64) (int, error) {
	dev.reads.Add(1)
	if dev.readFail.Load() {
		return 0, errors.New("injected device read failure")
	}
	if dev.readDelay > 0 {
		time.Sleep(dev.readDelay)
	}
	n, err := dev.File.ReadAt(b, off)
	if n > 0 && dev.corrupt.Load() {
		b[n-1] ^= 1
	}
	return n, err
}
func (dev *countedDevice) Sync() error {
	if dev.failed.Load() {
		return errors.New("injected sync failure")
	}
	return dev.File.Sync()
}

type testEpoch struct {
	state  *pb.PersistentState
	failed bool
}

func (p *testEpoch) ReadPersistentState() (*pb.PersistentState, error) {
	return proto.Clone(p.state).(*pb.PersistentState), nil
}
func (p *testEpoch) WritePersistentState(s *pb.PersistentState) error {
	if p.failed {
		return errors.New("injected epoch failure")
	}
	p.state = proto.Clone(s).(*pb.PersistentState)
	return nil
}

type fixture struct {
	root       string
	last       *hotPool
	data, keys *countedDevice
	epochs     testEpoch
}

func newFixture(t *testing.T) *fixture {
	t.Helper()
	dir := t.TempDir()
	device := func(name string, n int64) *countedDevice {
		f, err := os.Create(filepath.Join(dir, name))
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { f.Close() })
		if err := f.Truncate(n); err != nil {
			t.Fatal(err)
		}
		return &countedDevice{File: f}
	}
	return &fixture{root: filepath.Join(dir, "hot"), data: device("blocks", 8*8<<20), keys: device("keys", 65537*local.BlockDeviceBackedLocationRecordSize), epochs: testEpoch{state: &pb.PersistentState{OldestEpochId: 1, KeyLocationMapHashInitialization: 128}}}
}
func (f *fixture) start(t *testing.T, limit int64) *store {
	t.Helper()
	if f.last != nil {
		f.last.Close(context.Background())
	}
	state, _ := f.epochs.ReadPersistentState()
	lock := &sync.RWMutex{}
	alloc := local.NewBlockDeviceBackedBlockAllocator(f.data, blobstore.CASReadBufferFactory, 4096, 2048, 8, "cas")
	list, n := local.NewPersistentBlockList(alloc, state.OldestEpochId, state.Blocks)
	m := local.NewOldCurrentNewLocationBlobMap(list, local.NewImmutableBlockListGrowthPolicy(3, 1), util.DefaultErrorLogger, "cas", 8<<20, 2, 1, n)
	keys := local.NewHashingKeyLocationMap(local.NewBlockDeviceBackedLocationRecordArray(f.keys, m), 65537, 128, 16, 64, "cas")
	base := local.NewFlatBlobAccess(keys, m, digest.KeyWithoutInstance, lock, "cas", nil)
	index, err := local.NewSiteIndex(base)
	if err != nil {
		t.Fatal(err)
	}
	ps := local.NewPeriodicSyncer(list, lock, &f.epochs, clock.SystemClock, util.DefaultErrorLogger, time.Second, time.Minute, 128, f.data.Sync)
	block, err := index.OffloadLimit(ps)
	if err != nil {
		t.Fatal(err)
	}
	h, err := newHotPool(f.root, limit, block, func() error { return index.Checkpoint(ps) })
	if err != nil {
		t.Fatal(err)
	}
	f.last = h
	t.Cleanup(func() { h.Close(context.Background()) })
	return &store{BlobAccess: base, hot: h, index: index, heat: newHeat(time.Minute)}
}
func storeBytes(t *testing.T, s *store, b []byte) digest.Digest {
	t.Helper()
	d := identity(b)
	if err := s.Put(t.Context(), d, raw(d, b)); err != nil {
		t.Fatal(err)
	}
	return d
}
func readBytes(t *testing.T, s *store, b []byte) {
	t.Helper()
	d := identity(b)
	got, err := s.Get(t.Context(), d).ToByteSlice(len(b))
	if err != nil || !bytes.Equal(got, b) {
		t.Fatalf("read %v: %v (got %d bytes)", d, err, len(got))
	}
}
func TestOffloadPackAndReplay(t *testing.T) {
	f := newFixture(t)
	s := f.start(t, 100<<10)
	var all [][]byte
	for i := 0; i < 90; i++ {
		data := bytes.Repeat([]byte{byte(i)}, 1024)
		all = append(all, data)
		storeBytes(t, s, data)
	}
	readBytes(t, s, all[0])
	missing := identity([]byte("missing"))
	hits := digest.NewSetBuilder()
	for _, data := range all {
		hits.Add(identity(data))
	}
	if m, err := s.FindMissing(t.Context(), hits.Build()); err != nil || !m.Empty() || f.keys.reads.Load() != 0 {
		t.Fatal("hot existence checked HDD", m, err)
	}
	if m, err := s.FindMissing(t.Context(), digest.NewSetBuilder().Add(identity(all[1])).Add(missing).Build()); err != nil || m.Length() != 1 || m.Items()[0] != missing {
		t.Fatal("mixed hit/miss", m, err)
	}
	if f.data.writes.Load() != 0 || f.data.reads.Load() != 0 {
		t.Fatal("unexpected data I/O")
	}
	selected, err := s.hot.Offload(t.Context(), siteCold{s})
	if err != nil || selected != 20 || s.hot.contains(identity(all[1])) {
		t.Fatal("LRU selection", selected, err)
	}
	if s.hot.Stats().Pressure || s.hot.Stats().Used != 70<<10 || !s.hot.contains(identity(all[0])) {
		t.Fatal("low watermark", s.hot.Stats().Used)
	}
	if n := f.data.writes.Load(); n != 1 {
		t.Fatal("20 KiB pack writes", n)
	}
	t.Logf("%d independent 1 KiB objects, %d data WriteAt, %d index WriteAt", selected, f.data.writes.Load(), f.keys.writes.Load())
	s = f.start(t, 100<<10)
	for i := 1; i <= 20; i++ {
		if !s.index.Local(identity(all[i])) {
			t.Fatal("missing cold record after restart", i)
		}
	}
	s.Get(t.Context(), identity(all[1])).Discard()
	if s.hot.contains(identity(all[1])) || s.hot.Stats().Pending != 0 {
		t.Fatal("published partial read")
	}
	readBytes(t, s, all[1])
	if !s.hot.contains(identity(all[1])) {
		t.Fatal("no replay")
	}
	before := f.data.reads.Load()
	readBytes(t, s, all[1])
	if f.data.reads.Load() != before {
		t.Fatal("second read hit HDD")
	}
	for _, data := range all {
		readBytes(t, s, data)
	}
}

func TestOffloadBarriers(t *testing.T) {
	for _, which := range []string{"data", "keys", "state"} {
		t.Run(which, func(t *testing.T) {
			f := newFixture(t)
			s := f.start(t, 100)
			data := bytes.Repeat([]byte("a"), 90)
			d := storeBytes(t, s, data)
			f.data.failed.Store(which == "data")
			f.keys.failed.Store(which == "keys")
			f.epochs.failed = which == "state"
			if _, err := s.hot.Offload(t.Context(), siteCold{s}); err == nil || !s.hot.contains(d) {
				t.Fatal("lost uncommitted object", err)
			}
			readBytes(t, s, data)
			s = f.start(t, 100)
			if s.index.Local(d) || !s.hot.contains(d) {
				t.Fatal("uncommitted index resurrected after restart")
			}
			readBytes(t, s, data)
			f.data.failed.Store(false)
			f.keys.failed.Store(false)
			f.epochs.failed = false
			if _, err := s.hot.Offload(t.Context(), siteCold{s}); err != nil || s.hot.contains(d) {
				t.Fatal(err)
			}
			s = f.start(t, 100)
			if !s.index.Local(d) {
				t.Fatal("recovered HDD key not found")
			}
			readBytes(t, s, data)
		})
	}
}
func TestOffloadRetryAndRetouch(t *testing.T) {
	f := newFixture(t)
	s := f.start(t, 100)
	data := bytes.Repeat([]byte("z"), 90)
	d := storeBytes(t, s, data)
	f.epochs.failed = true
	if _, err := s.hot.Offload(t.Context(), siteCold{s}); err == nil {
		t.Fatal("fault ignored")
	}
	before := f.data.writes.Load()
	f.epochs.failed = false
	checkpoint := s.hot.checkpoint
	s.hot.checkpoint = func() error { readBytes(t, s, data); return checkpoint() }
	if _, err := s.hot.Offload(t.Context(), siteCold{s}); err != nil {
		t.Fatal(err)
	}
	s.hot.checkpoint = checkpoint
	if f.data.writes.Load() != before || !s.hot.contains(d) {
		t.Fatal("retry wrote twice or evicted a retouched key")
	}
	if _, err := s.hot.Offload(t.Context(), siteCold{s}); err != nil || s.hot.contains(d) {
		t.Fatal("failed retirement", err)
	}
}

type takePrefix struct{ n int }

func (p takePrefix) Slice(b buffer.Buffer, d digest.Digest) (buffer.Buffer, []slicing.BlobSlice) {
	v, err := b.ToByteSlice(1000)
	if err != nil {
		return buffer.NewBufferFromError(err), nil
	}
	return raw(d, v[:p.n]), nil
}
func TestHotRestartConcurrencyAndCorruption(t *testing.T) {
	f := newFixture(t)
	s := f.start(t, 2048)
	data := []byte("object-data-here")
	d := identity(data)
	var g sync.WaitGroup
	for range 16 {
		g.Go(func() {
			if err := s.Put(t.Context(), d, raw(d, data)); err != nil {
				t.Error(err)
			}
		})
	}
	g.Wait()
	if s.hot.Stats().Used != int64(len(data)) || s.hot.Stats().Objects != 1 || f.data.writes.Load() != 0 {
		t.Fatal("duplicate allocation")
	}
	child := identity(data[:6])
	v, err := s.GetFromComposite(t.Context(), d, child, takePrefix{6}).ToByteSlice(6)
	if err != nil || !bytes.Equal(v, data[:6]) {
		t.Fatal(err, v)
	}
	if err = s.Put(t.Context(), d, raw(d, []byte("invalid"))); status.Code(err) != codes.InvalidArgument {
		t.Fatal("bad duplicate accepted", err)
	}
	if err = s.Put(t.Context(), child, raw(child, []byte("broken"))); status.Code(err) != codes.InvalidArgument || s.hot.contains(child) {
		t.Fatal("bad object accepted", err)
	}
	if err = os.WriteFile(filepath.Join(f.root, ".incoming-stale"), []byte("partial"), 0600); err != nil {
		t.Fatal(err)
	}
	s = f.start(t, 2048)
	files, _ := os.ReadDir(f.root)
	if len(files) != 1 || s.hot.Stats().Reserved != 0 || !s.hot.contains(d) {
		t.Fatal("restart recovery")
	}
	readBytes(t, s, data)
	journal, err := os.OpenFile(filepath.Join(f.root, "small-v1.log"), os.O_RDWR, 0)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := journal.WriteAt(make([]byte, len(data)), 45); err != nil {
		t.Fatal(err)
	}
	if err := journal.Close(); err != nil {
		t.Fatal(err)
	}
	if _, err = s.Get(t.Context(), d).ToByteSlice(len(data)); err == nil || s.hot.contains(d) {
		t.Fatal("corrupt bytes returned")
	}
	storeBytes(t, s, data)
	readBytes(t, s, data)
}
func TestHotLargeAndFull(t *testing.T) {
	f := newFixture(t)
	s := f.start(t, 5<<20)
	large := bytes.Repeat([]byte("L"), 5<<20)
	d := storeBytes(t, s, large)
	other := []byte("other")
	key := identity(other)
	ctx, cancel := context.WithTimeout(t.Context(), 15*time.Millisecond)
	defer cancel()
	if err := s.Put(ctx, key, raw(key, other)); status.Code(err) != codes.DeadlineExceeded || !s.hot.contains(d) || f.data.writes.Load() != 0 {
		t.Fatal("full NVMe", err)
	}
	blocked, allow := make(chan struct{}), make(chan struct{})
	commit := s.hot.checkpoint
	s.hot.checkpoint = func() error { close(blocked); <-allow; return commit() }
	ctx, stop := context.WithCancel(t.Context())
	done := make(chan struct{})
	go func() { defer close(done); s.offloadLoop(ctx) }()
	defer func() { stop(); <-done }()
	select {
	case <-blocked:
	case <-time.After(5 * time.Second):
		close(allow)
		t.Fatal("no checkpoint")
	}
	if !s.hot.contains(d) {
		close(allow)
		t.Fatal("premature retirement")
	}
	wait := make(chan error, 1)
	go func() { wait <- s.Put(ctx, key, raw(key, other)) }()
	select {
	case <-wait:
		close(allow)
		t.Fatal("capacity not reserved")
	case <-time.After(10 * time.Millisecond):
	}
	close(allow)
	select {
	case err := <-wait:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("no progress")
	}
	readBytes(t, s, large)
	readBytes(t, s, other)
}
func TestHotShared(t *testing.T) {
	s, remote, _, _ := testStore(t)
	root := filepath.Join(t.TempDir(), "hot")
	var err error
	s.hot, err = newHotPool(root, 100, 100, func() error { return nil })
	if err != nil {
		t.Fatal(err)
	}
	defer s.hot.Close(context.Background())
	data := bytes.Repeat([]byte("s"), 90)
	d := storeBytes(t, s, data)
	if err = s.promote(t.Context(), d); err != nil {
		t.Fatal(err)
	}
	if !s.index.Shared(d) || s.index.Local(d) || !bytes.Equal(remote.data, data) {
		t.Fatal("promotion did not use hot source")
	}
	if _, err = s.hot.Offload(t.Context(), siteCold{s}); err != nil {
		t.Fatal(err)
	}
	if s.index.Local(d) || s.hot.contains(d) {
		t.Fatal("shared digest reappeared")
	}
	readBytes(t, s, data)
}
func TestHotNoPartialReplay(t *testing.T) {
	f := newFixture(t)
	s := f.start(t, 500)
	data := []byte("replay-data")
	d := identity(data)
	if err := s.BlobAccess.Put(t.Context(), d, raw(d, data)); err != nil {
		t.Fatal(err)
	}
	r := s.Get(t.Context(), d).ToReader()
	if _, err := io.ReadFull(r, make([]byte, 3)); err != nil {
		t.Fatal(err)
	}
	r.Close()
	if s.hot.contains(d) || s.hot.Stats().Reserved != 0 {
		t.Fatal("partial replay")
	}
	readBytes(t, s, data)
	if !s.hot.contains(d) {
		t.Fatal("no complete replay")
	}
}
func TestHotBatchedLoad(t *testing.T) {
	f := newFixture(t)
	s := f.start(t, 128<<10)
	ctx, stop := context.WithCancel(t.Context())
	done := make(chan struct{})
	go func() { defer close(done); s.offloadLoop(ctx) }()
	defer func() { stop(); <-done }()
	var g sync.WaitGroup
	for worker := range 4 {
		g.Go(func() {
			for i := 0; i < 48; i++ {
				data := bytes.Repeat([]byte(fmt.Sprintf("%02d:%02d", worker, i)), 256)
				d := identity(data)
				if err := s.Put(ctx, d, raw(d, data)); err != nil {
					t.Error(err)
					return
				}
				if m, err := s.FindMissing(ctx, d.ToSingletonSet()); err != nil || !m.Empty() {
					t.Error(m, err)
					return
				}
				if got, err := s.Get(ctx, d).ToByteSlice(len(data)); err != nil || !bytes.Equal(data, got) {
					t.Error(err)
					return
				}
			}
		})
	}
	g.Wait()
	if s.hot.Stats().Reserved != 0 || s.hot.Stats().Used > s.hot.Stats().Limit || f.data.writes.Load() == 0 {
		t.Fatal("overflow or no offload")
	}
}

func TestHotLargeRecoveryAndRepeatedRead(t *testing.T) {
	f := newFixture(t)
	s := f.start(t, 12<<20)
	data := bytes.Repeat([]byte("b"), 1<<20)
	d := storeBytes(t, s, data)
	s = f.start(t, 12<<20)
	if !s.hot.contains(d) || s.index.Local(d) {
		t.Fatal("lost large NVMe object")
	}
	readBytes(t, s, data)
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	other := bytes.Repeat([]byte("c"), 1<<20)
	od := identity(other)
	if e := s.Put(ctx, od, raw(od, other)); status.Code(e) != codes.Canceled || s.hot.contains(od) {
		t.Fatal(e)
	}
	bad := bytes.Repeat([]byte("a"), 1<<20)
	if e := s.Put(t.Context(), od, raw(od, bad)); status.Code(e) != codes.InvalidArgument || s.hot.contains(od) {
		t.Fatal(e)
	}
	if s.hot.Stats().Used != int64(len(data)) || s.hot.Stats().Reserved != 0 || s.hot.Stats().Pending != 0 {
		t.Fatal("reserved bytes leaked")
	}
}
func TestHotOffloadPendingReleasesCapacity(t *testing.T) {
	f := newFixture(t)
	s := f.start(t, 100)
	storeBytes(t, s, bytes.Repeat([]byte("x"), 59))
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Millisecond)
	defer cancel()
	wait := bytes.Repeat([]byte("y"), 72)
	d := identity(wait)
	if e := s.Put(ctx, d, raw(d, wait)); status.Code(e) != codes.DeadlineExceeded {
		t.Fatal(e)
	}
	if n, err := s.hot.Offload(t.Context(), siteCold{s}); err != nil || n != 0 || s.hot.Stats().Waiting != 0 || s.hot.Stats().Pressure {
		t.Fatal("cancelled reservation still triggers eviction")
	}
}
func TestHotVerifiesForeignOwnership(t *testing.T) {
	s, remote, _, _ := testStore(t)
	h, err := newHotPool(filepath.Join(t.TempDir(), "hot"), 1000, 100, func() error { return nil })
	if err != nil {
		t.Fatal(err)
	}
	defer h.Close(context.Background())
	s.hot = h
	data := []byte("pending local blob")
	d := storeBytes(t, s, data)
	remote.fail = true
	if err := s.applyPeer(t.Context(), d); err == nil || s.index.Shared(d) {
		t.Fatal("trusted unreachable peer")
	}
	readBytes(t, s, data)
	remote.fail = false
	remote.data = data
	if err := s.applyPeer(t.Context(), d); err != nil || !s.index.Shared(d) {
		t.Fatal("verified peer rejected", err)
	}
	readBytes(t, s, data)
}

func TestReplayVerificationCallbacks(t *testing.T) {
	for _, mode := range []string{"corrupt", "short", "overlong", "partial", "complete"} {
		t.Run(mode, func(t *testing.T) {
			f := newFixture(t)
			s := f.start(t, 1024)
			valid := []byte("expected")
			d := identity(valid)
			payload := bytes.Clone(valid)
			switch mode {
			case "corrupt":
				payload[0] ^= 1
			case "short":
				payload = payload[:4]
			case "overlong":
				payload = append(payload, 'x')
			}
			var source, observer []bool
			b := buffer.NewCASBufferFromReader(d, io.NopCloser(bytes.NewReader(payload)), buffer.BackendProvided(func(ok bool) { source = append(source, ok) }))
			wrapped := s.hot.replay(t.Context(), d, b, func(ok bool) { observer = append(observer, ok) })
			if mode == "partial" {
				r := wrapped.ToReader()
				if _, err := io.ReadFull(r, make([]byte, 2)); err != nil {
					t.Fatal(err)
				}
				r.Close()
				if len(source) != 0 || len(observer) != 0 {
					t.Fatal("partial stream signaled success")
				}
			} else {
				err := wrapped.IntoWriter(io.Discard)
				success := mode == "complete"
				if (err == nil) != success || len(source) != 1 || source[0] != success || len(observer) != 1 || observer[0] != success {
					t.Fatal(source, observer, err)
				}
			}
			if s.hot.contains(d) != (mode == "complete") || s.hot.Stats().Pending != 0 {
				t.Fatal(s.hot.Stats())
			}
		})
	}
}

func TestUploadValidationThroughSDK(t *testing.T) {
	f := newFixture(t)
	s := f.start(t, 1024)
	b := []byte("content")
	d := identity(b)
	for _, payload := range [][]byte{b[:4], []byte("wrong!!"), append(bytes.Clone(b), 'x')} {
		err := s.Put(t.Context(), d, raw(d, payload))
		if status.Code(err) != codes.InvalidArgument || s.hot.contains(d) || s.hot.Stats().Reserved != 0 {
			t.Fatal(err, s.hot.Stats())
		}
	}
	var observed []bool
	fromBackend := buffer.NewCASBufferFromReader(d, io.NopCloser(bytes.NewReader(b)), buffer.BackendProvided(func(ok bool) { observed = append(observed, ok) }))
	if err := s.Put(t.Context(), d, fromBackend); err != nil || len(observed) != 1 || !observed[0] {
		t.Fatal(err, observed)
	}
	readBytes(t, s, b)
}

func TestBatchValidationAndOrder(t *testing.T) {
	for _, enabled := range []string{"0", "1", "frontend"} {
		t.Run(enabled, func(t *testing.T) {
			t.Setenv("BUILDBARN_SITE_BATCH_PUT", enabled)
			if enabled == "frontend" {
				t.Setenv("BUILDBARN_SITE_BATCH_FRONTEND", "1")
			}
			f := newFixture(t)
			s := f.start(t, 1<<20)
			server := grpcservers.NewContentAddressableStorageServer(s, 1<<20)
			req := &remote.BatchUpdateBlobsRequest{InstanceName: "project", DigestFunction: remote.DigestFunction_SHA256}
			for i := range 128 {
				data := bytes.Repeat([]byte{byte(i)}, 512)
				d := identity(data)
				if i%3 == 1 {
					data[0] ^= 1
				}
				if i%3 == 2 {
					data = data[:280]
				}
				req.Requests = append(req.Requests, &remote.BatchUpdateBlobsRequest_Request{Digest: d.GetProto(), Data: data})
			}
			for range 2 {
				result, err := server.BatchUpdateBlobs(t.Context(), req)
				if err != nil || len(result.Responses) != len(req.Requests) {
					t.Fatal("batch", err)
				}
				for i, resp := range result.Responses {
					expected := codes.OK
					if i%3 != 0 {
						expected = codes.InvalidArgument
					}
					if !proto.Equal(resp.Digest, req.Requests[i].Digest) || codes.Code(resp.Status.GetCode()) != expected {
						t.Fatal(i, resp.Status)
					}
				}
			}
			if stats := s.hot.Stats(); stats.Objects != 43 || stats.Pending != 0 || stats.Reserved != 0 || f.data.writes.Load() != 0 {
				t.Fatal(stats)
			}
		})
	}
}
