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

	"github.com/buildbarn/bb-storage/pkg/blobstore"
	"github.com/buildbarn/bb-storage/pkg/blobstore/buffer"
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
}

func (dev *countedDevice) WriteAt(b []byte, off int64) (int, error) {
	dev.writes.Add(1)
	return dev.File.WriteAt(b, off)
}
func (dev *countedDevice) ReadAt(b []byte, off int64) (int, error) {
	dev.reads.Add(1)
	return dev.File.ReadAt(b, off)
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
		f.last.small.Close()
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
	t.Cleanup(func() { h.small.Close() })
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
	batch := s.hot.selectCold()
	if len(batch) != 20 || batch[0].d.GetHashString() != identity(all[1]).GetHashString() {
		t.Fatal("LRU did not protect hot key", len(batch))
	}
	if err := s.offload(t.Context(), batch); err != nil {
		t.Fatal(err)
	}
	if len(s.hot.selectCold()) != 0 || s.hot.used != 70<<10 || !s.hot.contains(identity(all[0])) {
		t.Fatal("low watermark", s.hot.used)
	}
	if n := f.data.writes.Load(); n != 1 {
		t.Fatal("20 KiB pack writes", n)
	}
	t.Logf("%d independent 1 KiB objects, %d data WriteAt, %d index WriteAt", len(batch), f.data.writes.Load(), f.keys.writes.Load())
	s = f.start(t, 100<<10)
	for i := 1; i <= 20; i++ {
		if !s.index.Local(identity(all[i])) {
			t.Fatal("missing cold record after restart", i)
		}
	}
	s.Get(t.Context(), identity(all[1])).Discard()
	if s.hot.contains(identity(all[1])) || len(s.hot.pending) != 0 {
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
			if err := s.offload(t.Context(), s.hot.selectCold()); err == nil || !s.hot.contains(d) {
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
			if err := s.offload(t.Context(), s.hot.selectCold()); err != nil || s.hot.contains(d) {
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
	if err := s.offload(t.Context(), s.hot.selectCold()); err == nil {
		t.Fatal("fault ignored")
	}
	before := f.data.writes.Load()
	f.epochs.failed = false
	batch := s.hot.selectCold()
	readBytes(t, s, data)
	if err := s.offload(t.Context(), batch); err != nil {
		t.Fatal(err)
	}
	if f.data.writes.Load() != before || !s.hot.contains(d) {
		t.Fatal("retry wrote twice or evicted a retouched key")
	}
	if err := s.offload(t.Context(), s.hot.selectCold()); err != nil || s.hot.contains(d) {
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
	if s.hot.used != int64(len(data)) || len(s.hot.names) != 1 || f.data.writes.Load() != 0 {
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
	if len(files) != 1 || s.hot.reserved != 0 || !s.hot.contains(d) {
		t.Fatal("restart recovery")
	}
	readBytes(t, s, data)
	if err = s.hot.putSmall(d, make([]byte, len(data))); err != nil {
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
	defer s.hot.small.Close()
	data := bytes.Repeat([]byte("s"), 90)
	d := storeBytes(t, s, data)
	if err = s.promote(t.Context(), d); err != nil {
		t.Fatal(err)
	}
	if !s.index.Shared(d) || s.index.Local(d) || !bytes.Equal(remote.data, data) {
		t.Fatal("promotion did not use hot source")
	}
	if err = s.offload(t.Context(), s.hot.selectCold()); err != nil {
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
	if s.hot.contains(d) || s.hot.reserved != 0 {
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
	s.hot.mu.Lock()
	defer s.hot.mu.Unlock()
	if s.hot.reserved != 0 || s.hot.used > s.hot.limit || f.data.writes.Load() == 0 {
		t.Fatal("overflow or no offload")
	}
}

func TestHotLogCompactAndTruncate(t *testing.T) {
	for _, tail := range []int{5, headerBytes, headerBytes + 9} {
		t.Run(fmt.Sprint(tail), func(t *testing.T) {
			f := newFixture(t)
			s := f.start(t, 1024)
			kept := []byte("keep this key")
			d := storeBytes(t, s, kept)
			gone := storeBytes(t, s, []byte("removed"))
			e := s.hot.names[id(gone)].Value.(*hotEntry)
			if err := s.hot.retire(e, 0, true); err != nil {
				t.Fatal(err)
			}
			s = f.start(t, 1024)
			if s.hot.contains(gone) {
				t.Fatal("tombstone lost")
			}
			for range 2 {
				if err := s.hot.small.compact(); err != nil {
					t.Fatal(err)
				}
				readBytes(t, s, kept)
			}
			j := s.hot.small
			end := j.end
			head := header(id(d), false)
			damaged := append(head[:], kept...)[:tail]
			if _, err := j.file.WriteAt(damaged, end); err != nil {
				t.Fatal(err)
			}
			s = f.start(t, 1024)
			if s.hot.small.end != end || s.hot.contains(gone) {
				t.Fatal("invalid recovered tail")
			}
			storeBytes(t, s, []byte("next"))
			s = f.start(t, 1024)
			readBytes(t, s, kept)
			readBytes(t, s, []byte("next"))
		})
	}
}

func TestHotLogCorruptAndRetry(t *testing.T) {
	f := newFixture(t)
	s := f.start(t, 1024)
	good := []byte("still available")
	bad := []byte("corrupted")
	key := storeBytes(t, s, bad)
	storeBytes(t, s, good)
	j := s.hot.small
	if _, err := j.file.WriteAt([]byte{42}, j.loc[id(key)]); err != nil {
		t.Fatal(err)
	}
	s = f.start(t, 1024)
	if s.hot.contains(key) {
		t.Fatal("invalid hash published")
	}
	readBytes(t, s, good)
	storeBytes(t, s, bad)
	readBytes(t, s, bad)
	if err := s.hot.small.Close(); err != nil {
		t.Fatal(err)
	}
	data := []byte("disk fault")
	d := identity(data)
	if err := s.Put(t.Context(), d, raw(d, data)); err == nil || s.hot.contains(d) || s.hot.reserved != 0 {
		t.Fatal("acknowledged failed journal write")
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
	if s.hot.used != int64(len(data)) || s.hot.reserved != 0 || len(s.hot.pending) != 0 {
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
	if len(s.hot.waiting) != 0 || len(s.hot.selectCold()) != 0 {
		t.Fatal("cancelled reservation still triggers eviction")
	}
}
func TestHotVerifiesForeignOwnership(t *testing.T) {
	s, remote, _, _ := testStore(t)
	h, err := newHotPool(filepath.Join(t.TempDir(), "hot"), 1000, 100, func() error { return nil })
	if err != nil {
		t.Fatal(err)
	}
	defer h.small.Close()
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
