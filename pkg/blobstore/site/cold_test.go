package site

import (
	"bytes"
	"context"
	"encoding/binary"
	"sort"
	"sync"
	"testing"
	"time"

	"github.com/buildbarn/bb-storage/pkg/digest"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// Use a real 6+2-block allocator and persistent index. Fill the second
// block with a contiguous range of individually addressed small objects.
// Two rotations leave it in the old generation with one older neighbour.
func coldFixture(t *testing.T) (*fixture, *store, [][]byte, digest.Set) {
	return coldCount(t, 128)
}
func coldCount(t *testing.T, count int) (*fixture, *store, [][]byte, digest.Set) {
	t.Helper()
	f := newFixture(t)
	s := f.start(t, 16<<20)
	all := make([][]byte, count)
	var ds []digest.Digest
	var packed []byte
	builder := digest.NewSetBuilder()
	for i := range all {
		all[i] = bytes.Repeat([]byte{byte(i)}, 1024)
		if count > 256 {
			binary.LittleEndian.PutUint64(all[i], uint64(i))
		}
		d := identity(all[i])
		ds = append(ds, d)
		builder.Add(d)
		packed = append(packed, all[i]...)
	}
	pad := func(n int, v byte) {
		b := bytes.Repeat([]byte{v}, n)
		if err := s.index.PutPack([]digest.Digest{identity(b)}, b); err != nil {
			t.Fatal(err)
		}
	}
	// The first working block gets two allocations before the second.
	for i := range 2 {
		pad(3<<20, byte(170+i))
	}
	if err := s.index.PutPack(ds, packed); err != nil {
		t.Fatal(err)
	}
	// A request exceeding the first block's remaining 2 MiB rotates it.
	// The next large allocation rotates the second block too.
	pad(6<<20, 172)
	pad(3<<20, 173)
	for i := range 3 {
		pad(6<<20, byte(174+i))
	}
	if err := s.hot.checkpoint(); err != nil {
		t.Fatal(err)
	}
	t.Logf("persisted blocks=%d", len(f.epochs.state.Blocks))
	s = f.start(t, 16<<20)
	if len(f.epochs.state.Blocks) != 6 {
		t.Fatal("expected two old blocks")
	}
	if !s.index.Local(ds[0]) || !s.index.Local(ds[len(ds)-1]) {
		t.Fatal("invalid fixture")
	}
	f.data.writes.Store(0)
	f.data.reads.Store(0)
	return f, s, all, builder.Build()
}

func TestColdLookupCost(t *testing.T) {
	f, s, all, ds := coldFixture(t)
	s.index.EnableRefresh(s.hot.contains)
	f.data.readDelay = time.Millisecond
	const clients = 16
	var wg sync.WaitGroup
	var samples [clients]time.Duration
	start := make(chan struct{})
	for i := range clients {
		wg.Go(func() {
			<-start
			now := time.Now()
			missing, err := s.FindMissing(t.Context(), ds)
			samples[i] = time.Since(now)
			if err != nil || !missing.Empty() {
				t.Errorf("unexpected missing %d: %v", missing.Length(), err)
			}
		})
	}
	close(start)
	wg.Wait()
	sort.Slice(samples[:], func(i, j int) bool { return samples[i] < samples[j] })
	t.Logf("clients=%d items=%d median=%v max=%v reads=%d writes=%d samples=%v", clients, ds.Length(), samples[clients/2], samples[clients-1], f.data.reads.Load(), f.data.writes.Load(), samples)
	if f.data.reads.Load() != 0 || f.data.writes.Load() != 0 || s.index.PendingRefresh() != ds.Length() {
		t.Fatal("foreground data I/O or failed coalescing", s.index.PendingRefresh())
	}
	drainCold(t, s)
	t.Logf("background reads=%d writes=%d", f.data.reads.Load(), f.data.writes.Load())
	if f.data.writes.Load() != 1 || f.data.reads.Load() != 1 {
		t.Fatal("failed to pack writes")
	}
	if err := s.hot.checkpoint(); err != nil {
		t.Fatal(err)
	}
	s = f.start(t, 16<<20)
	for _, data := range all {
		readBytes(t, s, data)
	}
	for _, d := range ds.Items() {
		if !s.index.Local(d) {
			t.Fatal("lost after restart")
		}
	}
}
func drainCold(t *testing.T, s *store) {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 4*time.Second)
	done := make(chan struct{})
	go func() { defer close(done); s.index.RunRefresh(ctx) }()
	defer func() { cancel(); <-done }()
	for s.index.PendingRefresh() != 0 {
		select {
		case <-ctx.Done():
			t.Fatal("refresh stuck")
		case <-time.After(time.Millisecond):
		}
	}
}

func TestDeferredRefreshSharedAndStale(t *testing.T) {
	f, s, all, ds := coldFixture(t)
	s.index.EnableRefresh(s.hot.contains)
	if m, err := s.FindMissing(t.Context(), ds); err != nil || !m.Empty() {
		t.Fatal(m, err)
	}
	for i := range all {
		if i%2 == 0 {
			if err := s.index.SetShared(identity(all[i]), true); err != nil {
				t.Fatal(err)
			}
		}
	}
	drainCold(t, s)
	if f.data.reads.Load() != 64 || f.data.writes.Load() != 1 || s.index.PendingRefresh() != 0 {
		t.Fatal(f.data.reads.Load(), f.data.writes.Load(), s.index.PendingRefresh())
	}
	for i, data := range all {
		d := identity(data)
		if s.index.Local(d) != (i%2 == 1) || s.index.Shared(d) != (i%2 == 0) {
			t.Fatal("resurrected shared entry", i)
		}
		if i%2 == 1 {
			readBytes(t, s, data)
		}
	}
	if m, err := s.FindMissing(t.Context(), ds); err != nil || !m.Empty() || s.index.PendingRefresh() != 0 {
		t.Fatal(m, err)
	}
}

func TestDeferredIndexErrorAndCancellation(t *testing.T) {
	f, s, _, ds := coldFixture(t)
	s.index.EnableRefresh(s.hot.contains)
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	if _, err := s.FindMissing(ctx, ds); status.Code(err) != codes.Canceled {
		t.Fatal("cancellation", err)
	}
	f.keys.readFail.Store(true)
	if _, err := s.FindMissing(t.Context(), ds); err == nil {
		t.Fatal("hidden index failure")
	}
	if s.index.PendingRefresh() != 0 || f.data.reads.Load() != 0 {
		t.Fatal("failed probe scheduled data I/O")
	}
}

func TestDeferredReadAndUrgentFallback(t *testing.T) {
	f, s, all, _ := coldFixture(t)
	s.index.EnableRefresh(s.hot.contains)
	readBytes(t, s, all[3])
	if !s.hot.contains(identity(all[3])) || s.index.PendingRefresh() != 1 || f.data.writes.Load() != 0 {
		t.Fatal("old read failed to replay")
	}
	count := f.data.reads.Load()
	readBytes(t, s, all[3])
	if f.data.reads.Load() != count {
		t.Fatal("repeat missed hot pool")
	}
	// First block is urgent even with deferral enabled.
	oldest := bytes.Repeat([]byte{170}, 3<<20)
	d := identity(oldest)
	if ok, err := s.index.OffloadPresent(d); err != nil || ok {
		t.Fatal("urgent cold location allowed retirement", err)
	}
	if m, err := s.FindMissing(t.Context(), d.ToSingletonSet()); err != nil || !m.Empty() || f.data.writes.Load() == 0 {
		t.Fatal("urgent object was not advanced", m, err)
	}
	if ok, err := s.index.OffloadPresent(d); err != nil || !ok {
		t.Fatal("refresh missing", err)
	}
	before := f.data.reads.Load()
	drainCold(t, s)
	if f.data.reads.Load() != before {
		t.Fatal("replayed object read twice")
	}
	if err := s.hot.checkpoint(); err != nil {
		t.Fatal(err)
	}
	s = f.start(t, 16<<20)
	readBytes(t, s, oldest)
	readBytes(t, s, all[3])
}

func TestHotLookupRescuesOldest(t *testing.T) {
	f := newFixture(t)
	s := f.start(t, 100<<10)
	s.index.EnableRefresh(s.hot.contains)
	var first, second digest.Digest
	for i := range 90 {
		d := storeBytes(t, s, bytes.Repeat([]byte{byte(i)}, 1024))
		if i == 0 {
			first = d
		}
		if i == 1 {
			second = d
		}
	}
	if missing, err := s.FindMissing(t.Context(), first.ToSingletonSet()); err != nil || !missing.Empty() || f.keys.reads.Load() != 0 {
		t.Fatal(missing, err)
	}
	if n, err := s.hot.Offload(t.Context(), siteCold{s}); err != nil || n != 20 || !s.hot.contains(first) || s.hot.contains(second) {
		t.Fatal("unexpected recency", n, err)
	}
	if !s.index.Local(second) || s.index.Local(first) {
		t.Fatal("cold records")
	}
}

func TestDeferredRefreshRetirementDuringRotation(t *testing.T) {
	f, s, all, ds := coldFixture(t)
	s.index.EnableRefresh(s.hot.contains)
	if missing, err := s.FindMissing(t.Context(), ds); err != nil || !missing.Empty() {
		t.Fatal(missing, err)
	}
	// Rotate until the original second block is no longer addressable.
	for i := range 6 {
		b := bytes.Repeat([]byte{byte(200 + i)}, 8<<20)
		if err := s.index.PutPack([]digest.Digest{identity(b)}, b); err != nil {
			t.Fatal(err)
		}
		if err := s.hot.checkpoint(); err != nil {
			t.Fatal(err)
		}
		if !s.index.Local(identity(all[0])) {
			break
		}
	}
	if s.index.Local(identity(all[0])) {
		t.Fatal("fixture failed to rotate")
	}
	before := f.data.writes.Load()
	drainCold(t, s)
	if f.data.writes.Load() != before {
		t.Fatal("wrote recycled data")
	}
	if missing, err := s.FindMissing(t.Context(), ds); err != nil || missing.Length() != ds.Length() {
		t.Fatal("stale hints are not hits", missing.Length(), err)
	}
}

func TestColdLargeBatch(t *testing.T) {
	f, s, all, ds := coldCount(t, 1024)
	s.index.EnableRefresh(s.hot.contains)
	if miss, err := s.FindMissing(t.Context(), ds); err != nil || !miss.Empty() {
		t.Fatal(miss, err)
	}
	drainCold(t, s)
	if f.data.reads.Load() != 2 || f.data.writes.Load() != 2 {
		t.Fatal("split contiguous extents", f.data.reads.Load(), f.data.writes.Load())
	}
	if err := s.hot.checkpoint(); err != nil {
		t.Fatal(err)
	}
	s = f.start(t, 16<<20)
	for _, i := range []int{0, 511, 512, 1023} {
		readBytes(t, s, all[i])
	}
}

func TestDeferredConcurrent(t *testing.T) {
	f, s, all, ds := coldFixture(t)
	s.index.EnableRefresh(s.hot.contains)
	ctx, cancel := context.WithTimeout(t.Context(), 6*time.Second)
	done := make(chan struct{})
	defer func() { cancel(); <-done }()
	f.data.readDelay = 3 * time.Millisecond
	go func() { defer close(done); s.index.RunRefresh(ctx) }()
	var g sync.WaitGroup
	for range 16 {
		g.Go(func() {
			for range 5 {
				if miss, err := s.FindMissing(ctx, ds); err != nil || !miss.Empty() {
					t.Errorf("lost during refresh %v", err)
					return
				}
			}
		})
	}
	g.Wait()
	for s.index.PendingRefresh() > 0 {
		select {
		case <-ctx.Done():
			t.Fatal("stalled")
		case <-time.After(time.Millisecond):
		}
	}
	t.Log("concurrent reads, writes", f.data.reads.Load(), f.data.writes.Load())
	if n := f.data.writes.Load(); n < 1 || n > 128 {
		t.Fatal(n)
	}
	readBytes(t, s, all[50])
}

func TestColdCorruptRange(t *testing.T) {
	f, s, _, ds := coldFixture(t)
	s.index.EnableRefresh(s.hot.contains)
	f.data.corrupt.Store(true)
	if miss, err := s.FindMissing(t.Context(), ds); err != nil || !miss.Empty() {
		t.Fatal(miss, err)
	}
	drainCold(t, s)
	if f.data.writes.Load() != 0 || f.data.reads.Load() != 1 {
		t.Fatal("republished damaged range")
	}
	if miss, err := s.FindMissing(t.Context(), ds); err != nil || miss.Length() != ds.Length() {
		t.Fatal("bad block still addressable", miss.Length(), err)
	}
}

func TestColdUrgentPacked(t *testing.T) {
	f, s, all, ds := coldFixture(t)
	s.index.EnableRefresh(s.hot.contains)
	// A complete 8 MiB allocation advances the second-oldest block.
	fill := bytes.Repeat([]byte{250}, 8<<20)
	if err := s.index.PutPack([]digest.Digest{identity(fill)}, fill); err != nil {
		t.Fatal(err)
	}
	if err := s.hot.checkpoint(); err != nil {
		t.Fatal(err)
	}
	f.data.writes.Store(0)
	if miss, err := s.FindMissing(t.Context(), ds); err != nil || !miss.Empty() {
		t.Fatal(miss, err)
	}
	if s.index.PendingRefresh() != 0 || f.data.reads.Load() != 1 || f.data.writes.Load() != 1 {
		t.Fatal(s.index.PendingRefresh(), f.data.reads.Load(), f.data.writes.Load())
	}
	readBytes(t, s, all[0])
}
