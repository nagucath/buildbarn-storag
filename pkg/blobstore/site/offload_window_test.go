package site

import (
	"bytes"
	"context"
	"errors"
	"slices"
	"testing"

	"github.com/wignerStan/infra/go/storage/offload"
)

func TestColdLookupWindow(t *testing.T) {
	f, s, all, _ := coldFixture(t)
	s.index.EnableRefresh(s.hot.contains)
	cold := siteCold{s}
	key := func(data []byte) offload.Key { return offload.Key(id(identity(data))) }
	shared := identity([]byte("shared"))
	if err := s.index.SetShared(shared, true); err != nil {
		t.Fatal(err)
	}
	keys := []offload.Key{
		key(all[0]), key([]byte("absent")), offload.Key(id(shared)),
		key(bytes.Repeat([]byte{170}, 3<<20)), key(all[0]),
	}
	before := f.data.reads.Load()
	hits, err := cold.ContainsMany(t.Context(), keys)
	if err != nil || !slices.Equal(hits, []bool{true, false, true, false, true}) {
		t.Fatal("mixed local, missing, shared, urgent and duplicate keys", hits, err)
	}
	for i, k := range keys {
		if ok, err := cold.Contains(t.Context(), k); err != nil || ok != hits[i] {
			t.Fatal("scalar and batched results differ", i, ok, err)
		}
	}
	if f.data.reads.Load() != before || s.index.PendingRefresh() != 0 {
		t.Fatal("metadata lookup performed data I/O or queued a refresh")
	}
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	if v, err := cold.ContainsMany(ctx, keys); !errors.Is(err, context.Canceled) || v != nil {
		t.Fatal("canceled batch returned confirmations", v, err)
	}
	if v, err := cold.ContainsMany(t.Context(), make([]offload.Key, offload.MaxBatchKeys+1)); err != offload.ErrInvalid || v != nil {
		t.Fatal("oversize lookup accepted", v, err)
	}
	if v, err := cold.ContainsMany(t.Context(), []offload.Key{keys[0], {Size: 1}}); err == nil || v != nil {
		t.Fatal("malformed digest accepted", v, err)
	}
	f.keys.readFail.Store(true)
	if v, err := cold.ContainsMany(t.Context(), keys[2:]); err == nil || v != nil {
		t.Fatal("returned partial confirmations after a device error", v, err)
	}
}

type recordingCold struct {
	siteCold
	windows []int
	before  func(int)
}

func (c *recordingCold) ContainsMany(ctx context.Context, keys []offload.Key) ([]bool, error) {
	c.windows = append(c.windows, len(keys))
	c.before(len(c.windows))
	return c.siteCold.ContainsMany(ctx, keys)
}

func TestOffloadConfirmWindows(t *testing.T) {
	for _, failAt := range []int{0, 3, 4} {
		f := newFixture(t)
		s := f.start(t, 860)
		c := &recordingCold{siteCold: siteCold{s}}
		// Lowering 860 bytes to 70% selects exactly 129 two-byte objects.
		for i := range 129 {
			storeBytes(t, s, []byte{1, byte(i)})
		}
		storeBytes(t, s, bytes.Repeat([]byte{2}, 602))
		wantBytes := int64(602)
		wantWindows := []int{128, 1, 128, 1}
		if failAt != 0 {
			// Stop probing at the first failure. Even a failure in the
			// last window must retain the first 128 confirmed objects.
			wantBytes = 860
			wantWindows = wantWindows[:failAt]
		}
		c.before = func(window int) { f.keys.readFail.Store(window == failAt) }
		n, err := s.hot.Offload(t.Context(), c)
		if n != 129 || !slices.Equal(c.windows, wantWindows) {
			t.Fatal("missing pre-transfer or confirmation window", n, c.windows, err)
		}
		if (err != nil) != (failAt != 0) || s.hot.Stats().Used != wantBytes {
			t.Fatal("incorrect retirement", failAt, s.hot.Stats(), err)
		}
		t.Logf("selected=%d fail-at-window=%d index windows=%v retained bytes=%d", n, failAt, c.windows, s.hot.Stats().Used)
	}
}
