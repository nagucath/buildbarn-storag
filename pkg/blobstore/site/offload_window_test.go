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
}

func (c *recordingCold) ContainsMany(ctx context.Context, keys []offload.Key) ([]bool, error) {
	c.windows = append(c.windows, len(keys))
	return c.siteCold.ContainsMany(ctx, keys)
}

func TestOffloadConfirmWindows(t *testing.T) {
	for _, fail := range []bool{false, true} {
		f := newFixture(t)
		s := f.start(t, 860)
		c := &recordingCold{siteCold: siteCold{s}}
		// Lowering 860 bytes to 70% selects exactly 129 two-byte objects.
		for i := range 129 {
			storeBytes(t, s, []byte{1, byte(i)})
		}
		storeBytes(t, s, bytes.Repeat([]byte{2}, 602))
		wantBytes := int64(602)
		if fail {
			wantBytes = 860
			checkpoint := s.hot.checkpoint
			s.hot.checkpoint = func() error {
				err := checkpoint()
				f.keys.readFail.Store(true)
				return err
			}
		}
		n, err := s.hot.Offload(t.Context(), c)
		if n != 129 || !slices.Equal(c.windows, []int{128, 1, 128, 1}) {
			t.Fatal("missing pre-transfer or confirmation window", n, c.windows, err)
		}
		if (err != nil) != fail || s.hot.Stats().Used != wantBytes {
			t.Fatal("incorrect retirement", fail, s.hot.Stats(), err)
		}
		t.Logf("selected=%d fail-after-checkpoint=%v index windows=%v retained bytes=%d", n, fail, c.windows, s.hot.Stats().Used)
	}
}
