package local

import (
	"github.com/buildbarn/bb-storage/pkg/digest"
	"testing"
)

func TestBoundedRefresh(t *testing.T) {
	s := new(SiteIndex)
	s.EnableRefresh(nil)
	q := s.queue
	m := &OldCurrentNewLocationBlobMap{blockSizeBytes: 8 << 20, desiredOldBlocksCount: 16, oldBlocks: make([]oldBlockState, 16)}
	d := digest.MustNewDigest("a", 1, "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef", 1)
	loc := Location{BlockIndex: 12, SizeBytes: 1}
	if !q.remember(m, d, Key{1}, loc) || q.active || len(q.take()) > 0 {
		t.Fatal("eager distant hit")
	}
	q.size = refreshKeys - 1
	if !q.remember(m, d, Key{2}, loc) || !q.active || q.size != refreshKeys {
		t.Fatal("no pressure wake")
	}
	if q.remember(m, d, Key{3}, loc) || !q.remember(m, d, Key{2}, loc) {
		t.Fatal("overflow or duplicate")
	}
	batch := q.take()
	if len(batch) != 2 || batch[0].digest.GetInstanceName().String() != "" {
		t.Fatal("bad batch", batch)
	}
	if !q.remember(m, d, Key{1}, loc) || q.size != refreshKeys {
		t.Fatal("lost in-flight deduplication")
	}
	q.finish(batch)
	if len(q.byBlock) != 0 || q.size != refreshKeys-2 {
		t.Fatal("leaked entries")
	}
}
