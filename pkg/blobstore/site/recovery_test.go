package site

import (
	"bytes"
	"context"
	"fmt"
	"github.com/buildbarn/bb-storage/pkg/blobstore/buffer"
	"github.com/buildbarn/bb-storage/pkg/digest"
	bolt "go.etcd.io/bbolt"
	"io"
	"net/http/httptest"
	"os"
	"path/filepath"
	"sync"
	"testing"
)

func TestPeerRestartReplaysBothDirections(t *testing.T) {
	for _, lost := range []string{"client", "server"} {
		t.Run(lost, func(t *testing.T) {
			one, _, _, d := testStore(t)
			two, _, _, _ := testStore(t)
			e := identity([]byte("from-second-site"))
			for s, k := range map[*store]digest.Digest{one: d, two: e} {
				if err := s.book.own(k, s.index.SetShared); err != nil {
					t.Fatal(err)
				}
			}
			syncPeers := func() {
				server := httptest.NewServer(one)
				defer server.Close()
				link := &transport{client: server.Client(), url: server.URL + "/v1/placement"}
				for range 6 {
					if err := two.exchange(t.Context(), link); err != nil {
						t.Fatal(err)
					}
					for _, s := range []*store{one, two} {
						for {
							next, ok, err := s.book.pending()
							if err != nil {
								t.Fatal(err)
							}
							if !ok {
								break
							}
							if err := s.book.own(next, s.index.SetShared); err != nil {
								t.Fatal(err)
							}
						}
					}
				}
				for _, s := range []*store{one, two} {
					if !s.index.Shared(d) || !s.index.Shared(e) {
						t.Fatal("lost shared catalog")
					}
					log, err := s.book.outgoing(0)
					if err != nil || len(log.Items) != 2 || log.Ack != 2 {
						t.Fatal("catalog did not converge", log, err)
					}
				}
			}
			syncPeers()
			if lost == "server" {
				one, _, _, _ = testStore(t)
			} else {
				two, _, _, _ = testStore(t)
			}
			syncPeers()
		})
	}
}

func TestJournalUpgradeOnce(t *testing.T) {
	s, _, _, d := testStore(t)
	if err := s.book.db.Update(func(tx *bolt.Tx) error {
		if err := tx.Bucket(state).Delete([]byte("bidirectional-journal")); err != nil {
			return err
		}
		return tx.Bucket(objects).Put(encode(d), number(1))
	}); err != nil {
		t.Fatal(err)
	}
	path := s.book.db.Path()
	s.book.db.Close()
	for range 2 {
		l, err := openLedger(path, s.index.SetShared)
		if err != nil {
			t.Fatal(err)
		}
		out, err := l.outgoing(0)
		l.db.Close()
		if err != nil || len(out.Items) != 1 || out.Items[0] != id(d) {
			t.Fatal(out, err)
		}
	}
}

func TestMemoryBoundIncludesInflight(t *testing.T) {
	m := newMemory(16)
	for i := 0; i < 20; i++ {
		data := []byte(fmt.Sprintf("%04d", i))
		d := identity(data)
		_, claim := m.lookup(t.Context(), d)
		if claim == nil || m.used+m.reserved > 16 || m.reserved > 4 {
			t.Fatal("unbounded RAM")
		}
		if _, other := m.lookup(t.Context(), identity([]byte("else"))); other != nil {
			t.Fatal("concurrent captures exceeded reservation")
		}
		ctx, cancel := context.WithCancel(t.Context())
		cancel()
		aborted, _ := m.lookup(ctx, d)
		if _, err := aborted.GetSizeBytes(); err == nil {
			t.Fatal("failed to cancel duplicate request")
		}
		aborted.Discard()
		claim.ReadCloser = io.NopCloser(bytes.NewReader(data))
		if err := buffer.NewCASBufferFromReader(d, claim, buffer.BackendProvided(claim.finish)).IntoWriter(io.Discard); err != nil {
			t.Fatal(err)
		}
		if m.used > 16 || m.reserved != 0 {
			t.Fatal("reservation leak")
		}
	}
}

func TestLocalReadCallback(t *testing.T) {
	for _, mode := range []string{"valid", "discard", "corrupt"} {
		data := []byte("observed")
		d := identity(data)
		if mode == "corrupt" {
			data[0]++
		}
		var original, extra []bool
		b := buffer.NewCASBufferFromReader(d, io.NopCloser(bytes.NewReader(data)), buffer.BackendProvided(func(ok bool) { original = append(original, ok) }))
		b = buffer.ObserveCASRead(d, b, func(ok bool) { extra = append(extra, ok) })
		if mode == "discard" {
			b.Discard()
			if len(original)+len(extra) != 0 {
				t.Fatal("discard was counted")
			}
		} else {
			err := b.IntoWriter(io.Discard)
			if (err == nil) != (mode == "valid") || len(original) != 1 || len(extra) != 1 || original[0] != extra[0] || extra[0] != (err == nil) {
				t.Fatal(mode, original, extra, err)
			}
		}
	}
}

func TestNVMeSingleFillAndRecovery(t *testing.T) {
	s, backend, local, d := testStore(t)
	if err := s.promote(t.Context(), d); err != nil {
		t.Fatal(err)
	}
	dir := t.TempDir()
	var err error
	s.files, err = cacheDir(dir, 256)
	if err != nil {
		t.Fatal(err)
	}
	check := func() {
		data, err := s.Get(t.Context(), d).ToByteSlice(100)
		if err != nil || !bytes.Equal(data, local.data) {
			t.Error("read", err)
		}
	}
	first := s.Get(t.Context(), d)
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	if _, err := s.Get(ctx, d).ToByteSlice(100); err == nil {
		t.Fatal("ignored cancellation")
	}
	first.Discard()
	if len(s.files.pending) != 0 || s.files.used != 0 {
		t.Fatal("abandoned fill leaked")
	}
	backend.fail = true
	if _, err := s.Get(t.Context(), d).ToByteSlice(100); err == nil {
		t.Fatal("offline S3")
	}
	if len(s.files.pending) != 0 || s.files.used != 0 {
		t.Fatal("failed fill leaked")
	}
	backend.fail = false
	before := backend.gets
	var group sync.WaitGroup
	for range 24 {
		group.Go(check)
	}
	group.Wait()
	if backend.gets != before+1 {
		t.Fatal("concurrent refetch", backend.gets-before)
	}
	for _, size := range []int{int(d.GetSizeBytes()), 1} {
		if err := os.WriteFile(filepath.Join(dir, d.GetHashString()), make([]byte, size), 0600); err != nil {
			t.Fatal(err)
		}
		before = backend.gets
		check()
		check()
		if backend.gets != before+1 || s.index.Local(d) {
			t.Fatal("failed repair", size)
		}
	}
}
