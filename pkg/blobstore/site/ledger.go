package site

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"log"
	"sync"
	"time"

	remote "github.com/bazelbuild/remote-apis/build/bazel/remote/execution/v2"
	"github.com/buildbarn/bb-storage/pkg/blobstore/buffer"
	"github.com/buildbarn/bb-storage/pkg/digest"
	bolt "go.etcd.io/bbolt"
)

var (
	objects   = []byte("objects")
	journal   = []byte("shared")
	state     = []byte("state")
	incoming  = []byte("incoming")
	watermark = []byte("received")
	sha256fn  = digest.MustNewFunction("", remote.DigestFunction_SHA256)
)

const pageSize = 128

type item struct {
	Hash string
	Size int64
}

func id(d digest.Digest) item { return item{d.GetHashString(), d.GetSizeBytes()} }
func (i item) digest() (digest.Digest, error) {
	if i.Size <= 0 || i.Size > 5<<30 {
		return digest.BadDigest, errors.New("invalid item size")
	}
	return sha256fn.NewDigest(i.Hash, i.Size)
}
func number(n uint64) []byte { return binary.BigEndian.AppendUint64(nil, n) }
func count(b []byte) uint64 {
	if len(b) != 8 {
		return 0
	}
	return binary.BigEndian.Uint64(b)
}
func encode(d digest.Digest) []byte {
	return append(d.GetHashBytes(), number(uint64(d.GetSizeBytes()))...)
}
func decode(b []byte) (digest.Digest, error) {
	if len(b) != 40 {
		return digest.BadDigest, errors.New("invalid journal entry")
	}
	return (item{fmt.Sprintf("%x", b[:32]), int64(count(b[32:]))}).digest()
}

type ledger struct {
	db *bolt.DB
	mu sync.Mutex
}

func openLedger(path string, apply func(digest.Digest, bool) error) (*ledger, error) {
	db, err := bolt.Open(path, 0600, &bolt.Options{Timeout: time.Second})
	if err != nil {
		return nil, err
	}
	if err = db.Update(func(t *bolt.Tx) error {
		for _, b := range [][]byte{objects, journal, state, incoming} {
			if _, err := t.CreateBucketIfNotExists(b); err != nil {
				return err
			}
		}
		// Upgrade v1 once. Include previously imported names in the journal so
		// either site can recover a lost metadata database from its peer.
		if err := bootstrapCatalog(t); err != nil {
			return err
		}
		return t.Bucket(objects).ForEach(func(k, v []byte) error {
			d, err := decode(k)
			if err != nil {
				return err
			}
			return apply(d, true)
		})
	}); err != nil {
		db.Close()
		return nil, err
	}
	return &ledger{db: db}, nil
}

func bootstrapCatalog(tx *bolt.Tx) error {
	b := tx.Bucket(state)
	key := []byte("bidirectional-journal")
	if b.Get(key) != nil {
		return nil
	}
	// V1 appended only local promotions. Build a transient set to avoid
	// emitting duplicates for those. No local CAS or S3 scans are required.
	log := tx.Bucket(journal)
	known := map[string]bool{}
	if err := log.ForEach(func(_, v []byte) error { known[string(v)] = true; return nil }); err != nil {
		return err
	}
	if err := tx.Bucket(objects).ForEach(func(k, _ []byte) error {
		if known[string(k)] {
			return nil
		}
		seq, e := log.NextSequence()
		if e != nil {
			return e
		}
		return log.Put(number(seq), k)
	}); err != nil {
		return err
	}
	return b.Put(key, number(1))
}

func (l *ledger) own(d digest.Digest, apply func(digest.Digest, bool) error) error {
	l.mu.Lock()
	defer l.mu.Unlock()
	key := encode(d)
	// A committed ownership decision is replayed on every restart. The
	// block index is not touched until bbolt has durably committed.
	if err := l.db.Update(func(t *bolt.Tx) error {
		if b := t.Bucket(claims); b != nil {
			if e := b.Delete(key); e != nil {
				return e
			}
		}
		if err := t.Bucket(incoming).Delete(key); err != nil {
			return err
		}
		index := t.Bucket(objects)
		if index.Get(key) != nil {
			return nil
		}
		// Re-advertise an adopted name only once. The index check above
		// makes the round trip idempotent.
		log := t.Bucket(journal)
		seq, e := log.NextSequence()
		if e != nil {
			return e
		}
		if e := log.Put(number(seq), key); e != nil {
			return e
		}
		return index.Put(key, number(uint64(time.Now().Unix())))
	}); err != nil {
		return err
	}
	return apply(d, true)
}

func (l *ledger) forget(d digest.Digest, apply func(digest.Digest, bool) error) error {
	l.mu.Lock()
	defer l.mu.Unlock()
	if err := l.db.Update(func(t *bolt.Tx) error { return t.Bucket(objects).Delete(encode(d)) }); err != nil {
		return err
	}
	return apply(d, false)
}

type delta struct {
	After        uint64
	Items, Hints []item
	Ack          uint64
	// Optional for compatibility during a rolling upgrade.
	Head     *uint64
	Previous []byte
}

func (l *ledger) outgoing(after uint64) (delta, error) {
	var out delta
	err := l.db.View(func(t *bolt.Tx) error {
		out.Ack = count(t.Bucket(state).Get(watermark))
		log := t.Bucket(journal)
		head := log.Sequence()
		out.Head = &head
		if after > head {
			after = 0
		}
		out.After = after
		if after != 0 {
			out.Previous = append([]byte(nil), log.Get(number(after))...)
		}
		c := log.Cursor()
		for k, v := c.Seek(number(after + 1)); k != nil && len(out.Items) < pageSize; k, v = c.Next() {
			d, e := decode(v)
			if e != nil {
				return e
			}
			out.Items = append(out.Items, id(d))
		}
		return nil
	})
	return out, err
}

var previous = []byte("received-previous")

// The control link can queue immutable names only. Rewind only the
// receive cursor on a gap or a restored peer, never the object index.
func (l *ledger) accept(in delta) error {
	n := uint64(len(in.Items))
	if n > pageSize || in.After+n < in.After || in.Head != nil && (in.After+n > *in.Head || in.After > 0 && len(in.Previous) != 40) {
		return errors.New("invalid metadata page")
	}
	for _, it := range in.Items {
		if _, e := it.digest(); e != nil {
			return e
		}
	}
	apply := func(t *bolt.Tx) error {
		b := t.Bucket(state)
		hi := count(b.Get(watermark))
		if in.Head == nil {
			if in.After > hi {
				return errors.New("missing metadata page")
			}
			if in.Ack > t.Bucket(journal).Sequence() {
				return errors.New("invalid acknowledgement")
			}
		} else {
			// A peer may have been restored at the same sequence with a
			// different tail. Require a replay in that case as well.
			if hi > *in.Head || hi == in.After && hi != 0 && !bytes.Equal(in.Previous, b.Get(previous)) {
				if !t.Writable() {
					return bolt.ErrTxNotWritable
				}
				if e := b.Delete(previous); e != nil {
					return e
				}
				if e := b.Delete(watermark); e != nil {
					return e
				}
				hi = 0
			}
			if in.After > hi {
				return nil
			} // Reply with hi so the sender retries there.
		}
		for i, it := range in.Items {
			if in.After+uint64(i) < hi {
				continue
			}
			d, _ := it.digest()
			k := encode(d)
			if t.Bucket(objects).Get(k) == nil && t.Bucket(incoming).Get(k) == nil {
				if e := t.Bucket(incoming).Put(k, number(0)); e != nil {
					return e
				}
			}
			if i == len(in.Items)-1 {
				if e := b.Put(previous, k); e != nil {
					return e
				}
				return b.Put(watermark, number(in.After+n))
			}
		}
		return nil
	}
	// No write transaction or fsync for routine empty heartbeats.
	if n == 0 {
		if err := l.db.View(apply); !errors.Is(err, bolt.ErrTxNotWritable) {
			return err
		}
	}
	return l.db.Update(apply)
}
func (l *ledger) pending() (digest.Digest, bool, error) {
	var d digest.Digest
	var found bool
	e := l.db.View(func(t *bolt.Tx) error {
		c := t.Bucket(incoming).Cursor()
		now := uint64(time.Now().Unix())
		for k, v := c.First(); k != nil; k, v = c.Next() {
			if count(v) > now {
				continue
			}
			var e error
			d, e = decode(k)
			found = e == nil
			return e
		}
		return nil
	})
	return d, found, e
}
func (l *ledger) backoff(d digest.Digest) error {
	return l.db.Update(func(tx *bolt.Tx) error {
		b := tx.Bucket(incoming)
		if b.Get(encode(d)) == nil {
			return nil
		}
		return b.Put(encode(d), number(uint64(time.Now().Add(time.Minute).Unix())))
	})
}
func (s *store) verify(ctx context.Context, d digest.Digest) error {
	r, e := s.cloud.get(ctx, d)
	if e != nil {
		return e
	}
	var mem *capture
	if s.ram != nil {
		cached, claim := s.ram.lookup(ctx, d)
		if cached != nil {
			cached.Discard()
		} else if claim != nil {
			mem = claim
			mem.ReadCloser = r
			r = mem
		}
	}
	f := s.files.begin(d, r)
	b := buffer.NewCASBufferFromReader(d, f, buffer.BackendProvided(func(ok bool) { f.finish(ok); mem.finish(ok) }))
	return b.IntoWriter(io.Discard)
}
func (s *store) promote(ctx context.Context, d digest.Digest) error {
	if s.index.Shared(d) {
		return nil
	}
	a := newAdmission(d)
	granted, e := s.reserve(ctx, a)
	if e != nil {
		return e
	}
	if !granted {
		events.WithLabelValues("promotion_coalesced").Inc()
		return nil
	}
	committed := false
	defer func() {
		if committed {
			return
		}
		retry, cancel := context.WithTimeout(context.WithoutCancel(ctx), 3*time.Second)
		defer cancel()
		a.Release = true
		if _, err := s.reserve(retry, a); err != nil {
			events.WithLabelValues("release_error").Inc()
		}
	}()
	// Pass the local CAS stream to S3, never through another cache worker.
	b := s.hotRead(ctx, d, false)
	if b == nil {
		b = s.BlobAccess.Get(ctx, d)
	}
	if _, e := b.GetSizeBytes(); e != nil {
		b.Discard()
		return e
	}
	if err := s.cloud.put(ctx, d, b.ToReader()); err != nil {
		return err
	}
	if e := s.verify(ctx, d); e != nil {
		return e
	}
	if e := s.book.own(d, s.index.SetShared); e != nil {
		return e
	}
	committed = true
	events.WithLabelValues("promoted").Inc()
	return nil
}
func (s *store) applyPeer(ctx context.Context, d digest.Digest) error {
	// A foreign publication is already verified at origin. When we have
	// data to retire, verify from this site's S3 gateway too. Local writes
	// racing the metadata adoption are serialized by the block index.
	if s.index.Shared(d) {
		return s.book.own(d, s.index.SetShared)
	}
	if s.hot.contains(d) || s.index.Local(d) {
		if err := s.verify(ctx, d); err != nil {
			return err
		}
	}
	if e := s.book.own(d, s.index.SetShared); e != nil {
		return e
	}
	events.WithLabelValues("peer_shared").Inc()
	return nil
}
func (s *store) importLoop(ctx context.Context) {
	timer := time.NewTimer(0)
	defer timer.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-timer.C:
		}
		d, ok, e := s.book.pending()
		if e == nil && ok {
			if e = s.applyPeer(ctx, d); e != nil {
				if err := s.book.backoff(d); err != nil {
					log.Print("site metadata retry: ", err)
				}
			}
		}
		if e != nil && ctx.Err() == nil {
			events.WithLabelValues("peer_apply_error").Inc()
			log.Print("site metadata: ", e)
		}
		if ok && e == nil {
			timer.Reset(time.Millisecond)
		} else {
			timer.Reset(2 * time.Second)
		}
	}
}
