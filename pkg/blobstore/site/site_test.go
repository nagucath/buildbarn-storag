package site

import (
	"bytes"
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	remote "github.com/bazelbuild/remote-apis/build/bazel/remote/execution/v2"
	"github.com/buildbarn/bb-storage/pkg/blobstore"
	"github.com/buildbarn/bb-storage/pkg/blobstore/buffer"
	"github.com/buildbarn/bb-storage/pkg/blobstore/local"
	"github.com/buildbarn/bb-storage/pkg/digest"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

type array map[int]local.LocationRecord

func (a array) Get(i int) (local.LocationRecord, error) {
	v, ok := a[i]
	if !ok {
		return v, local.ErrLocationRecordInvalid
	}
	return v, nil
}
func (a array) Put(i int, v local.LocationRecord) error { a[i] = v; return nil }

type disk struct {
	data             []byte
	started, release chan struct{}
}

func (d *disk) Get(_ local.Location) (local.LocationBlobGetter, bool) {
	return func(dd digest.Digest) buffer.Buffer { return raw(dd, d.data) }, false
}
func (d *disk) Put(size int64) (local.LocationBlobPutWriter, error) {
	return func(b buffer.Buffer) local.LocationBlobPutFinalizer {
		e := b.IntoWriter(io.Discard)
		if d.started != nil {
			close(d.started)
			<-d.release
		}
		return func() (local.Location, error) { return local.Location{BlockIndex: 5, SizeBytes: size}, e }
	}, nil
}

type fake struct {
	data       []byte
	corrupt    bool
	fail       bool
	gets, puts int
}

func (f *fake) get(ctx context.Context, d digest.Digest) (io.ReadCloser, error) {
	f.gets++
	if f.fail {
		return nil, status.Error(codes.Unavailable, "offline")
	}
	if f.corrupt {
		return io.NopCloser(bytes.NewReader(make([]byte, d.GetSizeBytes()))), nil
	}
	return io.NopCloser(bytes.NewReader(f.data)), nil
}
func (f *fake) put(ctx context.Context, d digest.Digest, b io.ReadCloser) error {
	defer b.Close()
	f.puts++
	if f.fail {
		return errors.New("offline")
	}
	data, e := io.ReadAll(b)
	f.data = data
	return e
}
func identity(data []byte) digest.Digest {
	return digest.MustNewDigest("project", remote.DigestFunction_SHA256, fmt.Sprintf("%x", sha256.Sum256(data)), int64(len(data)))
}
func raw(d digest.Digest, data []byte) buffer.Buffer {
	return buffer.NewCASBufferFromReader(d, io.NopCloser(bytes.NewReader(data)), buffer.UserProvided)
}
func base(a array, d *disk, n int) blobstore.BlobAccess {
	return local.NewFlatBlobAccess(local.NewHashingKeyLocationMap(a, n, 8, 12, 64, "cas"), d, digest.KeyWithoutInstance, &sync.RWMutex{}, "cas", nil)
}
func key(d digest.Digest) local.Key {
	return local.NewKeyFromString(d.GetKey(digest.KeyWithoutInstance))
}
func testStore(t *testing.T) (*store, *fake, *disk, digest.Digest) {
	t.Helper()
	data := []byte("shared input")
	d := identity(data)
	disco := &disk{data: data}
	f := &fake{}
	b := base(array{}, disco, 107)
	idx, err := local.NewSiteIndex(b)
	if err != nil {
		t.Fatal(err)
	}
	l, err := openLedger(filepath.Join(t.TempDir(), "state.db"), idx.SetShared)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = l.db.Close() })
	s := &store{BlobAccess: b, index: idx, cloud: f, book: l, heat: newHeat(time.Second)}
	if err = s.Put(t.Context(), d, raw(d, data)); err != nil {
		t.Fatal(err)
	}
	return s, f, disco, d
}
func TestCollisionAndLateRefresh(t *testing.T) {
	a := array{}
	disk := &disk{}
	b := base(a, disk, 7)
	idx, _ := local.NewSiteIndex(b)
	one := identity([]byte("one"))
	slot := func(d digest.Digest, i uint32) int {
		return int((&local.LocationRecordKey{Key: key(d), Attempt: i}).Hash(8) % 7)
	}
	var two digest.Digest
	for i := 0; i < 1000; i++ {
		two = identity([]byte(fmt.Sprint(i)))
		if slot(one, 0) == slot(two, 0) && slot(two, 0) != slot(two, 1) {
			break
		}
	}
	a[slot(one, 0)] = local.LocationRecord{RecordKey: local.LocationRecordKey{Key: key(one)}, Location: local.Location{BlockIndex: 3}}
	a[slot(two, 1)] = local.LocationRecord{RecordKey: local.LocationRecordKey{Key: key(two), Attempt: 1}, Location: local.Location{BlockIndex: 1}}
	if !idx.Local(one) || !idx.Local(two) {
		t.Fatal("invalid collision fixture")
	}
	disk.started = make(chan struct{})
	disk.release = make(chan struct{})
	done := make(chan error, 1)
	go func() { done <- b.Put(t.Context(), one, raw(one, []byte("one"))) }()
	<-disk.started
	if e := idx.SetShared(one, true); e != nil {
		t.Fatal(e)
	}
	close(disk.release)
	if e := <-done; e != nil {
		t.Fatal(e)
	}
	if idx.Local(one) || !idx.Local(two) || !idx.Shared(one) {
		t.Fatal("retirement damaged collision chain or refresh resurrected entry")
	}
}
func TestCommitReadRestart(t *testing.T) {
	s, f, disk, d := testStore(t)
	dir := t.TempDir()
	s.files, _ = cacheDir(dir, 40)
	ctx := t.Context()
	other := identity([]byte("unknown"))
	if m, e := s.FindMissing(ctx, digest.NewSetBuilder().Add(other).Add(d).Build()); e != nil || m.Length() != 1 || f.gets != 0 {
		t.Fatal(m, e)
	}
	if e := s.promote(ctx, d); e != nil {
		t.Fatal(e)
	}
	if s.index.Local(d) || !s.index.Shared(d) || f.gets != 1 || f.puts != 1 {
		t.Fatal("failed to move")
	}
	if e := s.Put(ctx, d, raw(d, disk.data)); e != nil || s.index.Local(d) {
		t.Fatal("duplicate write landed locally", e)
	}
	if got, e := s.Get(ctx, d).ToByteSlice(100); e != nil || !bytes.Equal(got, disk.data) || f.gets != 1 {
		t.Fatal("NVMe read", e)
	}
	s.files = nil
	if got, e := s.Get(ctx, d).ToByteSlice(100); e != nil || !bytes.Equal(got, disk.data) || f.gets != 2 || s.index.Local(d) {
		t.Fatal("cloud read refilled cold store", e)
	}
	if m, e := s.FindMissing(ctx, d.ToSingletonSet()); e != nil || !m.Empty() || f.gets != 2 {
		t.Fatal("unexpected cloud probe", m, e)
	}
	path := s.book.db.Path()
	if e := s.book.db.Close(); e != nil {
		t.Fatal(e)
	}
	recovered, err := local.NewSiteIndex(base(array{}, disk, 107))
	if err != nil {
		t.Fatal(err)
	}
	next, e := openLedger(path, recovered.SetShared)
	if e != nil {
		t.Fatal(e)
	}
	defer next.db.Close()
	if !recovered.Shared(d) {
		t.Fatal("ownership lost")
	}
	page, e := next.outgoing(0)
	if e != nil || len(page.Items) != 1 || page.Items[0] != id(d) {
		t.Fatal(page, e)
	}
}
func TestFailurePreservesColdShard(t *testing.T) {
	for _, failure := range []string{"upload", "hash", "commit", "peer"} {
		t.Run(failure, func(t *testing.T) {
			s, f, disk, d := testStore(t)
			s.files, _ = cacheDir(t.TempDir(), 32)
			f.fail = failure == "upload"
			f.corrupt = failure == "hash" || failure == "peer"
			if failure == "commit" {
				s.book.db.Close()
			}
			var e error
			if failure == "peer" {
				e = s.applyPeer(t.Context(), d)
			} else {
				e = s.promote(t.Context(), d)
			}
			if e == nil || !s.index.Local(d) || s.index.Shared(d) {
				t.Fatal("lost cold object", e)
			}
			if f.corrupt && s.files.open(d) != nil {
				t.Fatal("cached bad data")
			}
			if got, e := s.Get(t.Context(), d).ToByteSlice(50); e != nil || !bytes.Equal(got, disk.data) {
				t.Fatal("unreadable", e)
			}
		})
	}
}
func TestAdmission(t *testing.T) {
	s, f, _, d := testStore(t)
	for range 5 {
		s.Get(t.Context(), d).Discard()
		s.FindMissing(t.Context(), d.ToSingletonSet())
	}
	if f.gets != 0 || len(s.heat.reads) != 0 {
		t.Fatal("discarded or existence-only accesses generated heat")
	}
	now := time.Now()
	h := newHeat(time.Minute)
	for range 15 {
		h.seen(d, 1, false, now)
	}
	h.seen(d, 2, false, now.Add(time.Minute))
	if len(h.todo) != 0 {
		t.Fatal("counted retries")
	}
	h.seen(d, 2, false, now.Add(2*time.Minute))
	if len(h.todo) != 1 {
		t.Fatal("cross-project reuse not counted")
	}
	h = newHeat(time.Minute)
	for i := range 4 {
		h.seen(d, 1, false, now.Add(time.Duration(i)*time.Minute))
	}
	if len(h.todo) != 0 {
		t.Fatal("single-project burst qualified")
	}
	h.seen(d, 0, true, now.Add(5*time.Minute))
	if len(h.todo) != 1 {
		t.Fatal("peer reuse not recognized")
	}
}
func TestMetadataReplay(t *testing.T) {
	one, _, _, d := testStore(t)
	two, _, _, _ := testStore(t)
	if e := one.promote(t.Context(), d); e != nil {
		t.Fatal(e)
	}
	msg, e := one.book.outgoing(0)
	if e != nil {
		t.Fatal(e)
	}
	if err := two.receive(msg); err != nil {
		t.Fatal(err)
	}
	if err := two.receive(msg); err != nil {
		t.Fatal(err)
	}
	if !two.index.Local(d) || two.index.Shared(d) {
		t.Fatal("metadata deleted unverified local object")
	}
	if _, ok, err := two.book.pending(); !ok || err != nil {
		t.Fatal("missing import", err)
	}
	out, _ := two.book.outgoing(0)
	if out.Ack != 1 || len(out.Items) > 0 {
		t.Fatal(out)
	}
	if err := two.receive(delta{After: 2}); err == nil {
		t.Fatal("accepted discontinuous metadata")
	}
	request := httptest.NewRequest(http.MethodGet, "/v1/placement", nil)
	reply := httptest.NewRecorder()
	one.ServeHTTP(reply, request)
	if reply.Code != 404 {
		t.Fatal("unexpected data endpoint")
	}
	if _, e := readDelta(strings.NewReader(strings.Repeat(" ", 65537))); e == nil {
		t.Fatal("unbounded control message")
	}
}
func TestFileBound(t *testing.T) {
	c, _ := cacheDir(t.TempDir(), 5)
	for i := 0; i < 10; i++ {
		data := []byte(fmt.Sprintf("d%d", i))
		d := identity(data)
		f := c.begin(d, io.NopCloser(bytes.NewReader(data)))
		if i == 9 {
			f.Close()
			break
		}
		if e := buffer.NewCASBufferFromReader(d, f, buffer.BackendProvided(f.finish)).IntoWriter(io.Discard); e != nil {
			t.Fatal(e)
		}
		if c.used > 5 {
			t.Fatal("cache overflow")
		}
	}
	if len(c.pending) != 0 || len(c.items) > 2 {
		t.Fatal("unfinished file leak")
	}
}

func TestMemorySharesValidatedReads(t *testing.T) {
	s, f, disk, d := testStore(t)
	s.ram = newMemory(400)
	if err := s.promote(t.Context(), d); err != nil {
		t.Fatal(err)
	}
	if f.gets != 1 {
		t.Fatal("verification count")
	}
	for range 4 {
		if data, e := s.Get(t.Context(), d).ToByteSlice(100); e != nil || !bytes.Equal(data, disk.data) {
			t.Fatal(e)
		}
	}
	if f.gets != 1 {
		t.Fatal("repeat cloud read")
	}
	s.ram = newMemory(400)
	s.Get(t.Context(), d).Discard()
	if s.ram.reserved != 0 || len(s.ram.items) != 0 {
		t.Fatal("discarded read retained")
	}
	f.corrupt = true
	if _, e := s.Get(t.Context(), d).ToByteSlice(100); e == nil || len(s.ram.items) != 0 {
		t.Fatal("unverified read retained")
	}
	f.corrupt = false
	var wg sync.WaitGroup
	for range 16 {
		wg.Go(func() {
			data, e := s.Get(t.Context(), d).ToByteSlice(100)
			if e != nil || !bytes.Equal(data, disk.data) {
				t.Error("bad memory read", e)
			}
		})
	}
	wg.Wait()
	if f.gets != 4 || s.ram.reserved != 0 {
		t.Fatal("request coalescing failed", f.gets)
	}
}
func TestOneReservationPerObject(t *testing.T) {
	s, _, _, d := testStore(t)
	server := httptest.NewServer(s)
	defer server.Close()
	hf, _, _, _ := testStore(t)
	hf.link = &transport{client: server.Client(), url: server.URL + "/v1/placement"}
	result := make(chan bool, 2)
	for _, site := range []*store{s, hf} {
		go func() {
			won, e := site.reserve(t.Context(), newAdmission(d))
			if e != nil {
				t.Error(e)
			}
			result <- won
		}()
	}
	if <-result == <-result {
		t.Fatal("exactly one site should win")
	}
	if won, e := s.book.decide(newAdmission(d), time.Now().Add(130*time.Minute)); !won || e != nil {
		t.Fatal("stale claim", e)
	}
	if e := s.book.own(d, s.index.SetShared); e != nil {
		t.Fatal(e)
	}
	if won, e := hf.reserve(t.Context(), newAdmission(d)); won || e != nil {
		t.Fatal("already shared", e)
	}
}

func TestRemoteAdmissionFailureIsRetryable(t *testing.T) {
	primary, _, _, d := testStore(t)
	server := httptest.NewServer(primary)
	defer server.Close()
	hf, g, _, _ := testStore(t)
	hf.link = &transport{client: server.Client(), url: server.URL + "/v1/placement"}
	g.fail = true
	if e := hf.promote(t.Context(), d); e == nil || !hf.index.Local(d) {
		t.Fatal("expected local retention")
	}
	g.fail = false
	if e := hf.promote(t.Context(), d); e != nil || !hf.index.Shared(d) || g.puts != 2 {
		t.Fatal("failed lease blocked retry", e)
	}
	if ok, e := primary.reserve(t.Context(), newAdmission(d)); ok || e != nil {
		t.Fatal("released before announcement", e)
	}
}
func TestStaleReleaseDoesNotRevokeCurrentAdmission(t *testing.T) {
	s, _, _, d := testStore(t)
	start := time.Now()
	later := start.Add(130 * time.Minute)
	a := newAdmission(d)
	if ok, e := s.book.decide(a, start); !ok || e != nil {
		t.Fatal(e)
	}
	if ok, e := s.book.decide(newAdmission(d), later); !ok || e != nil {
		t.Fatal(e)
	}
	a.Release = true
	if ok, e := s.book.decide(a, later); !ok || e != nil {
		t.Fatal(e)
	}
	if ok, e := s.book.decide(newAdmission(d), later); ok || e != nil {
		t.Fatal("old release affected new lease")
	}
}
