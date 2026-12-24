package site

import (
	"bytes"
	"context"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	remote "github.com/bazelbuild/remote-apis/build/bazel/remote/execution/v2"
	"github.com/buildbarn/bb-storage/pkg/blobstore"
	"github.com/buildbarn/bb-storage/pkg/blobstore/buffer"
	"github.com/buildbarn/bb-storage/pkg/blobstore/grpcservers"
	"github.com/buildbarn/bb-storage/pkg/digest"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
)

type limitedStore struct {
	blobstore.BlobAccess
	active, max, calls atomic.Int32
}

func (s *limitedStore) Get(ctx context.Context, d digest.Digest) buffer.Buffer {
	s.calls.Add(1)
	a := s.active.Add(1)
	defer s.active.Add(-1)
	for m := s.max.Load(); a > m; m = s.max.Load() {
		if s.max.CompareAndSwap(m, a) {
			break
		}
	}
	time.Sleep(time.Millisecond)
	return s.BlobAccess.Get(ctx, d)
}

func TestBatchReadAdmission(t *testing.T) {
	t.Setenv("BUILDBARN_SITE_BATCH_FRONTEND", "1")
	f := newFixture(t)
	s := f.start(t, 1<<20)
	bounded := &limitedStore{BlobAccess: s}
	server := grpcservers.NewContentAddressableStorageServer(bounded, 4096)
	req := &remote.BatchReadBlobsRequest{InstanceName: "project", DigestFunction: remote.DigestFunction_SHA256}
	for i := range 32 {
		b := bytes.Repeat([]byte{byte(i)}, 128)
		if i%4 != 1 {
			storeBytes(t, s, b)
		}
		req.Digests = append(req.Digests, identity(b).GetProto())
	}
	var g sync.WaitGroup
	for range 4 {
		g.Go(func() {
			r, err := server.BatchReadBlobs(t.Context(), req)
			if err != nil || len(r.Responses) != 32 {
				t.Errorf("read %v", err)
				return
			}
			for i, item := range r.Responses {
				want := codes.OK
				if i%4 == 1 {
					want = codes.NotFound
				}
				if !proto.Equal(item.Digest, req.Digests[i]) || codes.Code(item.Status.GetCode()) != want ||
					(want == codes.OK && !bytes.Equal(item.Data, bytes.Repeat([]byte{byte(i)}, 128))) {
					t.Errorf("response %d: %v", i, item.Status)
				}
			}
		})
	}
	g.Wait()
	if n := bounded.max.Load(); n > 8 || n < 2 {
		t.Fatal("wrong peak", n)
	}
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	if _, err := server.BatchReadBlobs(ctx, req); status.Code(err) != codes.Canceled {
		t.Fatal(err)
	}
	req.Digests = append(req.Digests, req.Digests[0])
	if _, err := server.BatchReadBlobs(t.Context(), req); status.Code(err) != codes.InvalidArgument {
		t.Fatal("oversize", err)
	}
	if bounded.calls.Load() != 128 || bounded.active.Load() != 0 {
		t.Fatal("unexpected upstream reads")
	}
	resp, err := server.BatchUpdateBlobs(t.Context(), &remote.BatchUpdateBlobsRequest{DigestFunction: remote.DigestFunction_SHA256, Requests: []*remote.BatchUpdateBlobsRequest_Request{nil}})
	if err != nil || len(resp.Responses) != 1 || codes.Code(resp.Responses[0].Status.GetCode()) != codes.InvalidArgument {
		t.Fatal("nil digest", err)
	}
}
