package grpcservers

import (
	"bytes"
	"context"
	"io"
	"os"
	"sync"

	remoteexecution "github.com/bazelbuild/remote-apis/build/bazel/remote/execution/v2"
	"github.com/buildbarn/bb-storage/pkg/blobstore"
	"github.com/buildbarn/bb-storage/pkg/blobstore/buffer"
	"github.com/buildbarn/bb-storage/pkg/digest"
	"github.com/buildbarn/bb-storage/pkg/util"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

type contentAddressableStorageServer struct {
	contentAddressableStorage blobstore.BlobAccess
	maximumMessageSizeBytes   int64
	siteBatch                 bool
	reads, writes             chan struct{}
}

// NewContentAddressableStorageServer creates a GRPC service for serving
// the contents of a Bazel Content Addressable Storage (CAS) to Bazel.
func NewContentAddressableStorageServer(contentAddressableStorage blobstore.BlobAccess, maximumMessageSizeBytes int64) remoteexecution.ContentAddressableStorageServer {
	s := &contentAddressableStorageServer{
		contentAddressableStorage: contentAddressableStorage,
		maximumMessageSizeBytes:   maximumMessageSizeBytes,
		siteBatch:                 os.Getenv("BUILDBARN_SITE_BATCH_PUT") == "1",
	}
	if s.siteBatch || os.Getenv("BUILDBARN_SITE_BATCH_FRONTEND") == "1" {
		s.reads = make(chan struct{}, 8)
		s.writes = make(chan struct{}, 32)
	}
	return s
}

// Share admission across requests to this server. Acquire a permit before
// creating a goroutine. Independent slots preserve item order and status.
func runBatch(ctx context.Context, gate chan struct{}, n int, call func(int)) error {
	if gate == nil {
		for i := range n {
			call(i)
		}
		return nil
	}
	var wg sync.WaitGroup
	defer wg.Wait()
	for i := range n {
		if err := ctx.Err(); err != nil {
			return status.FromContextError(err).Err()
		}
		select {
		case <-ctx.Done():
			return status.FromContextError(ctx.Err()).Err()
		case gate <- struct{}{}:
		}
		wg.Go(func() { defer func() { <-gate }(); call(i) })
	}
	return nil
}

func (s *contentAddressableStorageServer) FindMissingBlobs(ctx context.Context, in *remoteexecution.FindMissingBlobsRequest) (*remoteexecution.FindMissingBlobsResponse, error) {
	if len(in.GetBlobDigests()) == 0 {
		return &remoteexecution.FindMissingBlobsResponse{}, nil
	}
	instanceName, err := digest.NewInstanceName(in.InstanceName)
	if err != nil {
		return nil, util.StatusWrapf(err, "Invalid instance name %#v", in.InstanceName)
	}
	digestFunction, err := instanceName.GetDigestFunction(in.DigestFunction, len(in.BlobDigests[0].GetHash()))
	if err != nil {
		return nil, err
	}

	inDigests := digest.NewSetBuilder()
	for _, partialDigest := range in.BlobDigests {
		digest, err := digestFunction.NewDigestFromProto(partialDigest)
		if err != nil {
			return nil, err
		}
		inDigests.Add(digest)
	}
	outDigests, err := s.contentAddressableStorage.FindMissing(ctx, inDigests.Build())
	if err != nil {
		return nil, err
	}
	partialDigests := make([]*remoteexecution.Digest, 0, outDigests.Length())
	for _, outDigest := range outDigests.Items() {
		partialDigests = append(partialDigests, outDigest.GetProto())
	}
	return &remoteexecution.FindMissingBlobsResponse{
		MissingBlobDigests: partialDigests,
	}, nil
}

func (s *contentAddressableStorageServer) BatchReadBlobs(ctx context.Context, in *remoteexecution.BatchReadBlobsRequest) (*remoteexecution.BatchReadBlobsResponse, error) {
	if len(in.GetDigests()) == 0 {
		return &remoteexecution.BatchReadBlobsResponse{}, nil
	}
	instanceName, err := digest.NewInstanceName(in.InstanceName)
	if err != nil {
		return nil, util.StatusWrapf(err, "Invalid instance name %#v", in.InstanceName)
	}
	digestFunction, err := instanceName.GetDigestFunction(in.DigestFunction, len(in.Digests[0].GetHash()))
	if err != nil {
		return nil, err
	}

	bytesRemaining := s.maximumMessageSizeBytes
	digests := make([]digest.Digest, 0, len(in.Digests))
	for _, reqDigest := range in.Digests {
		digest, err := digestFunction.NewDigestFromProto(reqDigest)
		if err != nil {
			return nil, err
		}
		sizeBytes := digest.GetSizeBytes()
		if sizeBytes > bytesRemaining {
			return nil, status.Errorf(
				codes.InvalidArgument,
				"Attempted to read a total of at least %d bytes, while a maximum of %d bytes is permitted",
				uint64(s.maximumMessageSizeBytes-bytesRemaining)+uint64(sizeBytes),
				s.maximumMessageSizeBytes)
		}
		bytesRemaining -= sizeBytes
		digests = append(digests, digest)
	}

	response := &remoteexecution.BatchReadBlobsResponse{
		Responses: make([]*remoteexecution.BatchReadBlobsResponse_Response, len(in.Digests)),
	}
	if err := runBatch(ctx, s.reads, len(digests), func(i int) {
		data, err := s.contentAddressableStorage.Get(
			ctx,
			digests[i]).ToByteSlice(int(digests[i].GetSizeBytes()))
		response.Responses[i] = &remoteexecution.BatchReadBlobsResponse_Response{
			Digest: in.Digests[i],
			Data:   data,
			Status: status.Convert(err).Proto(),
		}
	}); err != nil {
		return nil, err
	}
	return response, nil
}

func (s *contentAddressableStorageServer) BatchUpdateBlobs(ctx context.Context, in *remoteexecution.BatchUpdateBlobsRequest) (*remoteexecution.BatchUpdateBlobsResponse, error) {
	if len(in.GetRequests()) == 0 {
		return &remoteexecution.BatchUpdateBlobsResponse{}, nil
	}
	instanceName, err := digest.NewInstanceName(in.InstanceName)
	if err != nil {
		return nil, util.StatusWrapf(err, "Invalid instance name %#v", in.InstanceName)
	}
	digestFunction, err := instanceName.GetDigestFunction(in.DigestFunction, len(in.Requests[0].GetDigest().GetHash()))
	if err != nil {
		return nil, err
	}

	response := &remoteexecution.BatchUpdateBlobsResponse{
		Responses: make([]*remoteexecution.BatchUpdateBlobsResponse_Response, len(in.Requests)),
	}
	put := func(i int) {
		request := in.Requests[i]
		d, err := digestFunction.NewDigestFromProto(request.GetDigest())
		if err == nil {
			var b buffer.Buffer
			if s.siteBatch {
				// Defer verification to the receiving pool. This also validates
				// duplicate uploads without hashing admitted objects twice.
				b = buffer.NewCASBufferFromReader(d, io.NopCloser(bytes.NewReader(request.Data)), buffer.UserProvided)
			} else {
				b = buffer.NewCASBufferFromByteSlice(d, request.Data, buffer.UserProvided)
			}
			if s.writes != nil && !s.siteBatch {
				// A forwarding frontend must reject damaged data before
				// opening an upstream ByteStream, including duplicate PUTs.
				_, err = b.GetSizeBytes()
			}
			if err == nil {
				err = s.contentAddressableStorage.Put(ctx, d, b)
			} else {
				b.Discard()
			}
		}
		response.Responses[i] = &remoteexecution.BatchUpdateBlobsResponse_Response{
			Digest: request.GetDigest(),
			Status: status.Convert(err).Proto(),
		}
	}
	if err := runBatch(ctx, s.writes, len(in.Requests), put); err != nil {
		return nil, err
	}
	return response, nil
}

func (contentAddressableStorageServer) GetTree(in *remoteexecution.GetTreeRequest, stream remoteexecution.ContentAddressableStorage_GetTreeServer) error {
	return status.Error(codes.Unimplemented, "This service does not support downloading directory trees")
}

func (contentAddressableStorageServer) SpliceBlob(ctx context.Context, in *remoteexecution.SpliceBlobRequest) (*remoteexecution.SpliceBlobResponse, error) {
	return nil, status.Error(codes.Unimplemented, "This service does not support splicing blobs")
}

func (contentAddressableStorageServer) SplitBlob(ctx context.Context, in *remoteexecution.SplitBlobRequest) (*remoteexecution.SplitBlobResponse, error) {
	return nil, status.Error(codes.Unimplemented, "This service does not support splitting blobs")
}
