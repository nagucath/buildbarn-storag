package buffer

import (
	"io"

	"github.com/buildbarn/bb-storage/pkg/digest"
	"google.golang.org/grpc/codes"
)

// ObserveCASRead adds a completion callback without hashing a local CAS
// stream twice. Preserve the storage source's corruption callback. Uncommon
// buffers (cached validation, refreshes and clones) need an explicit check
// so a Discard or a partial read never counts as a completed transfer.
func ObserveCASRead(d digest.Digest, b Buffer, done DataIntegrityCallback) Buffer {
	return ReplayCASRead(d, b, nil, done)
}

// ReplayCASRead places an optional local fill inside the protocol validator.
// Preserve backend integrity notifications even when local staging is skipped.
func ReplayCASRead(d digest.Digest, b Buffer, stage func(io.ReadCloser) (io.ReadCloser, func(bool)), done DataIntegrityCallback) Buffer {
	var src io.ReadCloser
	origin := BackendProvided(nil)
	if stream, ok := b.(*casReaderBuffer); ok && stream.digest == d {
		src, origin = stream.r, stream.source
	} else {
		src = b.ToReader()
	}
	var finish func(bool)
	if stage != nil {
		src, finish = stage(src)
	}
	original := origin.dataIntegrityCallback
	origin.dataIntegrityCallback = func(valid bool) {
		if finish != nil {
			finish(valid)
		}
		if original != nil {
			original(valid)
		}
		done(valid)
	}
	return NewCASBufferFromReader(d, src, origin)
}

// VerifyCASUpload transfers the raw client stream only to a receiver that
// verifies this exact digest through EOF. Other sources retain their repair
// callbacks and normal validation. The receiver borrows the stream.
func VerifyCASUpload(d digest.Digest, b Buffer, receive func(io.Reader) error) error {
	var r io.ReadCloser
	switch stream := b.(type) {
	case *casReaderBuffer:
		if stream.digest == d && stream.source.errorCode == codes.InvalidArgument {
			r = stream.r
		}
	case *casChunkReaderBuffer:
		if stream.digest == d && stream.source.errorCode == codes.InvalidArgument {
			r = stream.toUnvalidatedReader(0)
		}
	}
	if r == nil {
		r = b.ToReader()
	}
	defer r.Close()
	return receive(r)
}
