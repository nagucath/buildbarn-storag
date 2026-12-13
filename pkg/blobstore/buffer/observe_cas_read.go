package buffer

import "github.com/buildbarn/bb-storage/pkg/digest"

// ObserveCASRead adds a completion callback without hashing a local CAS
// stream twice. Preserve the storage source's corruption callback. Uncommon
// buffers (cached validation, refreshes and clones) need an explicit check
// so a Discard or a partial read never counts as a completed transfer.
func ObserveCASRead(d digest.Digest, b Buffer, done DataIntegrityCallback) Buffer {
	if stream, ok := b.(*casReaderBuffer); ok && stream.digest == d {
		copy := *stream
		original := stream.source.dataIntegrityCallback
		copy.source.dataIntegrityCallback = func(valid bool) {
			original(valid)
			done(valid)
		}
		return &copy
	}
	return NewCASBufferFromReader(d, b.ToReader(), BackendProvided(done))
}
