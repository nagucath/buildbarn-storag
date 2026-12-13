package site

import (
	"bytes"
	"io"
	"testing"

	"github.com/buildbarn/bb-storage/pkg/blobstore/buffer"
)

func BenchmarkLocalRead(b *testing.B) {
	data := bytes.Repeat([]byte("cas-io-test!"), 256<<10)
	d := identity(data)
	for _, mode := range []string{"original", "observed"} {
		b.Run(mode, func(b *testing.B) {
			b.SetBytes(int64(len(data)))
			b.ReportAllocs()
			for b.Loop() {
				r := raw(d, data)
				if mode == "original" {
					r = buffer.NewCASBufferFromReader(d, r.ToReader(), buffer.BackendProvided(func(bool) {}))
				} else {
					r = buffer.ObserveCASRead(d, r, func(bool) {})
				}
				if err := r.IntoWriter(io.Discard); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}
