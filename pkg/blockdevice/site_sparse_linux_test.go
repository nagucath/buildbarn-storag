package blockdevice

import (
	"bytes"
	"io"
	"os"
	"testing"

	"golang.org/x/sync/semaphore"
	"golang.org/x/sys/unix"
)

func TestSparseDevice(t *testing.T) {
	const size = 8 << 20
	f, err := os.CreateTemp(t.TempDir(), "blocks")
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	if err = f.Truncate(size); err != nil {
		t.Fatal(err)
	}
	fd, err := unix.Dup(int(f.Fd()))
	if err != nil {
		t.Fatal(err)
	}
	base, err := newMemoryMappedBlockDevice(fd, size)
	if err != nil {
		t.Fatal(err)
	}
	dev, err := withSparseReads(base.(*memoryMappedBlockDevice))
	if err != nil {
		t.Fatal(err)
	}
	wrapped := NewWriteConcurrencyLimitingBlockDevice(dev, semaphore.NewWeighted(1))
	all := bytes.Repeat([]byte("abcdefghijklmnop"), size/16)
	if _, err := wrapped.WriteAt(all, 0); err != nil {
		t.Fatal(err)
	}
	if err := wrapped.Sync(); err != nil {
		t.Fatal(err)
	}
	for _, n := range []int{1, 4096, 16384, 16385, 1 << 20} {
		r := ReaderForSize(wrapped, int64(n))
		if (r == base) != (n > 16<<10) {
			t.Fatal("wrong view", n)
		}
		p := make([]byte, n)
		off := int64(4095)
		if _, err := r.ReadAt(p, off); err != nil || !bytes.Equal(p, all[off:off+int64(n)]) {
			t.Fatal(n, err)
		}
		if _, err := r.ReadAt(p, size); err != io.EOF {
			t.Fatal("bounds", err)
		}
	}
	if err := wrapped.Close(); err != nil {
		t.Fatal(err)
	}
	if _, err := unix.FcntlInt(uintptr(fd), unix.F_GETFD, 0); err != unix.EBADF {
		t.Fatal("descriptor not closed", err)
	}
}
