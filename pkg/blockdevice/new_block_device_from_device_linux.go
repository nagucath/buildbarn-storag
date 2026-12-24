//go:build linux
// +build linux

package blockdevice

import (
	"io"
	"os"
	"unsafe"

	"github.com/buildbarn/bb-storage/pkg/util"

	"golang.org/x/sys/unix"
)

// NewBlockDeviceFromDevice maps the entire contents of a block device
// into the address space of the current process. Access to the memory
// map is provided in the form of an io.ReaderAt/io.WriterAt.
//
// The sector size of the block device and the total number of sectors
// are also returned. It may be assumed that these remain constant over
// the lifetime of the block device and process.
//
// Writes may only occur at sector boundaries, as unaligned writes would
// cause unnecessary read operations against underlying storage.
func NewBlockDeviceFromDevice(path string) (BlockDevice, int, int64, error) {
	fd, err := unix.Open(path, unix.O_RDWR, 0)
	if err != nil {
		return nil, 0, 0, util.StatusWrapf(err, "Failed to open device node %#v", path)
	}

	// Obtain the size of the device and its individual sectors.
	var sectorSizeBytes int32
	if _, _, err := unix.Syscall(unix.SYS_IOCTL, uintptr(fd), unix.BLKBSZGET, uintptr(unsafe.Pointer(&sectorSizeBytes))); err != 0 {
		unix.Close(fd)
		return nil, 0, 0, util.StatusWrapf(err, "Failed to obtain block size of device node %#v", path)
	}
	var deviceSizeBytes int64
	if _, _, err := unix.Syscall(unix.SYS_IOCTL, uintptr(fd), unix.BLKGETSIZE64, uintptr(unsafe.Pointer(&deviceSizeBytes))); err != 0 {
		unix.Close(fd)
		return nil, 0, 0, util.StatusWrapf(err, "Failed to obtain size of device node %#v", path)
	}

	bd, err := newMemoryMappedBlockDevice(fd, int(deviceSizeBytes))
	if err != nil {
		unix.Close(fd)
		return nil, 0, 0, err
	}
	if path != "" && os.Getenv("BUILDBARN_SITE_SPARSE_DEVICE") == path {
		bd, err = withSparseReads(bd.(*memoryMappedBlockDevice))
		if err != nil {
			return nil, 0, 0, err
		}
	}
	return bd, int(sectorSizeBytes), deviceSizeBytes / int64(sectorSizeBytes), nil
}

// A positioned read can submit an unaligned range as one request even
// when it spans pages. MADV_RANDOM faults each page separately on HDD.
// FADV_RANDOM applies to buffered reads on this descriptor. Larger
// streams still use the original, normally advised read-only mapping.
type sparseDevice struct {
	*memoryMappedBlockDevice
	small positionedReader
}
type positionedReader struct{ fd int }

func withSparseReads(base *memoryMappedBlockDevice) (BlockDevice, error) {
	if err := unix.Fadvise(base.fd, 0, 0, unix.FADV_RANDOM); err != nil {
		base.Close()
		return nil, util.StatusWrap(err, "Failed to configure sparse CAS reads")
	}
	return &sparseDevice{base, positionedReader{base.fd}}, nil
}
func (bd *sparseDevice) readerForSize(size int64) io.ReaderAt {
	// Match a complete ByteStream read chunk.
	if size > 0 && size <= 64<<10 {
		return &bd.small
	}
	return bd.memoryMappedBlockDevice
}
func (r *positionedReader) ReadAt(p []byte, off int64) (int, error) {
	if off < 0 {
		return 0, unix.EINVAL
	}
	total := 0
	for len(p) > 0 {
		n, err := unix.Pread(r.fd, p, off)
		if err == unix.EINTR {
			continue
		}
		if err != nil {
			return total, err
		}
		if n == 0 {
			return total, io.EOF
		}
		total += n
		p = p[n:]
		off += int64(n)
	}
	return total, nil
}
