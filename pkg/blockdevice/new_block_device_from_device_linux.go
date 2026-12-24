//go:build linux
// +build linux

package blockdevice

import (
	"errors"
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

// The two read-only views share one descriptor and the same page cache.
// Only the second VMA suppresses readahead. No queue setting is changed.
type sparseDevice struct {
	*memoryMappedBlockDevice
	sparse memoryMappedBlockDevice
}

func withSparseReads(base *memoryMappedBlockDevice) (BlockDevice, error) {
	data, err := unix.Mmap(base.fd, 0, len(base.data), unix.PROT_READ, unix.MAP_SHARED)
	if err == nil {
		if err = unix.Madvise(data, unix.MADV_RANDOM); err == nil {
			return &sparseDevice{base, memoryMappedBlockDevice{fd: -1, data: data}}, nil
		}
		unix.Munmap(data)
	}
	base.Close()
	return nil, util.StatusWrap(err, "Failed to map sparse CAS reads")
}

func (bd *sparseDevice) readerForSize(size int64) io.ReaderAt {
	if size > 0 && size <= 16<<10 {
		return &bd.sparse
	}
	return bd.memoryMappedBlockDevice
}

func (bd *sparseDevice) Close() error {
	return errors.Join(unix.Munmap(bd.sparse.data), bd.memoryMappedBlockDevice.Close())
}
