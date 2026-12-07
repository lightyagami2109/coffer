//go:build darwin || linux || freebsd

package storage

import "syscall"

// freeSpace asks the operating system how many bytes are still free on the
// drive that holds path (the space an ordinary user can use).
func freeSpace(path string) (uint64, error) {
	var st syscall.Statfs_t
	if err := syscall.Statfs(path, &st); err != nil {
		return 0, err
	}
	// Bavail = free blocks for non-root users; Bsize = bytes per block.
	// The field types differ between macOS and Linux, so convert both.
	return uint64(st.Bavail) * uint64(st.Bsize), nil
}
