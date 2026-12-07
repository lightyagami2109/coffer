//go:build !(darwin || linux || freebsd)

package storage

import "errors"

// freeSpace is not implemented on this system, so the free-space guard is
// skipped here (the size limit still applies).
func freeSpace(string) (uint64, error) {
	return 0, errors.New("storage: free space unknown on this system")
}
