//go:build unix

package loader

import "syscall"

// noAccess reports whether the system says that dir cannot be written, without
// changing anything in it.
func noAccess(dir string) bool {
	const writeAndSearch = 2 | 1 // W_OK | X_OK
	return syscall.Access(dir, writeAndSearch) != nil
}
