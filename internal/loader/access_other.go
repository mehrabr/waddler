//go:build !unix

package loader

// noAccess has no check without side effects here, so Write reports the problem.
func noAccess(string) bool { return false }
