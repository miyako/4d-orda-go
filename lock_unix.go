//go:build unix

package orda

import (
	"os"
	"syscall"
)

// exclusive runs work while no other process holds the same lock file.
func exclusive(path string, work func() error) error {
	f, err := os.OpenFile(path, os.O_CREATE|os.O_RDWR, 0o600)
	if err != nil {
		return err
	}
	defer f.Close()
	for {
		if err = syscall.Flock(int(f.Fd()), syscall.LOCK_EX); err != syscall.EINTR {
			break
		}
	}
	if err != nil {
		return err
	}
	return work()
}
