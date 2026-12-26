//go:build !unix

package orda

// exclusive has no lock between processes here: several of them may each open a 4D session when one expires.
func exclusive(_ string, work func() error) error { return work() }
