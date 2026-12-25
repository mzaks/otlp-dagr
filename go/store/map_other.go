//go:build !unix

package store

import "otlpdagr/spool"

func openMapped(path string, sig spool.Signal) (*spool.Reader, func() error, error) {
	r, err := spool.Open(path, sig)
	return r, func() error { return nil }, err
}
