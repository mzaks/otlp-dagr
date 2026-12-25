//go:build unix

package store

import "otlpdagr/spool"

// openMapped opens a spool without reading it into the heap: a ring's compaction touches only
// the records it keeps.
func openMapped(path string, sig spool.Signal) (*spool.Reader, func() error, error) {
	m, err := spool.Map(path, sig)
	if err != nil {
		return nil, nil, err
	}
	return m.Reader, m.Close, nil
}
