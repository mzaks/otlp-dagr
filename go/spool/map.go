//go:build unix

package spool

import (
	"os"
	"syscall"
	"time"
)

// Mapped is a Reader over a memory-mapped spool, which may still be growing: it sees the
// records that were whole when it was opened.
type Mapped struct {
	*Reader
	mem []byte
}

// Map opens the spool at path without reading it into memory. A writer appends one record
// per write, but a reader can still catch the file mid-write; Map then looks again, and
// after a few tries cuts the tail at the last whole record.
func Map(path string, sig Signal) (*Mapped, error) {
	for try := 0; ; try++ {
		f, err := os.Open(path)
		if err != nil {
			return nil, err
		}
		st, err := f.Stat()
		if err != nil || st.Size() == 0 {
			f.Close()
			if err == nil {
				err = ErrHeaderTruncated
			}
			return nil, err
		}
		mem, err := syscall.Mmap(int(f.Fd()), 0, int(st.Size()), syscall.PROT_READ, syscall.MAP_SHARED)
		f.Close()
		if err != nil {
			return nil, err
		}
		end := len(mem)
		if !tailWhole(mem, sig) {
			if try < 5 {
				syscall.Munmap(mem)
				time.Sleep(time.Millisecond)
				continue
			}
			rec, err := CheckTail(mem, sig)
			if err != nil {
				syscall.Munmap(mem)
				return nil, err
			}
			end = int(rec.ValidEnd)
		}
		r, err := OpenBytes(mem[:end:end], sig)
		if err != nil {
			syscall.Munmap(mem)
			return nil, err
		}
		return &Mapped{Reader: r, mem: mem}, nil
	}
}

// tailWhole is CheckTail's backward chain, without the forward scan a torn tail costs.
func tailWhole(buf []byte, sig Signal) bool {
	start, err := sig.ops().recordsStart(buf)
	if err != nil {
		return false
	}
	pos := len(buf)
	for depth := 0; depth < ValidateDepth && pos > start; depth++ {
		if pos, err = stepBack(buf, pos, start); err != nil {
			return false
		}
	}
	return true
}

// Close unmaps the spool: no span or batch read from it may be used afterwards.
func (m *Mapped) Close() error { return syscall.Munmap(m.mem) }
