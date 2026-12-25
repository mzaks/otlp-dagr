//go:build unix

package main

import (
	"embed"
	"hash/fnv"
	"io/fs"
	"net/http"
	"path/filepath"
	"strconv"

	"otlpdagr/spool"
)

// The page (Dagr spec/53 §7), built from web/ by web/build.sh and committed.
//
//go:embed page
var pageFiles embed.FS

func page() http.Handler {
	sub, err := fs.Sub(pageFiles, "page")
	check(err)
	files := http.FileServerFS(sub)
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Security-Policy", "default-src 'none'; script-src 'self'; style-src 'self' 'unsafe-inline'; connect-src 'self'; img-src 'self' data:; base-uri 'none'; frame-ancestors 'none'")
		w.Header().Set("X-Content-Type-Options", "nosniff")
		w.Header().Set("Cache-Control", "no-cache")
		files.ServeHTTP(w, r)
	})
}

// maxChunk is the most one /spool answer carries of a spool.
const maxChunk = 32 << 20

// chunk answers /spool?file=NAME with the spool's own bytes, for a reader that decodes them itself:
// its header, then
//
//	&last=N         its last N bytes, which may begin inside a record: read it backwards
//	&from=O&gen=G   what was appended since offset O of generation G, whole records
//
// X-Spool-Gen names the file (a ring that dropped its oldest batches is a new one), X-Spool-End is
// the offset to ask from next. Another generation than G is answered like last=N.
func (s *server) chunk(w http.ResponseWriter, r *http.Request) {
	q := r.URL.Query()
	name := q.Get("file")
	if ok, _ := filepath.Match("*.dagr", name); !ok || name != filepath.Base(name) {
		http.Error(w, "file: a spool of this directory", http.StatusBadRequest)
		return
	}
	path := filepath.Join(s.dir, name)
	h, err := spool.ReadHeaderFile(path)
	if err != nil {
		http.Error(w, "no such spool", http.StatusNotFound)
		return
	}
	m, err := spool.Map(path, h.Signal)
	if err != nil {
		reply(w, nil, err)
		return
	}
	defer m.Close()
	buf := m.Bytes()
	_, start, err := spool.ReadHeader(buf)
	if err != nil {
		reply(w, nil, err)
		return
	}
	// A ring replaces its file without its oldest batches, so the first record tells two files
	// apart (it holds its time in nanoseconds). An inode number would not: it is used again.
	f := fnv.New64a()
	f.Write(buf[:min(len(buf), start+32)])
	gen := strconv.FormatUint(f.Sum64(), 16)
	from, err := strconv.Atoi(q.Get("from"))
	if err != nil || q.Get("gen") != gen || from < start || from > len(buf) || len(buf)-from > maxChunk {
		last, err := strconv.Atoi(q.Get("last"))
		if err != nil || last < 0 || last > maxChunk {
			last = 1 << 20
		}
		from = max(start, len(buf)-last)
	}
	w.Header().Set("Content-Type", "application/x-otlp-dagr")
	w.Header().Set("X-Content-Type-Options", "nosniff")
	w.Header().Set("Cache-Control", "no-store")
	w.Header().Set("X-Spool-Gen", gen)
	w.Header().Set("X-Spool-From", strconv.Itoa(from))
	w.Header().Set("X-Spool-End", strconv.Itoa(len(buf)))
	w.Header().Set("Content-Length", strconv.Itoa(start+len(buf)-from))
	w.Write(buf[:start])
	w.Write(buf[from:])
}
