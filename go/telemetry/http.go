package telemetry

import (
	"bytes"
	"fmt"
	"io"
	"net/http"
	"strings"
	"time"

	cb "otlpdagr/commonbridge"
	"otlpdagr/ingest"
	ld "otlpgen/otlplogsdirect"
)

// Poster sends OTLP-Dagr requests to a backend on another machine (package ingest). It does
// not retry: a request that fails is counted by the pipeline, as a failed write is.
type Poster struct {
	base string
	c    http.Client
}

// NewPoster posts to base, such as "http://10.0.0.7:4320".
func NewPoster(base string) *Poster {
	return &Poster{base: strings.TrimRight(base, "/"), c: http.Client{Timeout: 10 * time.Second}}
}

// Post sends one signal graph; body must not change afterwards (the client may still be
// reading it when an early answer arrives).
func (p *Poster) Post(path string, body []byte) error {
	resp, err := p.c.Post(p.base+path, ingest.ContentType, bytes.NewReader(body))
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	msg, _ := io.ReadAll(io.LimitReader(resp.Body, 512)) // read to the end: the connection is reused
	if resp.StatusCode != http.StatusOK {
		return fmt.Errorf("%s: %s: %s", path, resp.Status, bytes.TrimSpace(msg))
	}
	return nil
}

func (p *Poster) Close() error { p.c.CloseIdleConnections(); return nil }

// HTTPExporter posts each batch of spans.
type HTTPExporter struct {
	*Poster
	enc *Encoder
}

func NewHTTPExporter(base string, res Resource) *HTTPExporter {
	return &HTTPExporter{NewPoster(base), NewEncoder(res)}
}

func (e *HTTPExporter) Export(spans []Span) error {
	return e.Post(ingest.TracesPath, e.enc.AppendGraph(nil, spans))
}

// HTTPLogs posts each batch of logs.
type HTTPLogs struct {
	*Poster
	res Resource
}

func NewHTTPLogs(base string, res Resource) *HTTPLogs { return &HTTPLogs{NewPoster(base), res} }

func (e *HTTPLogs) ExportLogs(logs []Log) error {
	return e.Post(ingest.LogsPath, ld.BuildOtlpLogs(ld.LogsData{ResourceLogs: cb.Some(LogValues(e.res, logs))}))
}
