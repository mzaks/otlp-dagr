package telemetry

import (
	"bufio"
	"context"
	"encoding/binary"
	"math/bits"
	"os"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
)

// ProtoEncoder writes a batch of spans as an OTLP ExportTraceServiceRequest: directly, back
// to front so every length is known when it is written, with no message objects. It is the
// comparison for Encoder, so it is as direct as Encoder is; TestProtoIsTheSameBatch gates it
// against pdata's own unmarshaler.
type ProtoEncoder struct {
	res Resource
	buf []byte
	i   int
}

func NewProtoEncoder(res Resource) *ProtoEncoder { return &ProtoEncoder{res: res} }

func (e *ProtoEncoder) varint(v uint64) {
	n := (bits.Len64(v|1) + 6) / 7
	e.i -= n
	binary.PutUvarint(e.buf[e.i:], v)
}

func (e *ProtoEncoder) str(tag byte, s string) {
	e.i -= len(s)
	copy(e.buf[e.i:], s)
	e.varint(uint64(len(s)))
	e.tag(tag)
}

func (e *ProtoEncoder) raw(tag byte, s []byte) {
	e.i -= len(s)
	copy(e.buf[e.i:], s)
	e.varint(uint64(len(s)))
	e.tag(tag)
}

func (e *ProtoEncoder) tag(t byte) {
	e.i--
	e.buf[e.i] = t
}

func (e *ProtoEncoder) fixed(tag byte, v uint64) {
	e.i -= 8
	binary.LittleEndian.PutUint64(e.buf[e.i:], v)
	e.tag(tag)
}

// end closes a message whose content was written since the buffer ended at to.
func (e *ProtoEncoder) end(tag byte, to int) {
	e.varint(uint64(to - e.i))
	e.tag(tag)
}

func (e *ProtoEncoder) attr(tag byte, a *Attr) {
	to := e.i
	if a.IsInt {
		e.varint(uint64(a.Int))
		e.tag(3 << 3)
	} else {
		e.str(1<<3|2, a.Str)
	}
	e.end(2<<3|2, to)
	e.str(1<<3|2, a.Key)
	e.end(tag, to)
}

// Encode returns the request; it is valid until the next call.
func (e *ProtoEncoder) Encode(spans []Span) []byte {
	need := 256 + len(e.res.Service) + len(e.res.Instance) + len(e.res.Scope)
	for k := range spans {
		s := &spans[k]
		need += 160 + len(s.Name)
		for j := range s.Attrs[:s.N] {
			need += 40 + len(s.Attrs[j].Key) + len(s.Attrs[j].Str)
		}
	}
	if len(e.buf) < need {
		e.buf = make([]byte, need+need/2)
	}
	e.i = len(e.buf)
	end := e.i
	for k := len(spans) - 1; k >= 0; k-- {
		s := &spans[k]
		to := e.i
		if s.Error {
			st := e.i
			e.varint(2)
			e.tag(3 << 3)
			e.end(15<<3|2, st)
		}
		if s.LinkTrace != ([16]byte{}) {
			lk := e.i
			e.raw(2<<3|2, s.LinkSpan[:])
			e.raw(1<<3|2, s.LinkTrace[:])
			e.end(13<<3|2, lk)
		}
		if s.Dropped > 0 {
			e.varint(uint64(s.Dropped))
			e.tag(10 << 3)
		}
		for j := int(s.N) - 1; j >= 0; j-- {
			e.attr(9<<3|2, &s.Attrs[j])
		}
		e.fixed(8<<3|1, s.End)
		e.fixed(7<<3|1, s.Start)
		e.varint(uint64(s.Kind))
		e.tag(6 << 3)
		e.str(5<<3|2, s.Name)
		if s.Parent != ([8]byte{}) {
			e.raw(4<<3|2, s.Parent[:])
		}
		e.raw(2<<3|2, s.SpanID[:])
		e.raw(1<<3|2, s.TraceID[:])
		e.end(2<<3|2, to)
	}
	sc := e.i
	e.str(1<<3|2, e.res.Scope)
	e.end(1<<3|2, sc)
	e.end(2<<3|2, end) // ScopeSpans
	rs := e.i
	e.attr(1<<3|2, &Attr{Key: "service.instance.id", Str: e.res.Instance})
	e.attr(1<<3|2, &Attr{Key: "service.name", Str: e.res.Service})
	e.end(1<<3|2, rs)
	e.end(1<<3|2, end) // ResourceSpans
	return e.buf[e.i:]
}

// ProtoFileExporter appends each batch to a file, behind its length: what SpoolExporter does,
// in protobuf.
type ProtoFileExporter struct {
	f   *os.File
	enc *ProtoEncoder
	buf []byte
}

func NewProtoFileExporter(path string, res Resource) (*ProtoFileExporter, error) {
	f, err := os.OpenFile(path, os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0o644)
	if err != nil {
		return nil, err
	}
	return &ProtoFileExporter{f: f, enc: NewProtoEncoder(res)}, nil
}

func (e *ProtoFileExporter) Export(spans []Span) error {
	m := e.enc.Encode(spans)
	e.buf = append(binary.AppendUvarint(e.buf[:0], uint64(len(m))), m...)
	_, err := e.f.Write(e.buf)
	return err
}

func (e *ProtoFileExporter) Close() error { return e.f.Close() }

// ReadProtoFile calls fn with each request of a ProtoFileExporter's file.
func ReadProtoFile(path string, fn func([]byte) error) error {
	f, err := os.Open(path)
	if err != nil {
		return err
	}
	defer f.Close()
	r := bufio.NewReaderSize(f, 1<<20)
	for {
		n, err := binary.ReadUvarint(r)
		if err != nil {
			return nil
		}
		b := make([]byte, n)
		if _, err := readFull(r, b); err != nil {
			return err
		}
		if err := fn(b); err != nil {
			return err
		}
	}
}

func readFull(r *bufio.Reader, b []byte) (int, error) {
	n := 0
	for n < len(b) {
		k, err := r.Read(b[n:])
		n += k
		if err != nil {
			return n, err
		}
	}
	return n, nil
}

// rawCodec passes encoded requests through gRPC untouched.
type rawCodec struct{}

func (rawCodec) Marshal(v any) ([]byte, error) { return *v.(*[]byte), nil }
func (rawCodec) Unmarshal(b []byte, v any) error {
	*v.(*[]byte) = append([]byte(nil), b...)
	return nil
}
func (rawCodec) Name() string { return "proto" }

// GRPCExporter sends each batch to an OTLP/gRPC endpoint, uncompressed (the SDK's default).
type GRPCExporter struct {
	c   *grpc.ClientConn
	enc *ProtoEncoder
}

func NewGRPCExporter(endpoint string, res Resource) (*GRPCExporter, error) {
	c, err := grpc.NewClient(endpoint, grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		return nil, err
	}
	return &GRPCExporter{c: c, enc: NewProtoEncoder(res)}, nil
}

func (e *GRPCExporter) Export(spans []Span) error {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	// gRPC may still hold the request after Invoke returns, so it gets its own copy
	req, resp := append([]byte(nil), e.enc.Encode(spans)...), []byte(nil)
	return e.c.Invoke(ctx, "/opentelemetry.proto.collector.trace.v1.TraceService/Export", &req, &resp, grpc.ForceCodec(rawCodec{}))
}

func (e *GRPCExporter) Close() error { return e.c.Close() }
