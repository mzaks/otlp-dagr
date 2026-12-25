//go:build unix

// Package regionpush sends an app's own shared-memory metrics over the network on a timer:
// as OTLP-Dagr to a backend on another machine (StartDagr), or as OTLP/gRPC, the comparison
// (Start; Dagr spec/53 §8, configuration P).
package regionpush

import (
	"context"
	"io"
	"sync"
	"time"

	"go.opentelemetry.io/collector/pdata/pmetric/pmetricotlp"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"

	mr "otlpgen/metricsregion"
	md "otlpgen/otlpmetricsdirect"

	cb "otlpdagr/commonbridge"
	"otlpdagr/ingest"
	"otlpdagr/regionlog"
	"otlpdagr/shmpoll"
	dagrshmreceiver "otlpdagr/shmreceiver"
	"otlpdagr/telemetry"
)

type Pusher struct {
	c    io.Closer
	stop chan struct{}
	wg   sync.WaitGroup
}

// Start pushes every region in dir each interval until Close, which pushes once more.
func Start(dir, endpoint string, interval time.Duration) (*Pusher, error) {
	c, err := grpc.NewClient(endpoint, grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		return nil, err
	}
	client := pmetricotlp.NewGRPCClient(c)
	return start(dir, interval, c, func(s mr.State) {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		client.Export(ctx, pmetricotlp.NewExportRequestFromMetrics(dagrshmreceiver.ToMetrics(s)))
	}), nil
}

// StartDagr is Start with OtlpMetrics graphs posted to base (package ingest). A post that
// fails is not repeated: the streams are cumulative, so the next one carries its values.
func StartDagr(dir, base string, interval time.Duration) *Pusher {
	p := telemetry.NewPoster(base)
	return start(dir, interval, p, func(s mr.State) {
		b := regionlog.Batch(s, 0)
		p.Post(ingest.MetricsPath, md.BuildOtlpMetrics(md.MetricsData{ResourceMetrics: cb.Some(b.ResourceMetrics)}))
	})
}

func start(dir string, interval time.Duration, c io.Closer, send func(mr.State)) *Pusher {
	p := &Pusher{c: c, stop: make(chan struct{})}
	poll := shmpoll.New(dir)
	push := func() { poll.Poll(func(_ string, s mr.State) { send(s) }) }
	p.wg.Add(1)
	go func() {
		defer p.wg.Done()
		defer poll.Close()
		t := time.NewTicker(interval)
		defer t.Stop()
		for {
			select {
			case <-t.C:
				push()
			case <-p.stop:
				push()
				return
			}
		}
	}()
	return p
}

func (p *Pusher) Close() error {
	close(p.stop)
	p.wg.Wait()
	return p.c.Close()
}
