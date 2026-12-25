//go:build unix

// Package regionpush sends an app's own shared-memory metrics as OTLP/gRPC on a timer: the
// comparison for reading the region in place (Dagr spec/53 §8, configuration P).
package regionpush

import (
	"context"
	"sync"
	"time"

	"go.opentelemetry.io/collector/pdata/pmetric/pmetricotlp"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"

	mr "otlpgen/metricsregion"

	"otlpdagr/shmpoll"
	dagrshmreceiver "otlpdagr/shmreceiver"
)

type Pusher struct {
	c    *grpc.ClientConn
	stop chan struct{}
	wg   sync.WaitGroup
}

// Start pushes every region in dir each interval until Close, which pushes once more.
func Start(dir, endpoint string, interval time.Duration) (*Pusher, error) {
	c, err := grpc.NewClient(endpoint, grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		return nil, err
	}
	p := &Pusher{c: c, stop: make(chan struct{})}
	client := pmetricotlp.NewGRPCClient(c)
	poll := shmpoll.New(dir)
	push := func() {
		poll.Poll(func(_ string, s mr.State) {
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			client.Export(ctx, pmetricotlp.NewExportRequestFromMetrics(dagrshmreceiver.ToMetrics(s)))
		})
	}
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
	return p, nil
}

func (p *Pusher) Close() error {
	close(p.stop)
	p.wg.Wait()
	return p.c.Close()
}
