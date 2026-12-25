//go:build unix

package dagrshmreceiver

import (
	"context"
	"errors"
	"sync"
	"time"

	"go.opentelemetry.io/collector/component"
	"go.opentelemetry.io/collector/consumer"
	"go.opentelemetry.io/collector/receiver"
	"go.uber.org/zap"

	mr "otlpgen/metricsregion"

	"otlpdagr/shmpoll"
)

// Type is the component type as it appears in a collector config: `dagrshm`.
var Type = component.MustNewType("dagrshm")

// Config is the receiver's YAML surface.
type Config struct {
	// Directory holds the region files — the shared volume (spec/38 §7.1, D4). Required.
	Directory string `mapstructure:"directory"`
	// Pattern selects region files in Directory (default `*.dagrshm`).
	Pattern string `mapstructure:"pattern"`
	// Interval is how often the regions are read (default 10s).
	Interval time.Duration `mapstructure:"interval"`
	// Attempts bounds each seqlock read (default 1000): a region whose writer died
	// mid-write stays busy for good and must not stall the others.
	Attempts int `mapstructure:"attempts"`
	// StaleAfter skips a region whose last export is older than this (default 5m): an
	// app killed without shutting its exporter down leaves its file behind.
	StaleAfter time.Duration `mapstructure:"stale_after"`
}

func (c *Config) Validate() error {
	if c.Directory == "" {
		return errors.New("dagrshm: `directory` is required")
	}
	if c.Interval < 0 || c.Attempts < 0 || c.StaleAfter < 0 {
		return errors.New("dagrshm: `interval`, `attempts` and `stale_after` cannot be negative")
	}
	return nil
}

func createDefaultConfig() component.Config {
	return &Config{Pattern: "*.dagrshm", Interval: 10 * time.Second, Attempts: 1000, StaleAfter: 5 * time.Minute}
}

// NewFactory returns the `dagrshm` receiver factory, for an ocb manifest (metrics).
func NewFactory() receiver.Factory {
	return receiver.NewFactory(Type, createDefaultConfig,
		receiver.WithMetrics(createMetrics, component.StabilityLevelDevelopment))
}

func createMetrics(_ context.Context, set receiver.Settings, cfg component.Config, next consumer.Metrics) (receiver.Metrics, error) {
	return &shmReceiver{cfg: cfg.(*Config), log: set.Logger, next: next, poller: newPoller(cfg.(*Config), set.Logger)}, nil
}

func newPoller(c *Config, log *zap.Logger) *shmpoll.Poller {
	p := shmpoll.New(c.Directory)
	p.Pattern, p.Attempts, p.StaleAfter = c.Pattern, c.Attempts, c.StaleAfter
	p.Problem = func(path string, err error) {
		log.Debug("dagrshm: region skipped", zap.String("path", path), zap.Error(err))
	}
	return p
}

type shmReceiver struct {
	cfg  *Config
	log  *zap.Logger
	next consumer.Metrics

	poller *shmpoll.Poller
	cancel context.CancelFunc
	wg     sync.WaitGroup
}

func (r *shmReceiver) Start(context.Context, component.Host) error {
	ctx, cancel := context.WithCancel(context.Background())
	r.cancel = cancel
	r.wg.Add(1)
	go func() {
		defer r.wg.Done()
		t := time.NewTicker(r.cfg.Interval)
		defer t.Stop()
		for {
			r.Poll(ctx)
			select {
			case <-ctx.Done():
				return
			case <-t.C:
			}
		}
	}()
	return nil
}

// Poll reads every region once and forwards those with a new export.
func (r *shmReceiver) Poll(ctx context.Context) {
	r.poller.Poll(func(path string, s mr.State) {
		if d := s.DroppedPoints(); d > 0 {
			r.log.Debug("dagrshm: region dropped points", zap.String("path", path), zap.Uint32("dropped", d))
		}
		if err := r.next.ConsumeMetrics(ctx, ToMetrics(s)); err != nil {
			r.log.Warn("dagrshm: consumer refused a region", zap.String("path", path), zap.Error(err))
		}
	})
}

func (r *shmReceiver) Shutdown(context.Context) error {
	if r.cancel != nil {
		r.cancel()
		r.wg.Wait()
	}
	r.poller.Close()
	return nil
}
