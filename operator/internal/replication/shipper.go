package replication

import (
	"context"
	"errors"
	"sync"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"sigs.k8s.io/controller-runtime/pkg/log"
	"sigs.k8s.io/controller-runtime/pkg/metrics"

	"github.com/artanebibi/agentvisor/operator/internal/state"
)

const (
	shipInterval  = 200 * time.Millisecond
	retryDelay    = 2 * time.Second
	maxParallel   = 8
	maxShipRows   = 500
	maxShipBytes  = 8 << 20
	maxShipRounds = 50
)

var (
	lagRows = prometheus.NewGauge(prometheus.GaugeOpts{
		Name: "agentvisor_replication_lag_rows", Help: "Changes that the peer cluster does not have yet.",
	})
	sentBytes = prometheus.NewCounter(prometheus.CounterOpts{
		Name: "agentvisor_replication_bytes_total", Help: "Bytes sent to the peer cluster.",
	})
	fullCopies = prometheus.NewCounter(prometheus.CounterOpts{
		Name: "agentvisor_replication_full_copies_total", Help: "Tasks copied as a whole to the peer cluster.",
	})
)

func init() { metrics.Registry.MustRegister(lagRows, sentBytes, fullCopies) }

type Shipper struct {
	Store *state.Store

	mu      sync.Mutex
	client  *Client
	busy    map[string]bool
	waiting map[string]time.Time
	lag     int64
	lastAck time.Time
}

func (s *Shipper) SetClient(client *Client) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.client = client
}

func (s *Shipper) Client() *Client {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.client
}

func (s *Shipper) Progress() (lag int64, lastAck time.Time) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.lag, s.lastAck
}

func (s *Shipper) Start(ctx context.Context) error {
	s.busy, s.waiting = map[string]bool{}, map[string]time.Time{}
	slots := make(chan struct{}, maxParallel)
	tick := time.NewTicker(shipInterval)
	defer tick.Stop()
	for {
		select {
		case <-ctx.Done():
			return nil
		case <-tick.C:
		}
		tasks, err := s.Store.Replicated(ctx)
		if err != nil {
			log.FromContext(ctx).Error(err, "cannot read the replicated tasks")
			continue
		}
		for _, task := range s.due(tasks) {
			go func() {
				slots <- struct{}{}
				err := s.Ship(ctx, task)
				<-slots
				if err != nil && ctx.Err() == nil {
					log.FromContext(ctx).Error(err, "cannot send the changes", "task", task.ID)
				}
				s.done(task.ID, err)
			}()
		}
	}
}

func (s *Shipper) due(tasks []state.Task) []state.Task {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.lag = 0
	var due []state.Task
	for _, task := range tasks {
		s.lag += task.Lag()
		ready := task.Acked == nil || task.Lag() != 0
		if ready && s.client != nil && !s.busy[task.ID] && time.Now().After(s.waiting[task.ID]) {
			s.busy[task.ID] = true
			due = append(due, task)
		}
	}
	lagRows.Set(float64(s.lag))
	return due
}

func (s *Shipper) done(task string, err error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	delete(s.busy, task)
	delete(s.waiting, task)
	if err != nil {
		s.waiting[task] = time.Now().Add(retryDelay)
	}
}

func (s *Shipper) Ship(ctx context.Context, task state.Task) error {
	client := s.Client()
	if task.Acked == nil {
		applied, err := client.Applied(ctx, task.ID)
		if err != nil {
			return err
		}
		if applied == nil {
			return s.copy(ctx, client, task.ID)
		}
		task.Acked = applied
	}
	acked := *task.Acked
	for range maxShipRounds {
		changes, err := s.Store.Outbox(ctx, task.ID, acked, maxShipRows, maxShipBytes)
		if err != nil {
			return err
		}
		if len(changes) == 0 && acked == task.Last {
			return s.acked(ctx, task.ID, acked)
		}
		if len(changes) == 0 && acked > task.Last {
			return nil
		}
		if len(changes) == 0 || changes[0].Seq != acked+1 {
			return s.copy(ctx, client, task.ID)
		}
		reached, sent, err := client.Apply(ctx, task.ID, task.Epoch, changes)
		sentBytes.Add(float64(sent))
		var gap *state.GapError
		if errors.As(err, &gap) {
			return s.Store.ForgetAck(ctx, task.ID)
		}
		if err != nil {
			return err
		}
		if err := s.acked(ctx, task.ID, reached); err != nil {
			return err
		}
		if acked = reached; acked >= task.Last {
			return nil
		}
	}
	return nil
}

func (s *Shipper) copy(ctx context.Context, client *Client, task string) error {
	reached, sent, err := client.Copy(ctx, s.Store, task)
	sentBytes.Add(float64(sent))
	if err != nil {
		return err
	}
	fullCopies.Inc()
	return s.acked(ctx, task, reached)
}

func (s *Shipper) acked(ctx context.Context, task string, seq int64) error {
	if err := s.Store.Ack(ctx, task, seq); err != nil {
		return err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	s.lastAck = time.Now()
	return nil
}
