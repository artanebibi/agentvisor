package replication

import (
	"context"
	"errors"
	"sync"
	"time"

	clientv3 "go.etcd.io/etcd/client/v3"
	"sigs.k8s.io/controller-runtime/pkg/log"

	"github.com/artanebibi/agentvisor/operator/internal/state"
	"github.com/artanebibi/agentvisor/operator/internal/witness"
)

const renewalsPerLease = 5

var errNoWitness = errors.New("the witness is not configured yet")

type Keeper struct {
	Store   *state.Store
	Cluster string

	mu          sync.Mutex
	witness     *witness.Witness
	ttl, margin time.Duration
	lease       clientv3.LeaseID
	problem     error
}

func (k *Keeper) Configure(w *witness.Witness, ttl, margin time.Duration) {
	k.mu.Lock()
	old := k.witness
	k.witness, k.ttl, k.margin, k.lease = w, ttl, margin, 0
	k.mu.Unlock()
	if old != nil {
		old.Close()
	}
}

func (k *Keeper) Problem() error {
	k.mu.Lock()
	defer k.mu.Unlock()
	return k.problem
}

func (k *Keeper) current() (*witness.Witness, error) {
	k.mu.Lock()
	defer k.mu.Unlock()
	if k.witness == nil {
		return nil, errNoWitness
	}
	return k.witness, nil
}

func (k *Keeper) Owner(ctx context.Context, task string) (*witness.Owner, error) {
	w, err := k.current()
	if err != nil {
		return nil, err
	}
	ctx, cancel := context.WithTimeout(ctx, requestTimeout)
	defer cancel()
	return w.Owner(ctx, task)
}

func (k *Keeper) GiveTo(ctx context.Context, task, cluster string, epoch int64) (*witness.Owner, error) {
	w, err := k.current()
	if err != nil {
		return nil, err
	}
	ctx, cancel := context.WithTimeout(ctx, requestTimeout)
	defer cancel()
	found, err := w.Owner(ctx, task)
	for err == nil && (found == nil || found.Cluster == k.Cluster) {
		_, found, err = w.Change(ctx, task, found, &witness.Owner{Cluster: cluster, Epoch: epoch})
	}
	return found, err
}

func (k *Keeper) Own(ctx context.Context, task string, epoch int64) (witness.Owner, error) {
	w, err := k.current()
	if err != nil {
		return witness.Owner{}, err
	}
	ctx, cancel := context.WithTimeout(ctx, requestTimeout)
	defer cancel()
	return w.Own(ctx, task, k.Cluster, epoch)
}

func (k *Keeper) Release(ctx context.Context, task string) error {
	w, err := k.current()
	if err != nil {
		return err
	}
	ctx, cancel := context.WithTimeout(ctx, requestTimeout)
	defer cancel()
	return w.Release(ctx, task, k.Cluster)
}

func (k *Keeper) Start(ctx context.Context) error {
	for {
		wait := time.Second
		k.mu.Lock()
		if k.witness != nil {
			wait = k.ttl / renewalsPerLease
		}
		before := k.problem
		k.mu.Unlock()

		limited, cancel := context.WithTimeout(ctx, max(wait, time.Second))
		err := k.Renew(limited)
		cancel()
		if ctx.Err() != nil {
			return nil
		}
		k.mu.Lock()
		k.problem = err
		k.mu.Unlock()
		if err != nil {
			wait = min(wait, time.Second)
		}
		if err != nil && !errors.Is(err, errNoWitness) && (before == nil || errors.Is(before, errNoWitness)) {
			log.FromContext(ctx).Error(err, "cannot renew the cluster lease")
		} else if err == nil && before != nil {
			log.FromContext(ctx).Info("the cluster lease is valid again")
		}
		select {
		case <-ctx.Done():
			return nil
		case <-time.After(wait):
		}
	}
}

func (k *Keeper) Renew(ctx context.Context) error {
	k.mu.Lock()
	w, ttl, margin, lease := k.witness, k.ttl, k.margin, k.lease
	k.mu.Unlock()
	if w == nil {
		return errNoWitness
	}
	started, err := k.Store.Now(ctx)
	if err != nil {
		return err
	}
	if lease != 0 {
		err := w.RenewLease(ctx, lease)
		if err != nil && !errors.Is(err, witness.ErrLeaseLost) {
			return err
		}
		if err != nil {
			lease = 0
			k.keep(w, 0)
		}
	}
	if lease == 0 {
		if lease, err = w.StartLease(ctx, k.Cluster, ttl); err != nil {
			return err
		}
		if err := k.giveUpLost(ctx, w); err != nil {
			return err
		}
		k.keep(w, lease)
	}
	return k.Store.SetLease(ctx, k.Cluster, started.Add(ttl-margin))
}

func (k *Keeper) keep(w *witness.Witness, lease clientv3.LeaseID) {
	k.mu.Lock()
	defer k.mu.Unlock()
	if k.witness == w {
		k.lease = lease
	}
}

func (k *Keeper) giveUpLost(ctx context.Context, w *witness.Witness) error {
	tasks, err := k.Store.Replicated(ctx)
	if err != nil {
		return err
	}
	for _, task := range tasks {
		owner, err := w.Owner(ctx, task.ID)
		if err != nil {
			return err
		}
		if owner == nil || owner.Cluster == k.Cluster {
			continue
		}
		if err := k.Store.GiveUp(ctx, task.ID, owner.Cluster, owner.Epoch); err != nil {
			return err
		}
		log.FromContext(ctx).Info("another cluster took the task", "task", task.ID, "owner", owner.Cluster)
	}
	return nil
}
