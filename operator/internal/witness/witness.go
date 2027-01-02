package witness

import (
	"context"
	"crypto/tls"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"go.etcd.io/etcd/api/v3/v3rpc/rpctypes"
	clientv3 "go.etcd.io/etcd/client/v3"
)

const connectionTimeout = 3 * time.Second

var ErrLeaseLost = errors.New("the cluster lease has run out")

type Owner struct {
	Cluster string `json:"cluster"`
	Epoch   int64  `json:"epoch"`
}

type Witness struct{ etcd *clientv3.Client }

func Open(endpoint string, config *tls.Config) (*Witness, error) {
	etcd, err := clientv3.New(clientv3.Config{
		Endpoints: []string{endpoint}, TLS: config,
		DialTimeout: connectionTimeout, DialKeepAliveTime: connectionTimeout, DialKeepAliveTimeout: connectionTimeout,
	})
	return &Witness{etcd}, err
}

func (w *Witness) Close() { _ = w.etcd.Close() }

func ownerKey(task string) string    { return fmt.Sprintf("/agentvisor/tasks/%s/owner", task) }
func leaseKey(cluster string) string { return fmt.Sprintf("/agentvisor/clusters/%s/lease", cluster) }

func (w *Witness) Owner(ctx context.Context, task string) (*Owner, error) {
	found, err := w.etcd.Get(ctx, ownerKey(task))
	if err != nil {
		return nil, err
	}
	return decode(found)
}

func (w *Witness) Change(ctx context.Context, task string, from, to *Owner) (bool, *Owner, error) {
	key := ownerKey(task)
	unchanged := clientv3.Compare(clientv3.CreateRevision(key), "=", 0)
	if from != nil {
		unchanged = clientv3.Compare(clientv3.Value(key), "=", encode(from))
	}
	change := clientv3.OpDelete(key)
	if to != nil {
		change = clientv3.OpPut(key, encode(to))
	}
	answer, err := w.etcd.Txn(ctx).If(unchanged).Then(change).Else(clientv3.OpGet(key)).Commit()
	if err != nil {
		return false, nil, err
	}
	if answer.Succeeded {
		return true, to, nil
	}
	found, err := decode((*clientv3.GetResponse)(answer.Responses[0].GetResponseRange()))
	return false, found, err
}

func (w *Witness) Own(ctx context.Context, task, cluster string, epoch int64) (Owner, error) {
	wanted := Owner{Cluster: cluster, Epoch: epoch}
	found, err := w.Owner(ctx, task)
	for err == nil {
		if found != nil && (found.Cluster != cluster || found.Epoch >= epoch) {
			return *found, nil
		}
		var changed bool
		if changed, found, err = w.Change(ctx, task, found, &wanted); changed {
			return wanted, nil
		}
	}
	return Owner{}, err
}

func (w *Witness) Release(ctx context.Context, task, cluster string) error {
	found, err := w.Owner(ctx, task)
	for err == nil && found != nil && found.Cluster == cluster {
		var changed bool
		if changed, found, err = w.Change(ctx, task, found, nil); changed {
			return nil
		}
	}
	return err
}

func (w *Witness) StartLease(ctx context.Context, cluster string, ttl time.Duration) (clientv3.LeaseID, error) {
	lease, err := w.etcd.Grant(ctx, int64(ttl/time.Second))
	if err != nil {
		return 0, err
	}
	_, err = w.etcd.Put(ctx, leaseKey(cluster), cluster, clientv3.WithLease(lease.ID))
	return lease.ID, err
}

func (w *Witness) RenewLease(ctx context.Context, id clientv3.LeaseID) error {
	_, err := w.etcd.KeepAliveOnce(ctx, id)
	if errors.Is(err, rpctypes.ErrLeaseNotFound) {
		return ErrLeaseLost
	}
	return err
}

func (w *Witness) HasLease(ctx context.Context, cluster string) (bool, error) {
	found, err := w.etcd.Get(ctx, leaseKey(cluster))
	return err == nil && len(found.Kvs) > 0, err
}

func encode(owner *Owner) string {
	text, _ := json.Marshal(owner)
	return string(text)
}

func decode(found *clientv3.GetResponse) (*Owner, error) {
	if len(found.Kvs) == 0 {
		return nil, nil
	}
	owner := &Owner{}
	return owner, json.Unmarshal(found.Kvs[0].Value, owner)
}
