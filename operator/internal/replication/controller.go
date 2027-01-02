package replication

import (
	"context"
	"encoding/json"
	"fmt"
	"sync/atomic"
	"time"

	"k8s.io/apimachinery/pkg/api/equality"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"github.com/artanebibi/agentvisor/operator/api/v1alpha1"
	"github.com/artanebibi/agentvisor/operator/internal/state"
)

const (
	ConditionReplicating = "Replicating"
	statusInterval       = 2 * time.Second
)

type Definition struct {
	Namespace string                 `json:"namespace"`
	Name      string                 `json:"name"`
	Spec      v1alpha1.AgentTaskSpec `json:"spec"`
}

type Peer struct{ name atomic.Value }

func (p *Peer) Name() string {
	name, _ := p.name.Load().(string)
	return name
}

type PeerReconciler struct {
	client.Client
	Peer    *Peer
	Shipper *Shipper
	Connect func(endpoint, peer string) (*Client, error)
}

func (r *PeerReconciler) Reconcile(ctx context.Context, req ctrl.Request) (ctrl.Result, error) {
	peers := &v1alpha1.ClusterPeerList{}
	if err := r.List(ctx, peers, client.InNamespace(req.Namespace)); err != nil {
		return ctrl.Result{}, err
	}
	if len(peers.Items) != 1 {
		r.Peer.name.Store("")
		r.Shipper.SetClient(nil)
		for i := range peers.Items {
			if err := r.report(ctx, &peers.Items[i], fmt.Errorf("found %d ClusterPeers, only one is supported", len(peers.Items))); err != nil {
				return ctrl.Result{}, err
			}
		}
		return ctrl.Result{}, nil
	}
	peer := &peers.Items[0]
	connection, err := r.Connect(peer.Spec.SyncEndpoint, peer.Name)
	if err == nil {
		r.Peer.name.Store(peer.Name)
		r.Shipper.SetClient(connection)
		err = connection.Ping(ctx)
	}
	return ctrl.Result{RequeueAfter: statusInterval}, r.report(ctx, peer, err)
}

func (r *PeerReconciler) report(ctx context.Context, peer *v1alpha1.ClusterPeer, problem error) error {
	before := peer.DeepCopy()
	lag, lastAck := r.Shipper.Progress()
	peer.Status.Reachable = problem == nil
	peer.Status.Message = ""
	if problem != nil {
		peer.Status.Message = problem.Error()
	}
	peer.Status.ReplicationLagRows = lag
	if !lastAck.IsZero() {
		at := metav1.NewTime(lastAck.Truncate(time.Second))
		peer.Status.LastAck = &at
	}
	if equality.Semantic.DeepEqual(before.Status, peer.Status) {
		return nil
	}
	return client.IgnoreNotFound(r.Status().Patch(ctx, peer, client.MergeFrom(before)))
}

func (r *PeerReconciler) SetupWithManager(mgr ctrl.Manager) error {
	return ctrl.NewControllerManagedBy(mgr).For(&v1alpha1.ClusterPeer{}).Complete(r)
}

type TaskReconciler struct {
	client.Client
	Peer           *Peer
	Store          *state.Store
	DatabaseSecret v1alpha1.SecretKeyRef
}

func (r *TaskReconciler) Reconcile(ctx context.Context, req ctrl.Request) (ctrl.Result, error) {
	task := &v1alpha1.AgentTask{}
	if err := r.Get(ctx, req.NamespacedName, task); err != nil {
		return ctrl.Result{}, client.IgnoreNotFound(err)
	}
	id := task.Status.TaskID
	known := meta.FindStatusCondition(task.Status.Conditions, ConditionReplicating)
	if id == "" || !task.DeletionTimestamp.IsZero() || (task.Spec.Replication == nil && known == nil) {
		return ctrl.Result{}, nil
	}

	before := task.DeepCopy()
	again := ctrl.Result{}
	if problem := r.problem(task); problem != "" {
		if err := r.Store.Unregister(ctx, id); err != nil {
			return ctrl.Result{}, err
		}
		task.Status.ReplicatedSeq = 0
		setReplicating(task, metav1.ConditionFalse, problem)
		again.RequeueAfter = 10 * statusInterval
	} else {
		definition, err := json.Marshal(Definition{Namespace: task.Namespace, Name: task.Name, Spec: task.Spec})
		if err != nil {
			return ctrl.Result{}, err
		}
		if err := r.Store.Register(ctx, id, string(definition)); err != nil {
			return ctrl.Result{}, err
		}
		tasks, err := r.Store.Replicated(ctx)
		if err != nil {
			return ctrl.Result{}, err
		}
		for _, found := range tasks {
			if found.ID == id && found.Acked != nil {
				task.Status.ReplicatedSeq = *found.Acked
				setReplicating(task, metav1.ConditionTrue, "the peer has a copy")
			} else if found.ID == id {
				setReplicating(task, metav1.ConditionFalse, "waiting for the first copy")
			}
			if found.ID == id && (found.Lag() != 0 || found.Acked == nil) {
				again.RequeueAfter = statusInterval
			}
		}
	}
	if equality.Semantic.DeepEqual(before.Status, task.Status) {
		return again, nil
	}
	err := r.Status().Patch(ctx, task, client.MergeFromWithOptions(before, client.MergeFromWithOptimisticLock{}))
	if apierrors.IsConflict(err) {
		return ctrl.Result{RequeueAfter: 200 * time.Millisecond}, nil
	}
	return again, client.IgnoreNotFound(err)
}

func (r *TaskReconciler) problem(task *v1alpha1.AgentTask) string {
	switch {
	case task.Spec.Replication == nil:
		return "replication was switched off"
	case r.Peer.Name() != task.Spec.Replication.Peer:
		return fmt.Sprintf("there is no ClusterPeer named %s", task.Spec.Replication.Peer)
	case task.Spec.DatabaseSecretRef != r.DatabaseSecret:
		return fmt.Sprintf("replicated tasks must use the database in secret %s", r.DatabaseSecret.Name)
	}
	return ""
}

func setReplicating(task *v1alpha1.AgentTask, status metav1.ConditionStatus, message string) {
	reason := "Copying"
	if status == metav1.ConditionFalse {
		reason = "NotCopied"
	}
	meta.SetStatusCondition(&task.Status.Conditions, metav1.Condition{
		Type: ConditionReplicating, Status: status, Reason: reason, Message: message, ObservedGeneration: task.Generation,
	})
}

func (r *TaskReconciler) SetupWithManager(mgr ctrl.Manager) error {
	return ctrl.NewControllerManagedBy(mgr).For(&v1alpha1.AgentTask{}).Complete(r)
}
