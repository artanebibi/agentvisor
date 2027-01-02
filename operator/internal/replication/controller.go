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
	"github.com/artanebibi/agentvisor/operator/internal/witness"
)

const (
	ConditionReplicating = "Replicating"
	ConditionOwned       = "Owned"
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
	Keeper  *Keeper
	Connect func(endpoint, peer string) (*Client, error)
	Witness func(endpoint string) (*witness.Witness, error)

	connected  *v1alpha1.ClusterPeer
	connection *Client
}

func (r *PeerReconciler) Reconcile(ctx context.Context, req ctrl.Request) (ctrl.Result, error) {
	peers := &v1alpha1.ClusterPeerList{}
	if err := r.List(ctx, peers, client.InNamespace(req.Namespace)); err != nil {
		return ctrl.Result{}, err
	}
	if len(peers.Items) != 1 {
		r.Peer.name.Store("")
		r.Shipper.SetClient(nil)
		r.connected = nil
		for i := range peers.Items {
			if err := r.report(ctx, &peers.Items[i], fmt.Errorf("found %d ClusterPeers, only one is supported", len(peers.Items))); err != nil {
				return ctrl.Result{}, err
			}
		}
		return ctrl.Result{}, nil
	}
	peer := &peers.Items[0]
	err := r.connect(peer)
	if err == nil {
		err = r.connection.Ping(ctx)
	}
	return ctrl.Result{RequeueAfter: statusInterval}, r.report(ctx, peer, err)
}

func (r *PeerReconciler) connect(peer *v1alpha1.ClusterPeer) error {
	if r.connected != nil && r.connected.Name == peer.Name && r.connected.Spec == peer.Spec {
		return nil
	}
	connection, err := r.Connect(peer.Spec.SyncEndpoint, peer.Name)
	if err != nil {
		return err
	}
	if r.connected == nil || r.connected.Spec.Witness != peer.Spec.Witness {
		settings := peer.Spec.Witness
		w, err := r.Witness(settings.Endpoint)
		if err != nil {
			return err
		}
		r.Keeper.Configure(w, time.Duration(settings.LeaseTTLSeconds)*time.Second, time.Duration(settings.LeaseMarginSeconds)*time.Second)
	}
	if r.connection != nil {
		r.connection.HTTP.CloseIdleConnections()
	}
	r.connected, r.connection = peer.DeepCopy(), connection
	r.Peer.name.Store(peer.Name)
	r.Shipper.SetClient(connection)
	return nil
}

func (r *PeerReconciler) report(ctx context.Context, peer *v1alpha1.ClusterPeer, problem error) error {
	before := peer.DeepCopy()
	lag, lastAck := r.Shipper.Progress()
	peer.Status.Reachable = problem == nil
	peer.Status.Message = ""
	lease := r.Keeper.Problem()
	peer.Status.LeaseHeld = lease == nil
	if lease != nil {
		peer.Status.Message = "no cluster lease: " + lease.Error()
	}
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
	Keeper         *Keeper
	DatabaseSecret v1alpha1.SecretKeyRef
}

func (r *TaskReconciler) Reconcile(ctx context.Context, req ctrl.Request) (ctrl.Result, error) {
	task := &v1alpha1.AgentTask{}
	if err := r.Get(ctx, req.NamespacedName, task); err != nil {
		return ctrl.Result{}, client.IgnoreNotFound(err)
	}
	id := task.Status.TaskID
	known := meta.FindStatusCondition(task.Status.Conditions, ConditionReplicating)
	if id == "" || !task.DeletionTimestamp.IsZero() || task.Status.Phase == v1alpha1.PhaseMovedAway || (task.Spec.Replication == nil && known == nil) {
		return ctrl.Result{}, nil
	}

	before := task.DeepCopy()
	again := ctrl.Result{}
	if problem := r.problem(task); problem != "" {
		setReplicating(task, metav1.ConditionFalse, problem)
		again.RequeueAfter = statusInterval
	} else if task.Spec.Replication == nil {
		if err := r.Keeper.Release(ctx, id); err != nil {
			return ctrl.Result{}, err
		}
		if err := r.Store.Unregister(ctx, id); err != nil {
			return ctrl.Result{}, err
		}
		task.Status.ReplicatedSeq, task.Status.OwnerCluster, task.Status.GrantedEpoch = 0, "", 0
		meta.RemoveStatusCondition(&task.Status.Conditions, ConditionOwned)
		meta.RemoveStatusCondition(&task.Status.Conditions, ConditionReplicating)
	} else if mine, err := r.own(ctx, task); err != nil {
		again.RequeueAfter = statusInterval
	} else if !mine {
		setReplicating(task, metav1.ConditionFalse, fmt.Sprintf("cluster %s owns the task", task.Status.OwnerCluster))
		if !hasEnded(task) {
			task.Status.Phase, task.Status.Migration = v1alpha1.PhaseMovedAway, ""
		}
	} else {
		definition, err := json.Marshal(Definition{Namespace: task.Namespace, Name: task.Name, Spec: task.Spec})
		if err != nil {
			return ctrl.Result{}, err
		}
		if task.Status.Migration != "" {
			again.RequeueAfter = statusInterval
		} else if err := r.Store.Register(ctx, id, string(definition)); state.IsLeaseExpired(err) {
			return ctrl.Result{RequeueAfter: statusInterval}, r.save(ctx, before, task)
		} else if err != nil {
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
	err := r.save(ctx, before, task)
	if apierrors.IsConflict(err) {
		return ctrl.Result{RequeueAfter: 200 * time.Millisecond}, nil
	}
	return again, err
}

func (r *TaskReconciler) save(ctx context.Context, before, task *v1alpha1.AgentTask) error {
	if equality.Semantic.DeepEqual(before.Status, task.Status) {
		return nil
	}
	return client.IgnoreNotFound(r.Status().Patch(ctx, task, client.MergeFromWithOptions(before, client.MergeFromWithOptimisticLock{})))
}

func (r *TaskReconciler) own(ctx context.Context, task *v1alpha1.AgentTask) (bool, error) {
	id, epoch := task.Status.TaskID, task.Status.Epoch
	if task.Status.OwnerCluster == r.Keeper.Cluster && task.Status.GrantedEpoch == epoch {
		return true, nil
	}
	owner, err := r.Keeper.Own(ctx, id, epoch)
	if err != nil {
		setOwned(task, metav1.ConditionUnknown, "WitnessUnreachable", err.Error())
		return false, err
	}
	task.Status.OwnerCluster, task.Status.GrantedEpoch = owner.Cluster, 0
	if owner.Cluster != r.Keeper.Cluster {
		setOwned(task, metav1.ConditionFalse, "OwnedElsewhere", fmt.Sprintf("cluster %s owns the task since epoch %d", owner.Cluster, owner.Epoch))
		return false, r.Store.GiveUp(ctx, id, owner.Cluster, owner.Epoch)
	}
	if owner.Epoch != epoch {
		setOwned(task, metav1.ConditionFalse, "NewerEpoch", fmt.Sprintf("the witness already knows epoch %d", owner.Epoch))
		return true, nil
	}
	if err := r.Store.Adopt(ctx, id); err != nil {
		return false, err
	}
	task.Status.GrantedEpoch = epoch
	setOwned(task, metav1.ConditionTrue, "Recorded", "the witness names this cluster as the owner")
	return true, nil
}

func (r *TaskReconciler) problem(task *v1alpha1.AgentTask) string {
	switch {
	case task.Spec.Replication == nil:
		return ""
	case r.Peer.Name() != task.Spec.Replication.Peer:
		return fmt.Sprintf("there is no ClusterPeer named %s", task.Spec.Replication.Peer)
	case task.Spec.DatabaseSecretRef != r.DatabaseSecret:
		return fmt.Sprintf("replicated tasks must use the database in secret %s", r.DatabaseSecret.Name)
	}
	return ""
}

func hasEnded(task *v1alpha1.AgentTask) bool {
	switch task.Status.Phase {
	case v1alpha1.PhaseSucceeded, v1alpha1.PhaseFailed, v1alpha1.PhaseNeedsAttention:
		return true
	}
	return false
}

func setOwned(task *v1alpha1.AgentTask, status metav1.ConditionStatus, reason, message string) {
	meta.SetStatusCondition(&task.Status.Conditions, metav1.Condition{
		Type: ConditionOwned, Status: status, Reason: reason, Message: message, ObservedGeneration: task.Generation,
	})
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
