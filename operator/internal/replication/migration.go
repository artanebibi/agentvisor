package replication

import (
	"context"
	"fmt"
	"reflect"
	"time"

	"k8s.io/apimachinery/pkg/api/equality"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/controller/controllerutil"
	"sigs.k8s.io/controller-runtime/pkg/log"

	"github.com/artanebibi/agentvisor/operator/api/v1alpha1"
	"github.com/artanebibi/agentvisor/operator/internal/state"
)

const (
	cancelFinalizer   = "agents.agentvisor.dev/cancel-move"
	migrationInterval = 200 * time.Millisecond
	smallLag          = 100
)

type MigrationReconciler struct {
	client.Client
	Reader  client.Reader
	Store   *state.Store
	Keeper  *Keeper
	Shipper *Shipper
	Peer    *Peer
}

func (r *MigrationReconciler) Reconcile(ctx context.Context, req ctrl.Request) (ctrl.Result, error) {
	move := &v1alpha1.AgentMigration{}
	if err := r.Reader.Get(ctx, req.NamespacedName, move); err != nil {
		return ctrl.Result{}, client.IgnoreNotFound(err)
	}
	ended := move.Status.Phase == v1alpha1.MigrationDone || move.Status.Phase == v1alpha1.MigrationFailed
	if ended || (!move.DeletionTimestamp.IsZero() && move.Status.Phase == "") {
		if controllerutil.RemoveFinalizer(move, cancelFinalizer) {
			return ctrl.Result{}, ignoreRace(r.Update(ctx, move))
		}
		return ctrl.Result{}, nil
	}
	if move.DeletionTimestamp.IsZero() && controllerutil.AddFinalizer(move, cancelFinalizer) {
		return ctrl.Result{RequeueAfter: time.Millisecond}, ignoreRace(r.Update(ctx, move))
	}

	before := move.DeepCopy()
	if err := r.advance(ctx, move); err != nil {
		if apierrors.IsConflict(err) {
			return ctrl.Result{RequeueAfter: migrationInterval}, nil
		}
		move.Status.Message = err.Error()
	}
	if move.Status.Phase != before.Status.Phase {
		log.FromContext(ctx).Info("migration", "phase", move.Status.Phase, "message", move.Status.Message)
	}
	if !equality.Semantic.DeepEqual(before.Status, move.Status) {
		if err := r.Status().Patch(ctx, move, client.MergeFromWithOptions(before, client.MergeFromWithOptimisticLock{})); err != nil {
			return ctrl.Result{RequeueAfter: migrationInterval}, ignoreRace(err)
		}
	}
	return ctrl.Result{RequeueAfter: migrationInterval}, nil
}

func ignoreRace(err error) error {
	if apierrors.IsConflict(err) {
		return nil
	}
	return client.IgnoreNotFound(err)
}

func (r *MigrationReconciler) advance(ctx context.Context, move *v1alpha1.AgentMigration) error {
	status := &move.Status
	if status.Phase == "" {
		status.Phase, status.StartedAt = v1alpha1.MigrationPending, now()
		return nil
	}
	if status.Phase == v1alpha1.MigrationHandover {
		return r.handOver(ctx, move)
	}

	task := &v1alpha1.AgentTask{}
	err := r.Reader.Get(ctx, client.ObjectKey{Namespace: move.Namespace, Name: move.Spec.TaskRef}, task)
	if apierrors.IsNotFound(err) {
		fail(move, "the task does not exist")
		return nil
	}
	if err != nil {
		return err
	}
	limit := time.Duration(move.Spec.TimeoutSeconds) * time.Second
	switch {
	case !move.DeletionTimestamp.IsZero():
		return r.cancel(ctx, move, task, "the migration was deleted")
	case !task.DeletionTimestamp.IsZero():
		return r.cancel(ctx, move, task, "the task was deleted")
	case hasEnded(task):
		return r.cancel(ctx, move, task, fmt.Sprintf("the task has already ended (%s)", task.Status.Phase))
	case time.Since(status.StartedAt.Time) > limit:
		why := fmt.Sprintf("not finished after %s", limit)
		if status.Message != "" {
			why += ", last problem: " + status.Message
		}
		return r.cancel(ctx, move, task, why)
	}

	switch status.Phase {
	case v1alpha1.MigrationPending:
		return r.check(ctx, move, task)
	case v1alpha1.MigrationPrecopy:
		found, err := r.replicated(ctx, status.TaskID)
		if err != nil {
			return err
		}
		if found == nil || found.Acked == nil || found.Lag() > smallLag {
			status.Message = "waiting until the copy is almost complete"
			return nil
		}
		if task.Status.Migration != "" && task.Status.Migration != move.Name {
			fail(move, fmt.Sprintf("migration %s is already moving the task", task.Status.Migration))
			return nil
		}
		if err := r.patch(ctx, task, func() { task.Status.Migration = move.Name }); err != nil {
			return err
		}
		status.Phase, status.Message, status.PauseRequestedAt = v1alpha1.MigrationPausing, "", now()
	case v1alpha1.MigrationPausing:
		if task.Status.Migration != move.Name {
			fail(move, "the move was cancelled")
			return nil
		}
		if task.Status.Phase != v1alpha1.PhasePaused {
			status.Message = "waiting for the agent to pause"
			return nil
		}
		found, err := r.replicated(ctx, status.TaskID)
		if err != nil {
			return err
		}
		if found != nil {
			status.FinalSyncRows = found.Lag()
		}
		status.Epoch = task.Status.Epoch
		status.Phase, status.Message, status.PausedAt = v1alpha1.MigrationFinalSync, "", now()
		status.PauseSeconds = between(status.PauseRequestedAt, status.PausedAt)
	case v1alpha1.MigrationFinalSync:
		return r.finalSync(ctx, move, task)
	}
	return nil
}

func (r *MigrationReconciler) check(ctx context.Context, move *v1alpha1.AgentMigration, task *v1alpha1.AgentTask) error {
	switch {
	case task.Spec.Replication == nil:
		fail(move, "the task is not replicated, set spec.replication first")
		return nil
	case task.Spec.Replication.Peer != move.Spec.TargetPeer || r.Peer.Name() != move.Spec.TargetPeer:
		fail(move, fmt.Sprintf("cluster %s is not the peer that holds the copy", move.Spec.TargetPeer))
		return nil
	case task.Status.Phase == v1alpha1.PhaseMovedAway:
		fail(move, fmt.Sprintf("cluster %s already owns the task", task.Status.OwnerCluster))
		return nil
	case task.Status.TaskID == "":
		move.Status.Message = "waiting for the task to start"
		return nil
	}
	if err := r.Keeper.Problem(); err != nil {
		return fmt.Errorf("no cluster lease: %w", err)
	}
	problem, err := r.Shipper.Client().Check(ctx, task.Status.TaskID, Definition{Namespace: task.Namespace, Name: task.Name, Spec: task.Spec})
	if err != nil {
		return err
	}
	if problem != "" {
		fail(move, fmt.Sprintf("cluster %s cannot take the task: %s", move.Spec.TargetPeer, problem))
		return nil
	}
	move.Status.TaskID = task.Status.TaskID
	move.Status.Phase, move.Status.Message = v1alpha1.MigrationPrecopy, ""
	return nil
}

func (r *MigrationReconciler) finalSync(ctx context.Context, move *v1alpha1.AgentMigration, task *v1alpha1.AgentTask) error {
	status := &move.Status
	if task.Status.Migration != move.Name || task.Status.Phase != v1alpha1.PhasePaused {
		fail(move, "the move was cancelled")
		return nil
	}
	if err := r.Store.Freeze(ctx, status.TaskID, status.Epoch+1); err != nil {
		return err
	}
	found, err := r.replicated(ctx, status.TaskID)
	if err != nil {
		return err
	}
	if found == nil || found.Acked == nil || found.Lag() != 0 {
		status.Message = "sending the last changes"
		return nil
	}
	here, err := r.Store.Summary(ctx, status.TaskID)
	if err != nil {
		return err
	}
	there, err := r.Shipper.Client().Summary(ctx, status.TaskID)
	if err != nil {
		return err
	}
	if !reflect.DeepEqual(here, there) {
		return r.cancel(ctx, move, task, "the copy differs from the original")
	}
	status.Phase, status.Message, status.SyncedAt = v1alpha1.MigrationHandover, "", now()
	status.FinalSyncSeconds = between(status.PausedAt, status.SyncedAt)
	return nil
}

func (r *MigrationReconciler) handOver(ctx context.Context, move *v1alpha1.AgentMigration) error {
	status, target := &move.Status, move.Spec.TargetPeer
	owner, err := r.Keeper.GiveTo(ctx, status.TaskID, target, status.Epoch+2)
	if err != nil {
		return err
	}
	if owner.Cluster != target {
		return fmt.Errorf("the witness names cluster %s as the owner", owner.Cluster)
	}
	if err := r.Store.HandOver(ctx, status.TaskID, target); err != nil {
		return err
	}
	task := &v1alpha1.AgentTask{}
	err = r.Reader.Get(ctx, client.ObjectKey{Namespace: move.Namespace, Name: move.Spec.TaskRef}, task)
	if client.IgnoreNotFound(err) != nil {
		return err
	}
	if err == nil && task.Status.TaskID == status.TaskID && task.Status.Migration == move.Name {
		if err := r.patch(ctx, task, func() {
			task.Status.Phase, task.Status.Migration = v1alpha1.PhaseMovedAway, ""
			task.Status.OwnerCluster, task.Status.GrantedEpoch = target, 0
			setOwned(task, metav1.ConditionFalse, "MovedAway", fmt.Sprintf("the task moved to cluster %s", target))
			setReplicating(task, metav1.ConditionFalse, fmt.Sprintf("cluster %s owns the task", target))
		}); err != nil {
			return err
		}
	}
	answer, err := r.Shipper.Client().Start(ctx, status.TaskID)
	if err != nil {
		return err
	}
	status.Message = answer.Message
	if answer.Working {
		status.Phase, status.Message, status.FinishedAt = v1alpha1.MigrationDone, "", now()
		status.HandoverSeconds = between(status.PauseRequestedAt, status.FinishedAt)
	}
	return nil
}

func (r *MigrationReconciler) cancel(ctx context.Context, move *v1alpha1.AgentMigration, task *v1alpha1.AgentTask, why string) error {
	if task.Status.Migration == move.Name {
		if err := r.patch(ctx, task, func() {
			task.Status.Migration = ""
			if move.Status.Phase == v1alpha1.MigrationFinalSync {
				task.Status.Epoch = move.Status.Epoch + 1
			}
		}); err != nil {
			return err
		}
	}
	fail(move, why)
	return nil
}

func (r *MigrationReconciler) replicated(ctx context.Context, id string) (*state.Task, error) {
	tasks, err := r.Store.Replicated(ctx)
	for i := range tasks {
		if tasks[i].ID == id {
			return &tasks[i], nil
		}
	}
	return nil, err
}

func (r *MigrationReconciler) patch(ctx context.Context, task *v1alpha1.AgentTask, change func()) error {
	before := task.DeepCopy()
	change()
	return r.Status().Patch(ctx, task, client.MergeFromWithOptions(before, client.MergeFromWithOptimisticLock{}))
}

func fail(move *v1alpha1.AgentMigration, why string) {
	move.Status.Phase, move.Status.Message, move.Status.FinishedAt = v1alpha1.MigrationFailed, why, now()
}

func now() *metav1.MicroTime {
	at := metav1.NowMicro()
	return &at
}

func between(from, to *metav1.MicroTime) string {
	return fmt.Sprintf("%.1f", to.Sub(from.Time).Seconds())
}

func (r *MigrationReconciler) SetupWithManager(mgr ctrl.Manager) error {
	return ctrl.NewControllerManagedBy(mgr).For(&v1alpha1.AgentMigration{}).Complete(r)
}
