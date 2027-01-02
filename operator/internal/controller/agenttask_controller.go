package controller

import (
	"context"
	"encoding/json"
	"fmt"
	"strconv"
	"strings"
	"time"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/equality"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/builder"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/event"
	"sigs.k8s.io/controller-runtime/pkg/log"
	"sigs.k8s.io/controller-runtime/pkg/predicate"

	"github.com/artanebibi/agentvisor/operator/api/v1alpha1"
	"github.com/artanebibi/agentvisor/operator/internal/agent"
)

const (
	MoveAnnotation       = "agents.agentvisor.dev/move-epoch"
	ConditionProgressing = "Progressing"
	pollInterval         = 2 * time.Second
	movePollInterval     = 500 * time.Millisecond
	pauseMargin          = 10 * time.Second
	maxRestarts          = 5
	firstRestartDelay    = 2 * time.Second
)

var ownershipChanged = predicate.Funcs{UpdateFunc: func(e event.UpdateEvent) bool {
	before, was := e.ObjectOld.(*v1alpha1.AgentTask)
	after, is := e.ObjectNew.(*v1alpha1.AgentTask)
	return was && is && (before.Status.GrantedEpoch != after.Status.GrantedEpoch ||
		before.Status.Migration != after.Status.Migration || before.Status.OwnerCluster != after.Status.OwnerCluster)
}}

type AgentTaskReconciler struct {
	client.Client
	GetAgentStatus func(ctx context.Context, ip string, port int32) (*agent.Status, error)
	PauseAgent     func(ctx context.Context, ip string, port int32, deadline time.Duration) (*agent.Status, error)
}

// +kubebuilder:rbac:groups=agents.agentvisor.dev,resources=agenttasks,verbs=get;list;watch
// +kubebuilder:rbac:groups=agents.agentvisor.dev,resources=agenttasks/status,verbs=get;update;patch
// +kubebuilder:rbac:groups=agents.agentvisor.dev,resources=agenttasks/finalizers,verbs=update
// +kubebuilder:rbac:groups="",resources=pods,verbs=get;list;watch;create;delete
// +kubebuilder:rbac:groups="",resources=nodes,verbs=get;list;watch

func (r *AgentTaskReconciler) Reconcile(ctx context.Context, req ctrl.Request) (ctrl.Result, error) {
	task := &v1alpha1.AgentTask{}
	if err := r.Get(ctx, req.NamespacedName, task); err != nil {
		return ctrl.Result{}, client.IgnoreNotFound(err)
	}
	if !task.DeletionTimestamp.IsZero() {
		return ctrl.Result{}, nil
	}

	switch task.Status.Phase {
	case "":
		return r.update(ctx, task, func() {
			task.Status.TaskID = taskID(task)
			task.Status.Epoch = max(1, adoptedEpoch(task))
			task.Status.PodName = podName(task, task.Status.Epoch)
			if adoptedEpoch(task) != 0 {
				setPhase(task, v1alpha1.PhaseResuming, "PodPending", "the task came from another cluster")
				return
			}
			setPhase(task, v1alpha1.PhasePending, "PodPending", "creating the first pod")
		})
	case v1alpha1.PhasePending, v1alpha1.PhaseRunning, v1alpha1.PhasePausing:
		return r.follow(ctx, task)
	case v1alpha1.PhaseMovedAway:
		return r.movedAway(ctx, task)
	case v1alpha1.PhasePaused:
		if task.Status.Migration != "" {
			return ctrl.Result{}, nil
		}
		return r.update(ctx, task, func() { startNextEpoch(task, "the agent has paused") })
	case v1alpha1.PhaseLost:
		if task.Status.Migration != "" {
			return r.update(ctx, task, func() { pausedWithoutPod(task) })
		}
		if at := task.Status.RestartAt; at != nil && time.Until(at.Time) > 0 {
			return ctrl.Result{RequeueAfter: time.Until(at.Time)}, nil
		}
		return r.update(ctx, task, func() {
			task.Status.RestartsWithoutProgress++
			task.Status.StepAtRestart = task.Status.LastCheckpointStep
			startNextEpoch(task, "the agent was lost")
		})
	case v1alpha1.PhaseResuming:
		if err := r.deleteOldPods(ctx, task, task.Status.Epoch); err != nil {
			return ctrl.Result{}, err
		}
		return r.follow(ctx, task)
	default:
		return ctrl.Result{}, nil
	}
}

func (r *AgentTaskReconciler) movedAway(ctx context.Context, task *v1alpha1.AgentTask) (ctrl.Result, error) {
	if err := r.deleteOldPods(ctx, task, task.Status.Epoch+1); err != nil {
		return ctrl.Result{}, err
	}
	epoch := adoptedEpoch(task)
	return r.update(ctx, task, func() {
		if epoch <= task.Status.Epoch {
			setPhase(task, v1alpha1.PhaseMovedAway, "MovedAway", fmt.Sprintf("cluster %s owns the task", task.Status.OwnerCluster))
			return
		}
		task.Status.Epoch = epoch
		task.Status.PodName = podName(task, epoch)
		task.Status.NodeName = ""
		task.Status.Counts = v1alpha1.AgentCounts{}
		task.Status.RestartsWithoutProgress = 0
		setPhase(task, v1alpha1.PhaseResuming, "PodPending", "the task came back to this cluster")
	})
}

func pausedWithoutPod(task *v1alpha1.AgentTask) {
	setPhase(task, v1alpha1.PhasePaused, "NoAgent", "no agent is running, the task can move to another cluster")
}

func (r *AgentTaskReconciler) follow(ctx context.Context, task *v1alpha1.AgentTask) (ctrl.Result, error) {
	pod := &corev1.Pod{}
	err := r.Get(ctx, client.ObjectKey{Namespace: task.Namespace, Name: task.Status.PodName}, pod)
	if apierrors.IsNotFound(err) {
		if task.Status.Phase == v1alpha1.PhasePending || task.Status.Phase == v1alpha1.PhaseResuming {
			if task.Status.Migration != "" {
				return r.update(ctx, task, func() { pausedWithoutPod(task) })
			}
			if task.Spec.Replication != nil && task.Status.GrantedEpoch != task.Status.Epoch {
				return r.update(ctx, task, func() {
					setPhase(task, task.Status.Phase, "WaitingForOwnership", "waiting for agentvisor-sync to record this cluster as the owner")
				})
			}
			return r.createPod(ctx, task)
		}
		return r.update(ctx, task, func() {
			lose(task, "PodGone", "the pod disappeared before the task finished")
		})
	}
	if err != nil {
		return ctrl.Result{}, err
	}
	if !metav1.IsControlledBy(pod, task) {
		return r.update(ctx, task, func() {
			setPhase(task, v1alpha1.PhaseFailed, "PodNameTaken", fmt.Sprintf("pod %s exists but belongs to something else", pod.Name))
		})
	}

	ended := pod.Status.Phase == corev1.PodSucceeded || pod.Status.Phase == corev1.PodFailed
	if !ended {
		down, err := r.nodeIsDown(ctx, pod.Spec.NodeName)
		if err != nil {
			return ctrl.Result{}, err
		}
		if down {
			return r.update(ctx, task, func() {
				task.Status.NodeName = pod.Spec.NodeName
				lose(task, "NodeNotReady", fmt.Sprintf("node %s is not ready", pod.Spec.NodeName))
			})
		}
	}

	var status *agent.Status
	if pod.Status.Phase == corev1.PodRunning {
		status = r.askAgent(ctx, task, pod)
	}
	return r.update(ctx, task, func() {
		task.Status.NodeName = pod.Spec.NodeName
		if status != nil {
			record(task, status)
		}
		reason, move := moveReason(task, pod)
		switch pod.Status.Phase {
		case corev1.PodSucceeded, corev1.PodFailed:
			finish(task, pod)
		case corev1.PodRunning:
			advance(task, status, reason, move)
		default:
			if task.Status.Migration != "" {
				pausedWithoutPod(task)
				return
			}
			if move != "" {
				startMove(task, reason)
				startNextEpoch(task, move)
				return
			}
			reason, message := pendingReason(pod)
			setPhase(task, task.Status.Phase, reason, message)
		}
	})
}

func (r *AgentTaskReconciler) nodeIsDown(ctx context.Context, name string) (bool, error) {
	if name == "" {
		return false, nil
	}
	node := &corev1.Node{}
	if err := r.Get(ctx, client.ObjectKey{Name: name}, node); err != nil {
		return false, client.IgnoreNotFound(err)
	}
	for _, condition := range node.Status.Conditions {
		if condition.Type == corev1.NodeReady {
			return condition.Status != corev1.ConditionTrue, nil
		}
	}
	return false, nil
}

func record(task *v1alpha1.AgentTask, status *agent.Status) {
	if status.Step != nil {
		task.Status.LastCheckpointStep = status.Step
		noteProgress(task)
	}
	task.Status.Counts = v1alpha1.AgentCounts{Steps: status.Counts.Steps, ToolsReplayed: status.Counts.ToolsReplayed}
	if status.StepAbandoned {
		task.Status.StepInterrupted = true
	}
}

func moveReason(task *v1alpha1.AgentTask, pod *corev1.Pod) (string, string) {
	if task.Status.Migration != "" {
		return "Migration", "the task moves to another cluster"
	}
	if task.Annotations[MoveAnnotation] == strconv.FormatInt(task.Status.Epoch, 10) {
		return "MoveRequested", "a move was requested"
	}
	if image, known := pod.Annotations[ImageAnnotation]; known && image != task.Spec.Image {
		return "ImageChanged", "the image changed"
	}
	return "", ""
}

func advance(task *v1alpha1.AgentTask, status *agent.Status, reason, move string) {
	switch {
	case task.Status.Phase == v1alpha1.PhasePausing:
		if status != nil && status.State == agent.StatePaused {
			setPhase(task, v1alpha1.PhasePaused, "AgentPaused", "the agent saved its progress and stopped")
		} else if pauseTimeLeft(task) < -pauseMargin {
			lose(task, "PauseTimedOut", "the agent did not pause in time")
		}
	case move != "":
		startMove(task, reason)
		setPhase(task, v1alpha1.PhasePausing, "MoveRequested", move)
	case task.Status.Phase == v1alpha1.PhaseResuming && (status == nil || status.State == agent.StateStarting):
		setPhase(task, v1alpha1.PhaseResuming, "AgentStarting", "waiting for the agent to take over the task")
	default:
		setPhase(task, v1alpha1.PhaseRunning, "PodRunning", "the agent is running")
	}
}

func pauseTimeLeft(task *v1alpha1.AgentTask) time.Duration {
	deadline := time.Duration(task.Spec.PauseDeadlineSeconds) * time.Second
	if task.Status.MoveStartedAt == nil {
		return deadline
	}
	return deadline - time.Since(task.Status.MoveStartedAt.Time)
}

func startMove(task *v1alpha1.AgentTask, reason string) {
	now := metav1.NowMicro()
	task.Status.MoveStartedAt = &now
	task.Status.MoveReason = reason
}

func startNextEpoch(task *v1alpha1.AgentTask, why string) {
	task.Status.Epoch++
	task.Status.Moves++
	task.Status.PodName = podName(task, task.Status.Epoch)
	task.Status.Counts = v1alpha1.AgentCounts{}
	task.Status.RestartAt = nil
	setPhase(task, v1alpha1.PhaseResuming, "PodPending", why+", creating the next pod")
}

func lose(task *v1alpha1.AgentTask, reason, message string) {
	noteProgress(task)
	if task.Status.MoveStartedAt == nil {
		startMove(task, reason)
	}
	task.Status.MoveReason = reason
	task.Status.StepInterrupted = task.Status.LastCheckpointStep != nil
	restarts := task.Status.RestartsWithoutProgress
	if restarts >= maxRestarts {
		setPhase(task, v1alpha1.PhaseFailed, "TooManyRestarts",
			fmt.Sprintf("gave up after %d restarts without progress, last problem: %s", restarts, message))
		return
	}
	var delay time.Duration
	if restarts > 0 {
		delay = firstRestartDelay << (restarts - 1)
	}
	at := metav1.NewTime(time.Now().Add(delay))
	task.Status.RestartAt = &at
	setPhase(task, v1alpha1.PhaseLost, reason, message)
}

func noteProgress(task *v1alpha1.AgentTask) {
	step, before := task.Status.LastCheckpointStep, task.Status.StepAtRestart
	if step != nil && (before == nil || *step > *before) {
		task.Status.RestartsWithoutProgress = 0
	}
}

func (r *AgentTaskReconciler) deleteOldPods(ctx context.Context, task *v1alpha1.AgentTask, before int64) error {
	pods := &corev1.PodList{}
	if err := r.List(ctx, pods, client.InNamespace(task.Namespace), client.MatchingLabels{TaskLabel: task.Name}); err != nil {
		return err
	}
	for i := range pods.Items {
		pod := &pods.Items[i]
		epoch, err := strconv.ParseInt(pod.Labels[EpochLabel], 10, 64)
		ended := pod.Status.Phase == corev1.PodSucceeded || pod.Status.Phase == corev1.PodFailed
		if err != nil || epoch >= before || ended || !pod.DeletionTimestamp.IsZero() || !metav1.IsControlledBy(pod, task) {
			continue
		}
		if err := r.Delete(ctx, pod, client.Preconditions{UID: &pod.UID}); client.IgnoreNotFound(err) != nil {
			return err
		}
		log.FromContext(ctx).Info("deleted old pod", "pod", pod.Name)
	}
	return nil
}

func (r *AgentTaskReconciler) createPod(ctx context.Context, task *v1alpha1.AgentTask) (ctrl.Result, error) {
	pod := newPod(task)
	err := r.Create(ctx, pod)
	switch {
	case err == nil:
		log.FromContext(ctx).Info("created pod", "pod", pod.Name, "epoch", task.Status.Epoch)
	case apierrors.IsAlreadyExists(err):
	case apierrors.IsInvalid(err):
		return r.update(ctx, task, func() {
			setPhase(task, v1alpha1.PhaseFailed, "InvalidPod", err.Error())
		})
	default:
		return ctrl.Result{}, err
	}
	return ctrl.Result{RequeueAfter: movePollInterval}, nil
}

func (r *AgentTaskReconciler) askAgent(ctx context.Context, task *v1alpha1.AgentTask, pod *corev1.Pod) *agent.Status {
	if pod.Status.PodIP == "" {
		return nil
	}
	var status *agent.Status
	var err error
	if task.Status.Phase == v1alpha1.PhasePausing {
		status, err = r.PauseAgent(ctx, pod.Status.PodIP, task.Spec.ControlPort, max(0, pauseTimeLeft(task)))
	} else {
		status, err = r.GetAgentStatus(ctx, pod.Status.PodIP, task.Spec.ControlPort)
	}
	if err != nil {
		log.FromContext(ctx).V(1).Info("agent did not answer", "pod", pod.Name, "error", err.Error())
		return nil
	}
	if !isFrom(task, status) {
		return nil
	}
	return status
}

func (r *AgentTaskReconciler) update(ctx context.Context, task *v1alpha1.AgentTask, change func()) (ctrl.Result, error) {
	before := task.DeepCopy()
	change()
	if task.Status.Phase == v1alpha1.PhaseRunning || !inProgress(task.Status.Phase) {
		task.Status.MoveStartedAt = nil
		task.Status.MoveReason = ""
		task.Status.StepInterrupted = false
	}
	if !equality.Semantic.DeepEqual(before.Status, task.Status) {
		patch := client.MergeFromWithOptions(before, client.MergeFromWithOptimisticLock{})
		if err := r.Status().Patch(ctx, task, patch); err != nil {
			if apierrors.IsConflict(err) {
				return ctrl.Result{RequeueAfter: 100 * time.Millisecond}, nil
			}
			return ctrl.Result{}, client.IgnoreNotFound(err)
		}
		countChange(&before.Status, &task.Status)
	}
	changed := before.Status.Phase != task.Status.Phase
	if changed {
		log.FromContext(ctx).Info("phase changed", "from", before.Status.Phase, "to", task.Status.Phase, "epoch", task.Status.Epoch)
	}
	switch {
	case !inProgress(task.Status.Phase):
		return ctrl.Result{}, nil
	case changed:
		return ctrl.Result{RequeueAfter: time.Millisecond}, nil
	case task.Status.Phase == v1alpha1.PhasePausing || task.Status.Phase == v1alpha1.PhaseResuming:
		return ctrl.Result{RequeueAfter: movePollInterval}, nil
	default:
		return ctrl.Result{RequeueAfter: pollInterval}, nil
	}
}

func isFrom(task *v1alpha1.AgentTask, status *agent.Status) bool {
	return status.TaskID == taskID(task) && status.Epoch == task.Status.Epoch
}

func inProgress(phase v1alpha1.AgentTaskPhase) bool {
	switch phase {
	case v1alpha1.PhasePending, v1alpha1.PhaseRunning, v1alpha1.PhasePausing, v1alpha1.PhasePaused, v1alpha1.PhaseLost, v1alpha1.PhaseResuming:
		return true
	}
	return false
}

func setPhase(task *v1alpha1.AgentTask, phase v1alpha1.AgentTaskPhase, reason, message string) {
	task.Status.Phase = phase
	progressing := metav1.ConditionFalse
	if inProgress(phase) {
		progressing = metav1.ConditionTrue
	}
	meta.SetStatusCondition(&task.Status.Conditions, metav1.Condition{
		Type:               ConditionProgressing,
		Status:             progressing,
		Reason:             reason,
		Message:            message,
		ObservedGeneration: task.Generation,
	})
}

func pendingReason(pod *corev1.Pod) (string, string) {
	for _, container := range pod.Status.ContainerStatuses {
		if waiting := container.State.Waiting; waiting != nil && waiting.Reason != "" {
			return waiting.Reason, waiting.Message
		}
	}
	for _, condition := range pod.Status.Conditions {
		if condition.Type == corev1.PodScheduled && condition.Status == corev1.ConditionFalse && condition.Reason != "" {
			return condition.Reason, condition.Message
		}
	}
	return "PodPending", "waiting for the pod to start"
}

func finish(task *v1alpha1.AgentTask, pod *corev1.Pod) {
	ended := endedContainer(pod)
	if ended == nil {
		lose(task, "PodStopped", strings.TrimSpace("the pod was stopped by the node: "+pod.Status.Reason+" "+pod.Status.Message))
		return
	}

	detail := strings.TrimSpace(ended.Message)
	report := &agent.Status{}
	if json.Unmarshal([]byte(ended.Message), report) == nil {
		if isFrom(task, report) {
			record(task, report)
		}
		detail = report.Detail
	}

	switch code := ended.ExitCode; {
	case code == agent.ExitFinished:
		setPhase(task, v1alpha1.PhaseSucceeded, "Finished", "the agent finished the task")
	case code == agent.ExitNeedsAttention:
		setPhase(task, v1alpha1.PhaseNeedsAttention, "UncertainToolCall", detail)
	case code == agent.ExitPaused:
		if task.Status.MoveStartedAt == nil {
			startMove(task, "AgentStopped")
		}
		setPhase(task, v1alpha1.PhasePaused, "AgentPaused", "the agent saved its progress and stopped")
	case code == agent.ExitStale:
		lose(task, "OwnershipRefused", "the agent does not own the task: "+detail)
	case code > 128:
		lose(task, "AgentKilled", fmt.Sprintf("the agent was killed, exit code %d (%s)", code, ended.Reason))
	default:
		lose(task, "AgentError", fmt.Sprintf("exit code %d: %s", code, detail))
	}
}

func (r *AgentTaskReconciler) SetupWithManager(mgr ctrl.Manager) error {
	return ctrl.NewControllerManagedBy(mgr).
		For(&v1alpha1.AgentTask{}, builder.WithPredicates(predicate.Or(
			predicate.GenerationChangedPredicate{}, predicate.AnnotationChangedPredicate{}, ownershipChanged,
		))).
		Owns(&corev1.Pod{}).
		Watches(&corev1.Pod{}, countStaleWrites).
		Named("agenttask").
		Complete(r)
}
