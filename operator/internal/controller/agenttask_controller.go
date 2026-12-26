package controller

import (
	"context"
	"encoding/json"
	"fmt"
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
	"sigs.k8s.io/controller-runtime/pkg/log"
	"sigs.k8s.io/controller-runtime/pkg/predicate"

	"github.com/artanebibi/agentvisor/operator/api/v1alpha1"
	"github.com/artanebibi/agentvisor/operator/internal/agent"
)

const (
	ConditionProgressing = "Progressing"
	pollInterval         = 2 * time.Second
)

type AgentTaskReconciler struct {
	client.Client
	GetAgentStatus func(ctx context.Context, ip string, port int32) (*agent.Status, error)
}

// +kubebuilder:rbac:groups=agents.agentvisor.dev,resources=agenttasks,verbs=get;list;watch
// +kubebuilder:rbac:groups=agents.agentvisor.dev,resources=agenttasks/status,verbs=get;update;patch
// +kubebuilder:rbac:groups=agents.agentvisor.dev,resources=agenttasks/finalizers,verbs=update
// +kubebuilder:rbac:groups="",resources=pods,verbs=get;list;watch;create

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
			task.Status.Epoch = 1
			task.Status.PodName = podName(task, 1)
			setPhase(task, v1alpha1.PhasePending, "PodPending", "creating the first pod")
		}, time.Millisecond)
	case v1alpha1.PhasePending, v1alpha1.PhaseRunning:
		return r.follow(ctx, task)
	default:
		return ctrl.Result{}, nil
	}
}

func (r *AgentTaskReconciler) follow(ctx context.Context, task *v1alpha1.AgentTask) (ctrl.Result, error) {
	pod := &corev1.Pod{}
	err := r.Get(ctx, client.ObjectKey{Namespace: task.Namespace, Name: task.Status.PodName}, pod)
	if apierrors.IsNotFound(err) {
		if task.Status.Phase == v1alpha1.PhaseRunning {
			return r.update(ctx, task, func() {
				setPhase(task, v1alpha1.PhaseLost, "PodGone", "the pod disappeared before the task finished")
			}, 0)
		}
		return r.createPod(ctx, task)
	}
	if err != nil {
		return ctrl.Result{}, err
	}
	if !metav1.IsControlledBy(pod, task) {
		return r.update(ctx, task, func() {
			setPhase(task, v1alpha1.PhaseFailed, "PodNameTaken", fmt.Sprintf("pod %s exists but belongs to something else", pod.Name))
		}, 0)
	}

	var step *int64
	if pod.Status.Phase == corev1.PodRunning {
		step = r.currentStep(ctx, task, pod)
	}
	next := pollInterval
	if pod.Status.Phase == corev1.PodSucceeded || pod.Status.Phase == corev1.PodFailed {
		next = 0
	}
	return r.update(ctx, task, func() {
		task.Status.NodeName = pod.Spec.NodeName
		if step != nil {
			task.Status.LastCheckpointStep = step
		}
		switch pod.Status.Phase {
		case corev1.PodSucceeded, corev1.PodFailed:
			finish(task, pod)
		case corev1.PodRunning:
			setPhase(task, v1alpha1.PhaseRunning, "PodRunning", "the agent is running")
		default:
			reason, message := pendingReason(pod)
			setPhase(task, task.Status.Phase, reason, message)
		}
	}, next)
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
		}, 0)
	default:
		return ctrl.Result{}, err
	}
	return ctrl.Result{RequeueAfter: pollInterval}, nil
}

func (r *AgentTaskReconciler) currentStep(ctx context.Context, task *v1alpha1.AgentTask, pod *corev1.Pod) *int64 {
	if pod.Status.PodIP == "" {
		return nil
	}
	status, err := r.GetAgentStatus(ctx, pod.Status.PodIP, task.Spec.ControlPort)
	if err != nil {
		log.FromContext(ctx).V(1).Info("agent did not answer", "pod", pod.Name, "error", err.Error())
		return nil
	}
	return stepOf(task, status)
}

func (r *AgentTaskReconciler) update(
	ctx context.Context, task *v1alpha1.AgentTask, change func(), next time.Duration,
) (ctrl.Result, error) {
	before := task.DeepCopy()
	change()
	if !equality.Semantic.DeepEqual(before.Status, task.Status) {
		patch := client.MergeFromWithOptions(before, client.MergeFromWithOptimisticLock{})
		if err := r.Status().Patch(ctx, task, patch); err != nil {
			if apierrors.IsConflict(err) {
				return ctrl.Result{RequeueAfter: 100 * time.Millisecond}, nil
			}
			return ctrl.Result{}, client.IgnoreNotFound(err)
		}
		if before.Status.Phase != task.Status.Phase {
			log.FromContext(ctx).Info("phase changed", "from", before.Status.Phase, "to", task.Status.Phase)
		}
	}
	return ctrl.Result{RequeueAfter: next}, nil
}

func stepOf(task *v1alpha1.AgentTask, status *agent.Status) *int64 {
	if status.TaskID != taskID(task) || status.Epoch != task.Status.Epoch {
		return nil
	}
	return status.Step
}

func setPhase(task *v1alpha1.AgentTask, phase v1alpha1.AgentTaskPhase, reason, message string) {
	task.Status.Phase = phase
	progressing := metav1.ConditionFalse
	if phase == v1alpha1.PhasePending || phase == v1alpha1.PhaseRunning {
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
	var ended *corev1.ContainerStateTerminated
	for _, container := range pod.Status.ContainerStatuses {
		if container.Name == containerName {
			ended = container.State.Terminated
		}
	}
	if ended == nil {
		setPhase(task, v1alpha1.PhaseLost, "PodStopped", strings.TrimSpace("the pod was stopped by the node: "+pod.Status.Reason+" "+pod.Status.Message))
		return
	}

	detail := strings.TrimSpace(ended.Message)
	report := &agent.Status{}
	if json.Unmarshal([]byte(ended.Message), report) == nil {
		if step := stepOf(task, report); step != nil {
			task.Status.LastCheckpointStep = step
		}
		detail = report.Detail
	}

	switch code := ended.ExitCode; {
	case code == agent.ExitFinished:
		setPhase(task, v1alpha1.PhaseSucceeded, "Finished", "the agent finished the task")
	case code == agent.ExitNeedsAttention:
		setPhase(task, v1alpha1.PhaseNeedsAttention, "UncertainToolCall", detail)
	case code == agent.ExitPaused:
		setPhase(task, v1alpha1.PhaseLost, "AgentPaused", "the agent was told to stop before the task finished")
	case code == agent.ExitStale:
		setPhase(task, v1alpha1.PhaseLost, "OwnershipRefused", "the agent does not own the task: "+detail)
	case code > 128:
		setPhase(task, v1alpha1.PhaseLost, "AgentKilled", fmt.Sprintf("the agent was killed, exit code %d (%s)", code, ended.Reason))
	default:
		setPhase(task, v1alpha1.PhaseFailed, "AgentError", fmt.Sprintf("exit code %d: %s", code, detail))
	}
}

func (r *AgentTaskReconciler) SetupWithManager(mgr ctrl.Manager) error {
	return ctrl.NewControllerManagedBy(mgr).
		For(&v1alpha1.AgentTask{}, builder.WithPredicates(predicate.GenerationChangedPredicate{})).
		Owns(&corev1.Pod{}).
		Named("agenttask").
		Complete(r)
}
