package controller

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"slices"
	"strconv"

	corev1 "k8s.io/api/core/v1"
	policyv1 "k8s.io/api/policy/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/log"
	"sigs.k8s.io/controller-runtime/pkg/webhook"
	"sigs.k8s.io/controller-runtime/pkg/webhook/admission"

	"github.com/artanebibi/agentvisor/operator/api/v1alpha1"
)

const EvictionPath = "/evict"

type EvictionHandler struct {
	Reader client.Reader
	Writer client.Writer
}

// +kubebuilder:rbac:groups=agents.agentvisor.dev,resources=agenttasks,verbs=patch

func (h *EvictionHandler) Register(server webhook.Server) {
	server.Register(EvictionPath, &webhook.Admission{Handler: h})
}

func (h *EvictionHandler) Handle(ctx context.Context, req admission.Request) admission.Response {
	pod := &corev1.Pod{}
	if err := h.Reader.Get(ctx, client.ObjectKey{Namespace: req.Namespace, Name: req.Name}, pod); err != nil {
		return allowIfGone(err)
	}
	owner := metav1.GetControllerOf(pod)
	epoch, err := strconv.ParseInt(pod.Labels[EpochLabel], 10, 64)
	if owner == nil || owner.Kind != "AgentTask" || pod.Labels[TaskLabel] != owner.Name || err != nil {
		return admission.Allowed("not an agent pod")
	}
	if pod.Status.Phase == corev1.PodSucceeded || pod.Status.Phase == corev1.PodFailed {
		return admission.Allowed("the agent has stopped")
	}

	task := &v1alpha1.AgentTask{}
	if err := h.Reader.Get(ctx, client.ObjectKey{Namespace: req.Namespace, Name: owner.Name}, task); err != nil {
		return allowIfGone(err)
	}
	switch {
	case task.UID != owner.UID || !task.DeletionTimestamp.IsZero():
		return admission.Allowed("the task was deleted")
	case epoch < task.Status.Epoch:
		return admission.Allowed("the task has moved to another pod")
	case task.Status.Phase == v1alpha1.PhasePaused || task.Status.Phase == v1alpha1.PhaseLost:
		return admission.Allowed("the agent is being replaced")
	case task.Status.Phase != "" && !inProgress(task.Status.Phase):
		return admission.Allowed("the task has ended")
	}

	wanted := strconv.FormatInt(epoch, 10)
	if task.Annotations[MoveAnnotation] != wanted && !isDryRun(req) {
		before := task.DeepCopy()
		if task.Annotations == nil {
			task.Annotations = map[string]string{}
		}
		task.Annotations[MoveAnnotation] = wanted
		if err := h.Writer.Patch(ctx, task, client.MergeFrom(before)); err != nil {
			return allowIfGone(err)
		}
		log.FromContext(ctx).Info("eviction requested a move", "pod", pod.Name)
	}
	return tryAgain(fmt.Sprintf("agentvisor is moving task %s to another pod", task.Name))
}

func allowIfGone(err error) admission.Response {
	if apierrors.IsNotFound(err) {
		return admission.Allowed("already gone")
	}
	return tryAgain("agentvisor cannot check the task: " + err.Error())
}

func tryAgain(message string) admission.Response {
	response := admission.Denied(message)
	response.Result.Code = http.StatusTooManyRequests
	response.Result.Reason = metav1.StatusReasonTooManyRequests
	response.Result.Message = message
	return response
}

func isDryRun(req admission.Request) bool {
	if req.DryRun != nil && *req.DryRun {
		return true
	}
	eviction := &policyv1.Eviction{}
	if json.Unmarshal(req.Object.Raw, eviction) != nil || eviction.DeleteOptions == nil {
		return false
	}
	return slices.Contains(eviction.DeleteOptions.DryRun, metav1.DryRunAll)
}
