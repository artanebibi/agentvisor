package controller

import (
	"fmt"
	"strconv"
	"strings"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/utils/ptr"

	"github.com/artanebibi/agentvisor/operator/api/v1alpha1"
)

const (
	TaskLabel            = "agents.agentvisor.dev/task"
	EpochLabel           = "agents.agentvisor.dev/epoch"
	ImageAnnotation      = "agents.agentvisor.dev/image"
	AdoptTaskAnnotation  = "agents.agentvisor.dev/adopt-task"
	AdoptEpochAnnotation = "agents.agentvisor.dev/adopt-epoch"
	containerName        = "agent"
	shutdownMarginSecs   = 10
)

func podName(task *v1alpha1.AgentTask, epoch int64) string {
	return fmt.Sprintf("%s-e%d", task.Name, epoch)
}

func taskID(task *v1alpha1.AgentTask) string {
	if task.Status.TaskID != "" {
		return task.Status.TaskID
	}
	if adopted := task.Annotations[AdoptTaskAnnotation]; adopted != "" && task.Spec.Replication != nil {
		return adopted
	}
	return fmt.Sprintf("%s-%s", task.Name, task.UID)
}

func adoptedEpoch(task *v1alpha1.AgentTask) int64 {
	epoch, err := strconv.ParseInt(task.Annotations[AdoptEpochAnnotation], 10, 64)
	if err != nil || task.Spec.Replication == nil || task.Annotations[AdoptTaskAnnotation] != taskID(task) {
		return 0
	}
	return epoch
}

func newPod(task *v1alpha1.AgentTask) *corev1.Pod {
	epoch := strconv.FormatInt(task.Status.Epoch, 10)
	input := "{}"
	if task.Spec.Input != nil && len(task.Spec.Input.Raw) > 0 {
		input = string(task.Spec.Input.Raw)
	}
	pod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name:        podName(task, task.Status.Epoch),
			Namespace:   task.Namespace,
			Labels:      map[string]string{TaskLabel: task.Name, EpochLabel: epoch},
			Annotations: map[string]string{ImageAnnotation: task.Spec.Image},
			OwnerReferences: []metav1.OwnerReference{
				*metav1.NewControllerRef(task, v1alpha1.GroupVersion.WithKind("AgentTask")),
			},
		},
		Spec: corev1.PodSpec{
			RestartPolicy:                 corev1.RestartPolicyNever,
			NodeSelector:                  task.Spec.NodeSelector,
			Affinity:                      avoidNode(task.Status.NodeName),
			AutomountServiceAccountToken:  ptr.To(false),
			EnableServiceLinks:            ptr.To(false),
			TerminationGracePeriodSeconds: ptr.To(int64(task.Spec.PauseDeadlineSeconds) + shutdownMarginSecs),
			Containers: []corev1.Container{{
				Name:                     containerName,
				Image:                    task.Spec.Image,
				Resources:                task.Spec.Resources,
				TerminationMessagePolicy: corev1.TerminationMessageFallbackToLogsOnError,
				Ports:                    []corev1.ContainerPort{{Name: "control", ContainerPort: task.Spec.ControlPort}},
				EnvFrom:                  task.Spec.EnvFrom,
				Env: []corev1.EnvVar{
					{Name: "AGENTVISOR_TASK_ID", Value: taskID(task)},
					{Name: "AGENTVISOR_EPOCH", Value: epoch},
					{Name: "AGENTVISOR_INPUT", Value: escapeEnv(input)},
					{Name: "AGENTVISOR_CONTROL_PORT", Value: strconv.Itoa(int(task.Spec.ControlPort))},
					{Name: "AGENTVISOR_SIGTERM_DEADLINE_SECONDS", Value: strconv.Itoa(int(task.Spec.PauseDeadlineSeconds))},
					{Name: "DATABASE_URL", ValueFrom: &corev1.EnvVarSource{SecretKeyRef: &corev1.SecretKeySelector{
						LocalObjectReference: corev1.LocalObjectReference{Name: task.Spec.DatabaseSecretRef.Name},
						Key:                  task.Spec.DatabaseSecretRef.Key,
					}}},
				},
			}},
		},
	}
	if task.Spec.Replication != nil {
		agent := &pod.Spec.Containers[0]
		agent.Env = append(agent.Env, corev1.EnvVar{Name: "AGENTVISOR_REPLICATED", Value: "true"})
	}
	return pod
}

func avoidNode(node string) *corev1.Affinity {
	if node == "" {
		return nil
	}
	return &corev1.Affinity{NodeAffinity: &corev1.NodeAffinity{
		PreferredDuringSchedulingIgnoredDuringExecution: []corev1.PreferredSchedulingTerm{{
			Weight: 100,
			Preference: corev1.NodeSelectorTerm{MatchFields: []corev1.NodeSelectorRequirement{{
				Key: "metadata.name", Operator: corev1.NodeSelectorOpNotIn, Values: []string{node},
			}}},
		}},
	}}
}

func escapeEnv(value string) string {
	return strings.ReplaceAll(value, "$(", "$$(")
}
