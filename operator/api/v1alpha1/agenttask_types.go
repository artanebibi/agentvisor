package v1alpha1

import (
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
)

// +kubebuilder:validation:Enum=Pending;Running;Pausing;Paused;Lost;Resuming;Succeeded;Failed;NeedsAttention;MovedAway
type AgentTaskPhase string

const (
	PhasePending        AgentTaskPhase = "Pending"
	PhaseRunning        AgentTaskPhase = "Running"
	PhasePausing        AgentTaskPhase = "Pausing"
	PhasePaused         AgentTaskPhase = "Paused"
	PhaseLost           AgentTaskPhase = "Lost"
	PhaseResuming       AgentTaskPhase = "Resuming"
	PhaseSucceeded      AgentTaskPhase = "Succeeded"
	PhaseFailed         AgentTaskPhase = "Failed"
	PhaseNeedsAttention AgentTaskPhase = "NeedsAttention"
	PhaseMovedAway      AgentTaskPhase = "MovedAway"
)

type SecretKeyRef struct {
	// +kubebuilder:validation:MinLength=1
	Name string `json:"name"`

	// +optional
	// +kubebuilder:default=uri
	// +kubebuilder:validation:MinLength=1
	Key string `json:"key,omitempty"`
}

type Replication struct {
	// +kubebuilder:validation:MinLength=1
	Peer string `json:"peer"`
}

type AgentTaskSpec struct {
	// +kubebuilder:validation:MinLength=1
	Image string `json:"image"`

	// +optional
	// +kubebuilder:validation:Type=object
	// +kubebuilder:pruning:PreserveUnknownFields
	Input *runtime.RawExtension `json:"input,omitempty"`

	// +kubebuilder:validation:XValidation:rule="self == oldSelf",message="databaseSecretRef cannot be changed: the task's progress is stored there"
	DatabaseSecretRef SecretKeyRef `json:"databaseSecretRef"`

	// +optional
	// +kubebuilder:default=8090
	// +kubebuilder:validation:Minimum=1024
	// +kubebuilder:validation:Maximum=65535
	ControlPort int32 `json:"controlPort,omitempty"`

	// +optional
	// +kubebuilder:default=60
	// +kubebuilder:validation:Minimum=1
	// +kubebuilder:validation:Maximum=86400
	PauseDeadlineSeconds int32 `json:"pauseDeadlineSeconds,omitempty"`

	// +optional
	EnvFrom []corev1.EnvFromSource `json:"envFrom,omitempty"`

	// +optional
	Replication *Replication `json:"replication,omitempty"`

	// +optional
	NodeSelector map[string]string `json:"nodeSelector,omitempty"`

	// +optional
	Resources corev1.ResourceRequirements `json:"resources,omitzero"`
}

type AgentCounts struct {
	// +optional
	Steps int64 `json:"steps,omitempty"`

	// +optional
	ToolsReplayed int64 `json:"toolsReplayed,omitempty"`
}

type AgentTaskStatus struct {
	// +optional
	TaskID string `json:"taskId,omitempty"`

	// +optional
	Phase AgentTaskPhase `json:"phase,omitempty"`

	// +optional
	Epoch int64 `json:"epoch,omitempty"`

	// +optional
	PodName string `json:"podName,omitempty"`

	// +optional
	NodeName string `json:"nodeName,omitempty"`

	// +optional
	LastCheckpointStep *int64 `json:"lastCheckpointStep,omitempty"`

	// +optional
	Moves int32 `json:"moves,omitempty"`

	// +optional
	OwnerCluster string `json:"ownerCluster,omitempty"`

	// +optional
	GrantedEpoch int64 `json:"grantedEpoch,omitempty"`

	// +optional
	Migration string `json:"migration,omitempty"`

	// +optional
	ReplicatedSeq int64 `json:"replicatedSeq,omitempty"`

	// +optional
	MoveStartedAt *metav1.MicroTime `json:"moveStartedAt,omitempty"`

	// +optional
	MoveReason string `json:"moveReason,omitempty"`

	// +optional
	StepInterrupted bool `json:"stepInterrupted,omitempty"`

	// +optional
	Counts AgentCounts `json:"counts,omitzero"`

	// +optional
	RestartsWithoutProgress int32 `json:"restartsWithoutProgress,omitempty"`

	// +optional
	StepAtRestart *int64 `json:"stepAtRestart,omitempty"`

	// +optional
	RestartAt *metav1.Time `json:"restartAt,omitempty"`

	// +optional
	// +listType=map
	// +listMapKey=type
	Conditions []metav1.Condition `json:"conditions,omitempty"`
}

// +kubebuilder:object:root=true
// +kubebuilder:subresource:status
// +kubebuilder:printcolumn:name="Phase",type=string,JSONPath=`.status.phase`
// +kubebuilder:printcolumn:name="Epoch",type=integer,JSONPath=`.status.epoch`
// +kubebuilder:printcolumn:name="Node",type=string,JSONPath=`.status.nodeName`
// +kubebuilder:printcolumn:name="Step",type=integer,JSONPath=`.status.lastCheckpointStep`
// +kubebuilder:printcolumn:name="Age",type=date,JSONPath=`.metadata.creationTimestamp`
// +kubebuilder:validation:XValidation:rule="size(self.metadata.name) <= 50",message="name can have at most 50 characters"
type AgentTask struct {
	metav1.TypeMeta   `json:",inline"`
	metav1.ObjectMeta `json:"metadata,omitzero"`

	Spec AgentTaskSpec `json:"spec"`

	// +optional
	Status AgentTaskStatus `json:"status,omitzero"`
}

// +kubebuilder:object:root=true
type AgentTaskList struct {
	metav1.TypeMeta `json:",inline"`
	metav1.ListMeta `json:"metadata,omitzero"`
	Items           []AgentTask `json:"items"`
}
