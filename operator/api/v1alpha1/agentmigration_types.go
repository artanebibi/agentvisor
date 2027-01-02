package v1alpha1

import metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

// +kubebuilder:validation:Enum=Pending;Precopy;Pausing;FinalSync;Handover;Done;Failed
type AgentMigrationPhase string

const (
	MigrationPending   AgentMigrationPhase = "Pending"
	MigrationPrecopy   AgentMigrationPhase = "Precopy"
	MigrationPausing   AgentMigrationPhase = "Pausing"
	MigrationFinalSync AgentMigrationPhase = "FinalSync"
	MigrationHandover  AgentMigrationPhase = "Handover"
	MigrationDone      AgentMigrationPhase = "Done"
	MigrationFailed    AgentMigrationPhase = "Failed"
)

// +kubebuilder:validation:XValidation:rule="self == oldSelf",message="a migration cannot be changed, delete it to cancel the move"
type AgentMigrationSpec struct {
	// +kubebuilder:validation:MinLength=1
	TaskRef string `json:"taskRef"`

	// +kubebuilder:validation:MinLength=1
	TargetPeer string `json:"targetPeer"`

	// +optional
	// +kubebuilder:default=300
	// +kubebuilder:validation:Minimum=10
	TimeoutSeconds int32 `json:"timeoutSeconds,omitempty"`
}

type AgentMigrationStatus struct {
	// +optional
	Phase AgentMigrationPhase `json:"phase,omitempty"`

	// +optional
	Message string `json:"message,omitempty"`

	// +optional
	TaskID string `json:"taskId,omitempty"`

	// +optional
	Epoch int64 `json:"epoch,omitempty"`

	// +optional
	StartedAt *metav1.MicroTime `json:"startedAt,omitempty"`

	// +optional
	PauseRequestedAt *metav1.MicroTime `json:"pauseRequestedAt,omitempty"`

	// +optional
	PausedAt *metav1.MicroTime `json:"pausedAt,omitempty"`

	// +optional
	SyncedAt *metav1.MicroTime `json:"syncedAt,omitempty"`

	// +optional
	FinishedAt *metav1.MicroTime `json:"finishedAt,omitempty"`

	// +optional
	FinalSyncRows int64 `json:"finalSyncRows,omitempty"`

	// +optional
	PauseSeconds string `json:"pauseSeconds,omitempty"`

	// +optional
	FinalSyncSeconds string `json:"finalSyncSeconds,omitempty"`

	// +optional
	HandoverSeconds string `json:"handoverSeconds,omitempty"`
}

// +kubebuilder:object:root=true
// +kubebuilder:subresource:status
// +kubebuilder:printcolumn:name="Task",type=string,JSONPath=`.spec.taskRef`
// +kubebuilder:printcolumn:name="To",type=string,JSONPath=`.spec.targetPeer`
// +kubebuilder:printcolumn:name="Phase",type=string,JSONPath=`.status.phase`
// +kubebuilder:printcolumn:name="Handover",type=string,JSONPath=`.status.handoverSeconds`
// +kubebuilder:printcolumn:name="Message",type=string,JSONPath=`.status.message`
type AgentMigration struct {
	metav1.TypeMeta   `json:",inline"`
	metav1.ObjectMeta `json:"metadata,omitzero"`

	Spec AgentMigrationSpec `json:"spec"`

	// +optional
	Status AgentMigrationStatus `json:"status,omitzero"`
}

// +kubebuilder:object:root=true
type AgentMigrationList struct {
	metav1.TypeMeta `json:",inline"`
	metav1.ListMeta `json:"metadata,omitzero"`
	Items           []AgentMigration `json:"items"`
}
