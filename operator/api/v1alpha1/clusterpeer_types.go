package v1alpha1

import metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

// +kubebuilder:validation:XValidation:rule="self.leaseMarginSeconds * 2 <= self.leaseTTLSeconds",message="leaseMarginSeconds can be at most half of leaseTTLSeconds"
type Witness struct {
	// +kubebuilder:validation:Pattern=`^https://`
	Endpoint string `json:"endpoint"`

	// +optional
	// +kubebuilder:default=15
	// +kubebuilder:validation:Minimum=5
	// +kubebuilder:validation:Maximum=600
	LeaseTTLSeconds int32 `json:"leaseTTLSeconds,omitempty"`

	// +optional
	// +kubebuilder:default=3
	// +kubebuilder:validation:Minimum=1
	LeaseMarginSeconds int32 `json:"leaseMarginSeconds,omitempty"`
}

type ClusterPeerSpec struct {
	// +kubebuilder:validation:Pattern=`^https://`
	SyncEndpoint string `json:"syncEndpoint"`

	Witness Witness `json:"witness"`
}

type ClusterPeerStatus struct {
	// +optional
	Reachable bool `json:"reachable"`

	// +optional
	LeaseHeld bool `json:"leaseHeld"`

	// +optional
	Message string `json:"message,omitempty"`

	// +optional
	LastAck *metav1.Time `json:"lastAck,omitempty"`

	// +optional
	ReplicationLagRows int64 `json:"replicationLagRows"`
}

// +kubebuilder:object:root=true
// +kubebuilder:subresource:status
// +kubebuilder:printcolumn:name="Reachable",type=boolean,JSONPath=`.status.reachable`
// +kubebuilder:printcolumn:name="Lease",type=boolean,JSONPath=`.status.leaseHeld`
// +kubebuilder:printcolumn:name="Lag",type=integer,JSONPath=`.status.replicationLagRows`
// +kubebuilder:printcolumn:name="Last ack",type=date,JSONPath=`.status.lastAck`
type ClusterPeer struct {
	metav1.TypeMeta   `json:",inline"`
	metav1.ObjectMeta `json:"metadata,omitzero"`

	Spec ClusterPeerSpec `json:"spec"`

	// +optional
	Status ClusterPeerStatus `json:"status,omitzero"`
}

// +kubebuilder:object:root=true
type ClusterPeerList struct {
	metav1.TypeMeta `json:",inline"`
	metav1.ListMeta `json:"metadata,omitzero"`
	Items           []ClusterPeer `json:"items"`
}
