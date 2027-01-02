package v1alpha1

import metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

type ClusterPeerSpec struct {
	// +kubebuilder:validation:Pattern=`^https://`
	SyncEndpoint string `json:"syncEndpoint"`
}

type ClusterPeerStatus struct {
	// +optional
	Reachable bool `json:"reachable"`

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
