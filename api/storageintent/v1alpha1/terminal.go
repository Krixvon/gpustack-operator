package v1alpha1

import meta "k8s.io/apimachinery/pkg/apis/meta/v1"

// NFSTerminalBinding is the immutable identity and fence tuple shared by a
// detach intent and its node-authored unmount receipt.
type NFSTerminalBinding struct {
	// +required
	// +k8s:validation:enum=[1]
	ContractVersion int32 `json:"contractVersion"`
	// +required
	// +k8s:validation:minimum=1
	PublicationGeneration int64 `json:"publicationGeneration"`
	// +required
	// +k8s:validation:minLength=1
	LeaseUID string `json:"leaseUID"`
	// +required
	// +k8s:validation:minLength=1
	LeaseResourceVersion string `json:"leaseResourceVersion"`
	// +required
	// +k8s:validation:minimum=1
	FenceEpoch int64 `json:"fenceEpoch"`
	// +required
	// +k8s:validation:minLength=1
	HolderIdentity string `json:"holderIdentity"`
	// +required
	// +k8s:validation:minLength=1
	InstancePublicID string `json:"instancePublicID"`
	// +required
	// +k8s:validation:minLength=1
	InstanceUID string `json:"instanceUID"`
	// +required
	// +k8s:validation:minLength=1
	RelationshipPublicID string `json:"relationshipPublicID"`
	// +required
	// +k8s:validation:minLength=1
	PVUID string `json:"pvUID"`
	// OwnerPodUIDs is sorted, unique and atomically replaced.
	// +required
	// +listType=atomic
	OwnerPodUIDs []string `json:"ownerPodUIDs"`
	// +required
	// +k8s:validation:minLength=1
	NodePublicID string `json:"nodePublicID"`
	// +required
	// +k8s:validation:minLength=1
	NodeUID string `json:"nodeUID"`
}

// NFSDetachIntent is a Backend-created, namespaced, immutable request. Only a
// Backend UID/RV-preconditioned cleanup may remove it after terminalization.
//
// +k8s:crd-gen:resource:scope="Namespaced"
// +k8s:crd-gen:preserveUnknownFields
type NFSDetachIntent struct {
	meta.TypeMeta   `json:",inline"`
	meta.ObjectMeta `json:"metadata,omitempty"`
	// +required
	// +k8s:validation:preserveUnknownFields
	Spec NFSTerminalBinding `json:"spec"`
}

// NFSUnmountReceiptSpec repeats the exact intent binding and adds the live
// intent UID observed by the node-local or CSI producer.
type NFSUnmountReceiptSpec struct {
	NFSTerminalBinding `json:",inline"`
	// +required
	// +k8s:validation:minLength=1
	IntentUID string `json:"intentUID"`
}

// NFSUnmountReceipt is node-authored, namespaced and immutable. Missing
// receipts intentionally have no timeout or forced-success representation;
// only Backend UID/RV-preconditioned cleanup may remove an existing receipt.
//
// +k8s:crd-gen:resource:scope="Namespaced"
// +k8s:crd-gen:preserveUnknownFields
type NFSUnmountReceipt struct {
	meta.TypeMeta   `json:",inline"`
	meta.ObjectMeta `json:"metadata,omitempty"`
	// +required
	// +k8s:validation:preserveUnknownFields
	Spec NFSUnmountReceiptSpec `json:"spec"`
}
