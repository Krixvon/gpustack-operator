package v1alpha1

import meta "k8s.io/apimachinery/pkg/apis/meta/v1"

// NFSTerminalBinding is the immutable identity and fence tuple shared by a
// detach intent and its node-authored unmount receipt.
type NFSTerminalBinding struct {
	// +required
	// +k8s:validation:enum=[1]
	ContractVersion int32 `json:"contractVersion" protobuf:"varint,1,opt,name=contractVersion"`
	// +required
	// +k8s:validation:minimum=1
	PublicationGeneration int64 `json:"publicationGeneration" protobuf:"varint,2,opt,name=publicationGeneration"`
	// +required
	// +k8s:validation:minLength=1
	LeaseUID string `json:"leaseUID" protobuf:"bytes,3,opt,name=leaseUID"`
	// +required
	// +k8s:validation:minLength=1
	LeaseResourceVersion string `json:"leaseResourceVersion" protobuf:"bytes,4,opt,name=leaseResourceVersion"`
	// +required
	// +k8s:validation:minimum=1
	FenceEpoch int64 `json:"fenceEpoch" protobuf:"varint,5,opt,name=fenceEpoch"`
	// +required
	// +k8s:validation:minLength=1
	HolderIdentity string `json:"holderIdentity" protobuf:"bytes,6,opt,name=holderIdentity"`
	// +required
	// +k8s:validation:minLength=1
	InstancePublicID string `json:"instancePublicID" protobuf:"bytes,7,opt,name=instancePublicID"`
	// +required
	// +k8s:validation:minLength=1
	InstanceUID string `json:"instanceUID" protobuf:"bytes,8,opt,name=instanceUID"`
	// +required
	// +k8s:validation:minLength=1
	RelationshipPublicID string `json:"relationshipPublicID" protobuf:"bytes,9,opt,name=relationshipPublicID"`
	// +required
	// +k8s:validation:minLength=1
	PVUID string `json:"pvUID" protobuf:"bytes,10,opt,name=pvUID"`
	// OwnerPodUIDs is sorted, unique and atomically replaced.
	// +required
	// +listType=atomic
	OwnerPodUIDs []string `json:"ownerPodUIDs" protobuf:"bytes,11,rep,name=ownerPodUIDs"`
	// +required
	// +k8s:validation:minLength=1
	NodePublicID string `json:"nodePublicID" protobuf:"bytes,12,opt,name=nodePublicID"`
	// +required
	// +k8s:validation:minLength=1
	NodeUID string `json:"nodeUID" protobuf:"bytes,13,opt,name=nodeUID"`
}

// NFSDetachIntent is a Backend-created, namespaced, immutable request. Only a
// Backend UID/RV-preconditioned cleanup may remove it after terminalization.
//
// +genclient
// +k8s:deepcopy-gen:interfaces=k8s.io/apimachinery/pkg/runtime.Object
// +k8s:crd-gen:resource:scope="Namespaced"
// +k8s:crd-gen:preserveUnknownFields
type NFSDetachIntent struct {
	meta.TypeMeta   `json:",inline"`
	meta.ObjectMeta `json:"metadata,omitempty" protobuf:"bytes,1,opt,name=metadata"`
	// +required
	// +k8s:validation:preserveUnknownFields
	Spec NFSTerminalBinding `json:"spec" protobuf:"bytes,2,opt,name=spec"`
}

// NFSDetachIntentList is the release-namespace detach-intent collection.
//
// +k8s:deepcopy-gen:interfaces=k8s.io/apimachinery/pkg/runtime.Object
type NFSDetachIntentList struct {
	meta.TypeMeta `json:",inline"`
	meta.ListMeta `json:"metadata,omitempty" protobuf:"bytes,1,opt,name=metadata"`
	Items         []NFSDetachIntent `json:"items" protobuf:"bytes,2,rep,name=items"`
}

// NFSUnmountReceiptSpec repeats the exact intent binding and adds the live
// intent UID observed by the node-local or CSI producer.
type NFSUnmountReceiptSpec struct {
	// +required
	// +k8s:validation:inlineRequired=true
	NFSTerminalBinding `json:",inline" protobuf:"bytes,1,opt,name=nFSTerminalBinding"`
	// +required
	// +k8s:validation:minLength=1
	IntentUID string `json:"intentUID" protobuf:"bytes,2,opt,name=intentUID"`
}

// NFSUnmountReceipt is node-authored, namespaced and immutable. Missing
// receipts intentionally have no timeout or forced-success representation;
// only Backend UID/RV-preconditioned cleanup may remove an existing receipt.
//
// +genclient
// +k8s:deepcopy-gen:interfaces=k8s.io/apimachinery/pkg/runtime.Object
// +k8s:crd-gen:resource:scope="Namespaced"
// +k8s:crd-gen:preserveUnknownFields
type NFSUnmountReceipt struct {
	meta.TypeMeta   `json:",inline"`
	meta.ObjectMeta `json:"metadata,omitempty" protobuf:"bytes,1,opt,name=metadata"`
	// +required
	// +k8s:validation:preserveUnknownFields
	Spec NFSUnmountReceiptSpec `json:"spec" protobuf:"bytes,2,opt,name=spec"`
}

// NFSUnmountReceiptList is the release-namespace unmount-receipt collection.
//
// +k8s:deepcopy-gen:interfaces=k8s.io/apimachinery/pkg/runtime.Object
type NFSUnmountReceiptList struct {
	meta.TypeMeta `json:",inline"`
	meta.ListMeta `json:"metadata,omitempty" protobuf:"bytes,1,opt,name=metadata"`
	Items         []NFSUnmountReceipt `json:"items" protobuf:"bytes,2,rep,name=items"`
}
