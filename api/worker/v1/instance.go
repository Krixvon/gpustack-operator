package v1

import (
	core "k8s.io/api/core/v1"
	meta "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"

	storage "gpustack.ai/gpustack/api/storageintent/v1alpha1"
	workercore "gpustack.ai/gpustack/api/worker/v1alpha1"
)

// Instance is the schema for worker.gpustack.ai.
//
// +genclient
// +k8s:deepcopy-gen:interfaces=k8s.io/apimachinery/pkg/runtime.Object
// +k8s:apireg-gen:resource:scope="Namespaced",categories=["gpustack"],shortName=["inst"],subResources=["status"]
type Instance struct {
	meta.TypeMeta   `json:",inline"`
	meta.ObjectMeta `json:"metadata,omitempty" protobuf:"bytes,1,opt,name=metadata"`
	Spec            InstanceSpec              `json:"spec" protobuf:"bytes,2,opt,name=spec"`
	Status          workercore.InstanceStatus `json:"status,omitempty" protobuf:"bytes,3,opt,name=status"`
}

// InstanceSpec preserves the existing eight wire fields. StoragePlacement is
// an APIService-only read projection: it must never be persisted in v1alpha1.
type InstanceSpec struct {
	// +k8s:validation:maxLength=64
	DisplayName string `json:"displayName,omitempty" protobuf:"bytes,1,opt,name=displayName"`
	// +k8s:validation:maxLength=1024
	Description string `json:"description,omitempty" protobuf:"bytes,2,opt,name=description"`
	// +required
	Type                        string `json:"type" protobuf:"bytes,3,name=type"`
	workercore.InstanceTemplate `json:",inline" protobuf:"bytes,4,name=instanceTemplate"`
	// +required
	Volume       workercore.InstanceVolume  `json:"volume,omitempty" protobuf:"bytes,5,opt,name=volume"`
	SSHPublicKey *core.LocalObjectReference `json:"sshPublicKey,omitempty" protobuf:"bytes,6,opt,name=sshPublicKey"`
	Stop         bool                       `json:"stop,omitempty" protobuf:"varint,7,opt,name=stop"`
	// NodeName keeps the existing scheduler-mediated node pin.
	// +k8s:validation:maxLength=253
	NodeName string `json:"nodeName,omitempty" protobuf:"bytes,8,opt,name=nodeName"`
	// StoragePlacement is joined from current Backend authority and its Active
	// snapshot. All client writes supplying this field are rejected.
	// +optional
	StoragePlacement *InstanceStoragePlacement `json:"storagePlacement,omitempty" protobuf:"bytes,9,opt,name=storagePlacement"`
}

// InstanceStoragePlacement contains exactly the v1 read-only NFS contract.
type InstanceStoragePlacement struct {
	ContractVersion      int32                      `json:"contractVersion" protobuf:"varint,1,name=contractVersion"`
	BackendKind          string                     `json:"backendKind" protobuf:"bytes,2,name=backendKind"`
	PlacementRevision    int64                      `json:"placementRevision" protobuf:"varint,3,name=placementRevision"`
	RelationshipPublicID string                     `json:"relationshipPublicID" protobuf:"bytes,4,name=relationshipPublicID"`
	PodBinding           storage.NFSPodBinding      `json:"podBinding" protobuf:"bytes,5,name=podBinding"`
	PolicyRef            storage.NFSPolicyReference `json:"policyRef" protobuf:"bytes,6,name=policyRef"`
	ProbeRef             storage.NFSProbeReference  `json:"probeRef" protobuf:"bytes,7,name=probeRef"`
	EndpointFingerprint  string                     `json:"endpointFingerprint" protobuf:"bytes,8,name=endpointFingerprint"`
	// +listType=atomic
	EligibleNodes []storage.NFSEligibleNode `json:"eligibleNodes" protobuf:"bytes,9,rep,name=eligibleNodes"`
}

var _ runtime.Object = (*Instance)(nil)

// InstanceList holds the list of Instance.
//
// +k8s:deepcopy-gen:interfaces=k8s.io/apimachinery/pkg/runtime.Object
type InstanceList struct {
	meta.TypeMeta `json:",inline"`
	meta.ListMeta `json:"metadata,omitempty" protobuf:"bytes,1,opt,name=metadata"`

	Items []Instance `json:"items" protobuf:"bytes,2,rep,name=items"`
}

var _ runtime.Object = (*InstanceList)(nil)
