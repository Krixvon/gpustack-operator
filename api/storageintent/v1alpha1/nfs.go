package v1alpha1

import meta "k8s.io/apimachinery/pkg/apis/meta/v1"

// NFSReachabilityProbe carries only Backend-authorized targets, not an endpoint.
// An empty target list authorizes no node. Admission and the controller must
// validate active identity bindings and exact sorted target membership.
//
// +genclient
// +genclient:nonNamespaced
// +k8s:deepcopy-gen:interfaces=k8s.io/apimachinery/pkg/runtime.Object
// +k8s:crd-gen:resource:scope="Cluster"
type NFSReachabilityProbe struct {
	meta.TypeMeta   `json:",inline"`
	meta.ObjectMeta `json:"metadata,omitempty" protobuf:"bytes,1,opt,name=metadata"`
	// +required
	Spec NFSReachabilityProbeSpec `json:"spec" protobuf:"bytes,2,opt,name=spec"`
}

// NFSReachabilityProbeList is the cluster-scoped probe collection.
//
// +k8s:deepcopy-gen:interfaces=k8s.io/apimachinery/pkg/runtime.Object
type NFSReachabilityProbeList struct {
	meta.TypeMeta `json:",inline"`
	meta.ListMeta `json:"metadata,omitempty" protobuf:"bytes,1,opt,name=metadata"`
	Items         []NFSReachabilityProbe `json:"items" protobuf:"bytes,2,rep,name=items"`
}

// NFSReachabilityProbeSpec binds a policy revision to current topology.
type NFSReachabilityProbeSpec struct {
	// +required
	// +k8s:validation:enum=[1]
	ContractVersion int32 `json:"contractVersion" protobuf:"varint,1,opt,name=contractVersion"`
	// +required
	PolicyRef NFSPolicyReference `json:"policyRef" protobuf:"bytes,2,opt,name=policyRef"`
	// +required
	// +k8s:validation:minLength=1
	ClusterPublicID string `json:"clusterPublicID" protobuf:"bytes,3,opt,name=clusterPublicID"`
	// +required
	PersistentVolumeTypeRef NFSVolumeTypeReference `json:"persistentVolumeTypeRef" protobuf:"bytes,4,opt,name=persistentVolumeTypeRef"`
	// +required
	// +k8s:validation:minLength=1
	EndpointFingerprint string `json:"endpointFingerprint" protobuf:"bytes,5,opt,name=endpointFingerprint"`
	// Targets is sorted and unique by nodePublicID. Atomic replacement prevents
	// partial apply from merging authority from two Backend generations.
	// +required
	// +listType=atomic
	Targets []NFSProbeTarget `json:"targets" protobuf:"bytes,6,rep,name=targets"`
	// +required
	// +k8s:validation:enum=[60]
	IntervalSeconds int32 `json:"intervalSeconds" protobuf:"varint,7,opt,name=intervalSeconds"`
	// +required
	// +k8s:validation:enum=[10]
	TimeoutSeconds int32 `json:"timeoutSeconds" protobuf:"varint,8,opt,name=timeoutSeconds"`
	// +required
	// +k8s:validation:enum=[10]
	MaxOutstandingIntervals int32 `json:"maxOutstandingIntervals" protobuf:"varint,9,opt,name=maxOutstandingIntervals"`
}

// NFSPolicyReference identifies one immutable policy revision.
type NFSPolicyReference struct {
	// +required
	// +k8s:validation:minLength=1
	PublicID string `json:"publicID" protobuf:"bytes,1,opt,name=publicID"`
	// +required
	// +k8s:validation:minimum=1
	Revision int64 `json:"revision" protobuf:"varint,2,opt,name=revision"`
}

// NFSVolumeTypeReference points to a cluster-local PVT without copying its secrets.
type NFSVolumeTypeReference struct {
	// +required
	// +k8s:validation:minLength=1
	Name string `json:"name" protobuf:"bytes,1,opt,name=name"`
}

// NFSProbeTarget binds a public identity to the live Node UID and protected label.
type NFSProbeTarget struct {
	// +required
	// +k8s:validation:minLength=1
	NodePublicID string `json:"nodePublicID" protobuf:"bytes,1,opt,name=nodePublicID"`
	// +required
	// +k8s:validation:minLength=1
	NodeName string `json:"nodeName" protobuf:"bytes,2,opt,name=nodeName"`
	// +required
	// +k8s:validation:minLength=1
	NodeUID string `json:"nodeUID" protobuf:"bytes,3,opt,name=nodeUID"`
	// IdentityLabelValue must equal NodePublicID; the label grants no authority.
	// +required
	// +k8s:validation:minLength=1
	IdentityLabelValue string `json:"identityLabelValue" protobuf:"bytes,4,opt,name=identityLabelValue"`
}

// NFSReachabilityObservation is create-only evidence in the release namespace.
// No status subresource exists. Admission must reject updates and authenticate
// the dedicated probe identity; a schema alone does neither.
//
// +genclient
// +k8s:deepcopy-gen:interfaces=k8s.io/apimachinery/pkg/runtime.Object
// +k8s:crd-gen:resource:scope="Namespaced"
// +k8s:crd-gen:preserveUnknownFields
type NFSReachabilityObservation struct {
	meta.TypeMeta   `json:",inline"`
	meta.ObjectMeta `json:"metadata,omitempty" protobuf:"bytes,1,opt,name=metadata"`
	// +required
	// Unknown fields must survive pruning for strict admission rejection.
	// +k8s:validation:preserveUnknownFields
	Spec NFSReachabilityObservationSpec `json:"spec" protobuf:"bytes,2,opt,name=spec"`
}

// NFSReachabilityObservationList is the release-namespace evidence collection.
//
// +k8s:deepcopy-gen:interfaces=k8s.io/apimachinery/pkg/runtime.Object
type NFSReachabilityObservationList struct {
	meta.TypeMeta `json:",inline"`
	meta.ListMeta `json:"metadata,omitempty" protobuf:"bytes,1,opt,name=metadata"`
	Items         []NFSReachabilityObservation `json:"items" protobuf:"bytes,2,rep,name=items"`
}

// NFSReachabilityObservationSpec is one node's outcome for one canonical interval.
type NFSReachabilityObservationSpec struct {
	// +required
	// +k8s:validation:enum=[1]
	ContractVersion int32 `json:"contractVersion" protobuf:"varint,1,opt,name=contractVersion"`
	// +required
	// +k8s:validation:preserveUnknownFields
	ProbeRef NFSProbeReference `json:"probeRef" protobuf:"bytes,2,opt,name=probeRef"`
	// +required
	// +k8s:validation:preserveUnknownFields
	PolicyRef NFSPolicyReference `json:"policyRef" protobuf:"bytes,3,opt,name=policyRef"`
	// +required
	// +k8s:validation:minLength=1
	ClusterPublicID string `json:"clusterPublicID" protobuf:"bytes,4,opt,name=clusterPublicID"`
	// +required
	// +k8s:validation:minLength=1
	EndpointFingerprint string `json:"endpointFingerprint" protobuf:"bytes,5,opt,name=endpointFingerprint"`
	// +required
	// +k8s:validation:preserveUnknownFields
	Node NFSObservedNode `json:"node" protobuf:"bytes,6,opt,name=node"`
	// IntervalStartedAt retains its original wire spelling for deterministic naming.
	// Admission also checks the current/prior-nine creation window.
	// +required
	// +k8s:validation:pattern="^[0-9]{4}-[0-9]{2}-[0-9]{2}T[0-9]{2}:[0-9]{2}:00Z$"
	IntervalStartedAt string `json:"intervalStartedAt" protobuf:"bytes,7,opt,name=intervalStartedAt"`
	// ObservedAt must fall in the same bucket, within the 30-second future skew.
	// +required
	// +k8s:validation:format="date-time"
	ObservedAt string `json:"observedAt" protobuf:"bytes,8,opt,name=observedAt"`
	// +required
	// +k8s:validation:enum=["success","failure","timeout"]
	Outcome string `json:"outcome" protobuf:"bytes,9,opt,name=outcome"`
}

// NFSProbeReference selects an exact Kubernetes probe generation.
type NFSProbeReference struct {
	// +required
	// +k8s:validation:minLength=1
	Name string `json:"name" protobuf:"bytes,1,opt,name=name"`
	// +required
	// +k8s:validation:minLength=1
	UID string `json:"uid" protobuf:"bytes,2,opt,name=uid"`
	// +required
	// +k8s:validation:minimum=1
	Generation int64 `json:"generation" protobuf:"varint,3,opt,name=generation"`
}

// NFSObservedNode is the exact public/name/UID triple observed by the probe.
type NFSObservedNode struct {
	// +required
	// +k8s:validation:minLength=1
	PublicID string `json:"publicID" protobuf:"bytes,1,opt,name=publicID"`
	// +required
	// +k8s:validation:minLength=1
	Name string `json:"name" protobuf:"bytes,2,opt,name=name"`
	// +required
	// +k8s:validation:minLength=1
	UID string `json:"uid" protobuf:"bytes,3,opt,name=uid"`
}

// NFSPlacementSnapshot is the Backend-owned carrier, not the Instance API.
//
// +genclient
// +k8s:deepcopy-gen:interfaces=k8s.io/apimachinery/pkg/runtime.Object
// +k8s:crd-gen:resource:scope="Namespaced"
// +k8s:crd-gen:preserveUnknownFields
type NFSPlacementSnapshot struct {
	meta.TypeMeta   `json:",inline"`
	meta.ObjectMeta `json:"metadata,omitempty" protobuf:"bytes,1,opt,name=metadata"`
	// +required
	// +k8s:validation:preserveUnknownFields
	// +k8s:validation:cel[0]:rule> self.phase == 'Pending' ? (has(self.candidatePlacementRevision) && has(self.candidateDigest) && !has(self.podBinding) && !has(self.policyRef) && !has(self.probeRef) && !has(self.endpointFingerprint) && !has(self.eligibleNodes)) : (self.phase == 'Active' ? (!has(self.candidatePlacementRevision) && !has(self.candidateDigest) && has(self.podBinding) && has(self.policyRef) && has(self.probeRef) && has(self.endpointFingerprint) && has(self.eligibleNodes)) : (!has(self.candidatePlacementRevision) && !has(self.candidateDigest) && !has(self.podBinding) && !has(self.policyRef) && !has(self.probeRef) && !has(self.endpointFingerprint) && !has(self.eligibleNodes)))
	// +k8s:validation:cel[0]:message="fields must match the Pending, Active, or Terminal envelope"
	// +k8s:validation:cel[1]:rule> self.phase != 'Pending' || self.candidatePlacementRevision == self.placementRevision + 1
	// +k8s:validation:cel[1]:message="Pending candidate revision must be the next revision"
	// +k8s:validation:cel[2]:rule> self.phase != 'Active' || self.placementRevision > 0
	// +k8s:validation:cel[2]:message="Active requires a positive committed revision"
	Spec NFSPlacementSnapshotSpec `json:"spec" protobuf:"bytes,2,opt,name=spec"`
}

// NFSPlacementSnapshotList is the release-namespace placement collection.
//
// +k8s:deepcopy-gen:interfaces=k8s.io/apimachinery/pkg/runtime.Object
type NFSPlacementSnapshotList struct {
	meta.TypeMeta `json:",inline"`
	meta.ListMeta `json:"metadata,omitempty" protobuf:"bytes,1,opt,name=metadata"`
	Items         []NFSPlacementSnapshot `json:"items" protobuf:"bytes,2,rep,name=items"`
}

// NFSPlacementSnapshotSpec is a phase-discriminated complete replacement.
// Optional pointers retain absent versus zero/empty distinctions on the wire.
type NFSPlacementSnapshotSpec struct {
	// +required
	// +k8s:validation:enum=[1]
	ContractVersion int32 `json:"contractVersion" protobuf:"varint,1,opt,name=contractVersion"`
	// +required
	// +k8s:validation:minLength=1
	InstancePublicID string `json:"instancePublicID" protobuf:"bytes,2,opt,name=instancePublicID"`
	// +required
	// +k8s:validation:minimum=1
	PublicationGeneration int64 `json:"publicationGeneration" protobuf:"varint,3,opt,name=publicationGeneration"`
	// +required
	// +k8s:validation:enum=["Pending","Active","Terminal"]
	Phase string `json:"phase" protobuf:"bytes,4,opt,name=phase"`
	// +required
	// +k8s:validation:minimum=0
	PlacementRevision int64 `json:"placementRevision" protobuf:"varint,5,opt,name=placementRevision"`
	// +required
	// +k8s:validation:minLength=1
	RelationshipPublicID string `json:"relationshipPublicID" protobuf:"bytes,6,opt,name=relationshipPublicID"`
	// +optional
	// +nullable=false
	// +k8s:validation:minimum=1
	CandidatePlacementRevision *int64 `json:"candidatePlacementRevision,omitempty" protobuf:"varint,7,opt,name=candidatePlacementRevision"`
	// +optional
	// +nullable=false
	// +k8s:validation:minLength=1
	CandidateDigest *string `json:"candidateDigest,omitempty" protobuf:"bytes,8,opt,name=candidateDigest"`
	// +optional
	// +nullable=false
	// +k8s:validation:preserveUnknownFields
	PodBinding *NFSPodBinding `json:"podBinding,omitempty" protobuf:"bytes,9,opt,name=podBinding"`
	// +optional
	// +nullable=false
	// +k8s:validation:preserveUnknownFields
	PolicyRef *NFSPolicyReference `json:"policyRef,omitempty" protobuf:"bytes,10,opt,name=policyRef"`
	// +optional
	// +nullable=false
	// +k8s:validation:preserveUnknownFields
	ProbeRef *NFSProbeReference `json:"probeRef,omitempty" protobuf:"bytes,11,opt,name=probeRef"`
	// +optional
	// +nullable=false
	// +k8s:validation:minLength=1
	EndpointFingerprint *string `json:"endpointFingerprint,omitempty" protobuf:"bytes,12,opt,name=endpointFingerprint"`
	// EligibleNodes is nonempty, sorted, unique, and atomically replaced for Active.
	// +optional
	// +listType=atomic
	// +k8s:validation:minItems=1
	// +k8s:validation:preserveUnknownItemFields
	EligibleNodes []NFSEligibleNode `json:"eligibleNodes,omitempty" protobuf:"bytes,13,rep,name=eligibleNodes"`
}

// NFSPodBinding binds the intended Pod body without requiring a pre-current UID.
type NFSPodBinding struct {
	// +required
	// +k8s:validation:minLength=1
	Namespace string `json:"namespace" protobuf:"bytes,1,opt,name=namespace"`
	// +required
	// +k8s:validation:minLength=1
	ServiceAccountName string `json:"serviceAccountName" protobuf:"bytes,2,opt,name=serviceAccountName"`
	// +required
	// +k8s:validation:minLength=1
	SchedulerName string `json:"schedulerName" protobuf:"bytes,3,opt,name=schedulerName"`
	// +required
	// +k8s:validation:minLength=1
	StorageBindingDigest string `json:"storageBindingDigest" protobuf:"bytes,4,opt,name=storageBindingDigest"`
}

// NFSEligibleNode is current, expiring per-node proof, never a policy mutation.
type NFSEligibleNode struct {
	// +required
	// +k8s:validation:minLength=1
	PublicID string `json:"publicID" protobuf:"bytes,1,opt,name=publicID"`
	// +required
	// +k8s:validation:minLength=1
	Name string `json:"name" protobuf:"bytes,2,opt,name=name"`
	// +required
	// +k8s:validation:minLength=1
	UID string `json:"uid" protobuf:"bytes,3,opt,name=uid"`
	// +required
	// +k8s:validation:minLength=1
	IdentityLabelValue string `json:"identityLabelValue" protobuf:"bytes,4,opt,name=identityLabelValue"`
	// +required
	// +k8s:validation:format="date-time"
	ProofObservedAt string `json:"proofObservedAt" protobuf:"bytes,5,opt,name=proofObservedAt"`
	// +required
	// +k8s:validation:format="date-time"
	ProofExpiresAt string `json:"proofExpiresAt" protobuf:"bytes,6,opt,name=proofExpiresAt"`
}
