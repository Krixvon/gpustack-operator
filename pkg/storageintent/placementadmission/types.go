// Package placementadmission validates the Backend-owned snapshot carrier.
// It installs nothing and has no production Backend/Lease authority adapter.
package placementadmission

import (
	"context"
	"errors"

	coordination "k8s.io/api/coordination/v1"
	core "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/util/validation"

	storage "gpustack.ai/gpustack/api/storageintent/v1alpha1"
	"gpustack.ai/gpustack/pkg/kubeclients/kubernetes"
)

var errWire = errors.New("invalid placement carrier")

type ServiceAccount struct{ Namespace, Name string }

func (s ServiceAccount) username() string {
	return "system:serviceaccount:" + s.Namespace + ":" + s.Name
}

func (s ServiceAccount) valid() bool {
	return len(validation.IsDNS1123Label(s.Namespace)) == 0 && len(validation.IsDNS1123Subdomain(s.Name)) == 0
}

// Config is trusted runtime configuration, not a request-body capability.
// Enabled is default false and does not install or register anything.
type Config struct {
	Enabled                bool
	ReleaseNamespace       string
	BackendServiceAccount  ServiceAccount
	OperatorServiceAccount ServiceAccount
}

func (c Config) validate() error {
	if len(validation.IsDNS1123Label(c.ReleaseNamespace)) != 0 || !c.BackendServiceAccount.valid() ||
		!c.OperatorServiceAccount.valid() || c.OperatorServiceAccount.Namespace != c.ReleaseNamespace ||
		c.OperatorServiceAccount == c.BackendServiceAccount {
		return errWire
	}
	return nil
}

// PublicationReader must obtain a consistency-preserving committed Backend
// read, not flush-only session state, candidate shape, a caller assertion,
// informer or tenant endpoint. The lookup contains only the immutable identity;
// it cannot ask the reader to approve a submitted spec. No production adapter
// or public HTTP route exists here. Fake implementations are test-only.
type PublicationReader interface {
	ReadPublication(context.Context, string) (PublicationReadback, error)
}

type PendingRecord struct {
	PriorRevision     int64
	PriorDigest       string
	CandidateRevision int64
	CandidateDigest   string
}

// CommittedRecord is reconstructed from the durable side-mounted row and
// reserved immutable identities. Spec must not be copied from the request.
type CommittedRecord struct {
	Spec            storage.NFSPlacementSnapshotSpec
	CandidateDigest string
}

// EffectiveReadback is a fresh read_effective/identity result under the same
// Backend consistency boundary, not a re-parse of CommittedRecord.Spec.
// The adapter must join committed ingestion receipts/current intent to bind
// proof to Probe UID/generation/fingerprint; read_effective alone lacks them.
// PodBinding is recomputed from reserved internal source and trusted actual
// storage projection plus current PV/PVT/owner/cluster reads, not copied from
// a stored digest. Missing joins return no Effective readback, never a guess.
// Now is that authority read's UTC clock, never the carrier creationTimestamp.
type EffectiveReadback struct {
	Now                 string
	ClusterPublicID     string
	PodBinding          storage.NFSPodBinding
	PolicyRef           storage.NFSPolicyReference
	ProbeRef            storage.NFSProbeReference
	EndpointFingerprint string
	EligibleNodes       []storage.NFSEligibleNode
}

type PublicationReadback struct {
	InstancePublicID      string
	RelationshipPublicID  string
	ReservationState      string // reserved/current/aborted/terminal from durable row
	PublicationGeneration int64
	Pending               *PendingRecord
	Committed             *CommittedRecord
	Effective             *EffectiveReadback
}

// DrainTuple is the exact acknowledged request identity. Neither this type
// nor a bool is authority: its reader must parse authenticated current Lease
// state under the future fixed annotation wire and validate bound leader
// identity. There is no generic Approved/Verified flag or production adapter.
type DrainTuple struct {
	LeaseUID               string
	RequestResourceVersion string
	BackendHolderIdentity  string
	FenceEpoch             int64
	TargetGeneration       int64
	RequestID              string
	OperatorPodUID         string
}

// PublisherFenceReadback must come from direct, mutually consistent Lease and
// current leader/Pod reads. Request and Ack instants are authoritative API
// readback instants; the adapter must prove exact CAS lineage/8-second ack,
// epoch invalidation and drain completion, not infer them from a Pod's shape.
// Missing canonical annotation and current-leader adapters keep this gate dark.
type PublisherFenceReadback struct {
	Lease               *coordination.Lease
	Request             DrainTuple
	Acknowledgement     DrainTuple
	LeaderPod           *core.Pod
	CurrentLeaderPodUID string
	RequestAt           string
	AcknowledgedAt      string
	Now                 string
}
type PublisherFenceReader interface {
	ReadPublisherFence(context.Context, string) (PublisherFenceReadback, error)
}

type Dependencies struct {
	Clients kubernetes.Interface
	Backend PublicationReader
	Fence   PublisherFenceReader
}

type Handler struct {
	config Config
	deps   Dependencies
}

// NewHandler leaves absent prerequisites unavailable at Handle; it does not
// silently install mock adapters or bypass validation when a reader is nil.
func NewHandler(config Config, deps Dependencies) (*Handler, error) {
	if !config.Enabled {
		return nil, nil
	}
	if err := config.validate(); err != nil {
		return nil, err
	}
	return &Handler{config: config, deps: deps}, nil
}
