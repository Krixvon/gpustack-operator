// Package topologyidentity protects the immutable Backend-owned Node identity
// label and reconciles it from exact live Kubernetes Node UIDs.
package topologyidentity

import "context"

const (
	IdentityLabel        = "storage.gpustack.ai/node-public-id"
	AdmissionWebhookPath = "/storage-topology-node-admission"
	backendAdmissionPath = "/v2-private/krixvon/storage-topology/node-name-admission"
	backendBindingsPath  = "/v2-private/krixvon/storage-topology/bindings/read"
	backendBindPath      = "/v2-private/krixvon/storage-topology/bindings/bind"
	backendRetirePath    = "/v2-private/krixvon/storage-topology/bindings/retire"
)

type NodeTuple struct {
	ClusterPublicID string `json:"clusterPublicID"`
	NodeName        string `json:"nodeName"`
	NodeUID         string `json:"nodeUID"`
}

type ExactNodeTuple struct {
	NodeTuple
	NodePublicID string `json:"nodePublicID"`
}

type AdmissionDecision struct {
	SchemaVersion int `json:"schemaVersion"`
	NodeTuple
	Allowed        bool   `json:"allowed"`
	Reason         string `json:"reason"`
	LedgerRevision int64  `json:"ledgerRevision"`
	NodePublicID   string `json:"nodePublicID"`
	ActiveBinding  bool   `json:"activeBinding"`
}

type Binding struct {
	SchemaVersion int `json:"schemaVersion"`
	ExactNodeTuple
	Active         bool   `json:"active"`
	LedgerRevision int64  `json:"ledgerRevision"`
	RemovedAt      string `json:"removedAt,omitempty"`
}

type BindingInventory struct {
	SchemaVersion   int       `json:"schemaVersion"`
	ClusterPublicID string    `json:"clusterPublicID"`
	LedgerRevision  int64     `json:"ledgerRevision"`
	Bindings        []Binding `json:"bindings"`
}

type AdmissionBackend interface {
	AdmitNodeName(context.Context, NodeTuple) (AdmissionDecision, error)
}

type ReconcileBackend interface {
	Bind(context.Context, NodeTuple) (Binding, error)
	Retire(context.Context, ExactNodeTuple) (Binding, error)
	Bindings(context.Context, string) (BindingInventory, error)
}
