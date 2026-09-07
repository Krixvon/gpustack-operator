// Package terminaladmission validates immutable retained-NFS detach carriers.
package terminaladmission

import (
	"errors"

	"k8s.io/apimachinery/pkg/util/validation"
	"k8s.io/client-go/dynamic"

	"gpustack.ai/gpustack/pkg/kubeclients/kubernetes"
	"gpustack.ai/gpustack/pkg/storageintent/placementadmission"
)

var errUnavailable = errors.New("terminal carrier authority unavailable")

// ServiceAccount is trusted deployment configuration, never body authority.
type ServiceAccount struct{ Namespace, Name string }

func (s ServiceAccount) username() string {
	return "system:serviceaccount:" + s.Namespace + ":" + s.Name
}

func (s ServiceAccount) valid() bool {
	return len(validation.IsDNS1123Label(s.Namespace)) == 0 && len(validation.IsDNS1123Subdomain(s.Name)) == 0
}

// Config is default-off and installs neither CRDs, RBAC nor webhook objects.
type Config struct {
	Enabled                bool
	ReleaseNamespace       string
	BackendServiceAccount  ServiceAccount
	ReceiptServiceAccount  ServiceAccount
	OperatorServiceAccount ServiceAccount
}

func (c Config) validate() error {
	if len(validation.IsDNS1123Label(c.ReleaseNamespace)) != 0 || !c.BackendServiceAccount.valid() ||
		!c.ReceiptServiceAccount.valid() || !c.OperatorServiceAccount.valid() ||
		c.ReceiptServiceAccount.Namespace != c.ReleaseNamespace || c.OperatorServiceAccount.Namespace != c.ReleaseNamespace ||
		c.BackendServiceAccount == c.ReceiptServiceAccount || c.OperatorServiceAccount == c.ReceiptServiceAccount ||
		c.BackendServiceAccount == c.OperatorServiceAccount {
		return errUnavailable
	}
	return nil
}

// Dependencies are direct readers. No informer cache or submitted assertion is
// accepted as evidence for current Kubernetes or Backend identity.
type Dependencies struct {
	Clients  kubernetes.Interface
	Carriers dynamic.Interface
	Backend  placementadmission.PublicationReader
	Fence    placementadmission.PublisherFenceReader
}

type Handler struct {
	config Config
	deps   Dependencies
}

func NewHandler(config Config, deps Dependencies) (*Handler, error) {
	if !config.Enabled {
		return nil, nil
	}
	if err := config.validate(); err != nil {
		return nil, err
	}
	if deps.Clients == nil || deps.Carriers == nil || deps.Backend == nil || deps.Fence == nil {
		return nil, errUnavailable
	}
	return &Handler{config: config, deps: deps}, nil
}
