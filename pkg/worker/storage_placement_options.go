package worker

import (
	"errors"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"unicode"

	"github.com/spf13/pflag"
	"k8s.io/apimachinery/pkg/util/validation"

	"gpustack.ai/gpustack/pkg/manager"
	"gpustack.ai/gpustack/pkg/storageintent/observation"
	"gpustack.ai/gpustack/pkg/storageintent/placementadmission"
	"gpustack.ai/gpustack/pkg/storageintent/placementread"
	"gpustack.ai/gpustack/pkg/storageintent/terminaladmission"
)

const storageBackendCredentialMaxBytes = 4096

// storagePlacementOptions is a process-owned bootstrap seam. The API key is
// mounted from a Secret and never appears in argv or an API object.
type storagePlacementOptions struct {
	enabled                                                           bool
	releaseNamespace, backendURL, backendCredentialFile               string
	backendServiceAccount, probeServiceAccount, receiptServiceAccount string
	podNamespace, podName, podUID, operatorServiceAccount             string
}

func (o *storagePlacementOptions) addFlags(fs *pflag.FlagSet) {
	fs.BoolVar(&o.enabled, "storage-placement", false, "enable the fully scoped storage placement runtime")
	fs.StringVar(&o.releaseNamespace, "storage-placement-release-namespace", "", "namespace containing storage placement carriers")
	fs.StringVar(&o.backendURL, "storage-placement-backend-url", "", "trusted HTTPS Backend origin")
	fs.StringVar(&o.backendCredentialFile, "storage-placement-backend-credential-file", "", "absolute path to the Backend API key")
	fs.StringVar(&o.backendServiceAccount, "storage-placement-backend-service-account", "", "dedicated Backend publisher ServiceAccount name")
	fs.StringVar(&o.probeServiceAccount, "storage-placement-probe-service-account", "", "dedicated node probe ServiceAccount name")
	fs.StringVar(&o.receiptServiceAccount, "storage-placement-receipt-service-account", "", "dedicated receipt producer ServiceAccount name")
	fs.StringVar(&o.podNamespace, "storage-placement-pod-namespace", "", "trusted downward-API operator Pod namespace")
	fs.StringVar(&o.podName, "storage-placement-pod-name", "", "trusted downward-API operator Pod name")
	fs.StringVar(&o.podUID, "storage-placement-pod-uid", "", "trusted downward-API operator Pod UID")
	fs.StringVar(&o.operatorServiceAccount, "storage-placement-operator-service-account", "", "operator Pod ServiceAccount name")
}

func (o *storagePlacementOptions) validate() error {
	if !o.enabled {
		return nil
	}
	if len(validation.IsDNS1123Label(o.releaseNamespace)) != 0 ||
		len(validation.IsDNS1123Subdomain(o.backendServiceAccount)) != 0 ||
		len(validation.IsDNS1123Subdomain(o.probeServiceAccount)) != 0 ||
		len(validation.IsDNS1123Subdomain(o.receiptServiceAccount)) != 0 ||
		len(validation.IsDNS1123Label(o.podNamespace)) != 0 ||
		len(validation.IsDNS1123Subdomain(o.podName)) != 0 || len(validation.IsDNS1123Subdomain(o.operatorServiceAccount)) != 0 ||
		o.podUID == "" || !filepath.IsAbs(o.backendCredentialFile) || filepath.Clean(o.backendCredentialFile) != o.backendCredentialFile ||
		o.backendServiceAccount == o.probeServiceAccount ||
		o.backendServiceAccount == o.receiptServiceAccount ||
		o.probeServiceAccount == o.receiptServiceAccount ||
		(o.podNamespace == o.releaseNamespace &&
			(o.operatorServiceAccount == o.backendServiceAccount ||
				o.operatorServiceAccount == o.probeServiceAccount ||
				o.operatorServiceAccount == o.receiptServiceAccount)) {
		return errors.New("--storage-placement: incomplete or overlapping runtime scope")
	}
	return nil
}

func (o *storagePlacementOptions) complete(m *manager.Config) (*StoragePlacementConfig, error) {
	if !o.enabled {
		return nil, nil
	}
	if err := o.validate(); err != nil || m == nil || !m.KubeLeaderElection || m.KubeLeaderElectionID == "" || m.KubeLeaderLease <= 0 ||
		m.LoopbackKubeClient == nil || m.LoopbackKubeHTTPClient == nil {
		return nil, errors.New("storage placement runtime prerequisites unavailable")
	}
	transport, err := newCredentialTransport(o.backendCredentialFile)
	if err != nil {
		return nil, err
	}
	backend, err := placementread.NewHTTPBackendReader(placementread.HTTPBackendConfig{
		Enabled: true, BaseURL: o.backendURL,
		Client: &http.Client{Transport: transport, Timeout: placementread.HTTPBackendTimeout},
	})
	if err != nil {
		return nil, err
	}
	m.KubeLeaderNamespace = o.releaseNamespace
	m.PodUIDLeaderIdentity = &manager.PodUIDLeaderIdentity{
		Namespace: o.podNamespace, PodName: o.podName, PodUID: o.podUID, ServiceAccountName: o.operatorServiceAccount,
	}
	return &StoragePlacementConfig{
		Enabled: true, ReleaseNamespace: o.releaseNamespace, Backend: backend,
		BackendServiceAccount:  placementadmission.ServiceAccount{Namespace: o.releaseNamespace, Name: o.backendServiceAccount},
		ProbeServiceAccount:    observation.ServiceAccount{Namespace: o.releaseNamespace, Name: o.probeServiceAccount},
		ReceiptServiceAccount:  terminaladmission.ServiceAccount{Namespace: o.releaseNamespace, Name: o.receiptServiceAccount},
		OperatorServiceAccount: placementadmission.ServiceAccount{Namespace: o.podNamespace, Name: o.operatorServiceAccount},
	}, nil
}

type credentialTransport struct {
	base http.RoundTripper
	path string
}

func newCredentialTransport(path string) (*credentialTransport, error) {
	if !filepath.IsAbs(path) || filepath.Clean(path) != path {
		return nil, errors.New("storage Backend credential unavailable")
	}
	if _, err := readCredential(path); err != nil {
		return nil, err
	}
	base, ok := http.DefaultTransport.(*http.Transport)
	if !ok {
		return nil, errors.New("storage Backend transport unavailable")
	}
	return &credentialTransport{base: base.Clone(), path: path}, nil
}

func readCredential(path string) (string, error) {
	raw, err := os.ReadFile(path)
	value := strings.TrimSpace(string(raw))
	if err != nil || len(raw) == 0 || len(raw) > storageBackendCredentialMaxBytes || value == "" || value != string(raw) && value+"\n" != string(raw) ||
		strings.IndexFunc(value, func(r rune) bool { return unicode.IsControl(r) || unicode.IsSpace(r) }) >= 0 {
		return "", errors.New("storage Backend credential unavailable")
	}
	return value, nil
}

func (t *credentialTransport) RoundTrip(request *http.Request) (*http.Response, error) {
	if t == nil || t.base == nil || request == nil {
		return nil, errors.New("storage Backend transport unavailable")
	}
	credential, err := readCredential(t.path)
	if err != nil {
		return nil, err
	}
	next := request.Clone(request.Context())
	next.Header = request.Header.Clone()
	next.Header.Set("Authorization", "Bearer "+credential)
	return t.base.RoundTrip(next)
}
