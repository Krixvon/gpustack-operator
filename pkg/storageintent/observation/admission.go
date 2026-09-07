package observation

import (
	"context"
	"errors"

	admissionv1 "k8s.io/api/admission/v1"
	corev1 "k8s.io/api/core/v1"
	meta "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/util/validation"
	"k8s.io/apiserver/pkg/authentication/serviceaccount"
	"sigs.k8s.io/controller-runtime/pkg/webhook/admission"

	storage "gpustack.ai/gpustack/api/storageintent/v1alpha1"
	"gpustack.ai/gpustack/pkg/kubeclients/kubernetes"
	"gpustack.ai/gpustack/pkg/storageintent/probefence"
)

const (
	identityLabel       = "storage.gpustack.ai/node-public-id"
	observationKind     = "NFSReachabilityObservation"
	observationResource = "nfsreachabilityobservations"
)

// ServiceAccount is deployment configuration, never a value from the object body.
type ServiceAccount struct {
	Namespace string
	Name      string
}

func (s ServiceAccount) username() string {
	return "system:serviceaccount:" + s.Namespace + ":" + s.Name
}

func (s ServiceAccount) valid() bool {
	return len(validation.IsDNS1123Label(s.Namespace)) == 0 && len(validation.IsDNS1123Subdomain(s.Name)) == 0
}

// Config is intentionally disabled by default. Enabling does not install CRDs,
// RBAC, quotas, TLS authentication, a webhook configuration, or a runtime route.
type Config struct {
	Enabled               bool
	ReleaseNamespace      string
	ProbeServiceAccount   ServiceAccount
	BackendServiceAccount ServiceAccount
}

func (c Config) validate() error {
	if len(validation.IsDNS1123Label(c.ReleaseNamespace)) != 0 || !c.ProbeServiceAccount.valid() ||
		!c.BackendServiceAccount.valid() || c.ProbeServiceAccount.Namespace != c.ReleaseNamespace ||
		c.ProbeServiceAccount == c.BackendServiceAccount {
		return errors.New("invalid observation admission configuration")
	}
	return nil
}

// Handler accepts AdmissionRequests only from an authenticated API-server
// transport. UserInfo and metadata.creationTimestamp are trusted ONLY under
// that deployment prerequisite; the HTTP wrapper does not authenticate callers.
type Handler struct {
	config  Config
	clients kubernetes.Interface
}

// NewHandler accepts the generated direct API client (or its test fake), never
// an informer-backed reader. Disabled configuration returns no handler.
func NewHandler(config Config, clients kubernetes.Interface) (*Handler, error) {
	if !config.Enabled {
		return nil, nil
	}
	if err := config.validate(); err != nil {
		return nil, err
	}
	if clients == nil {
		return nil, errors.New("observation admission requires direct API clients")
	}
	return &Handler{config: config, clients: clients}, nil
}

// Handle validates one create or Backend deletion without mutating authority.
func (h *Handler) Handle(ctx context.Context, req admission.Request) admission.Response {
	deny := admission.Denied("observation admission rejected")
	if h == nil || !h.config.Enabled || !h.matches(req) {
		return deny
	}
	switch req.Operation {
	case admissionv1.Delete:
		// Backend must be able to delete/quarantine malformed historical objects.
		// DELETE does not manufacture evidence and needs no body-derived authority.
		if req.UserInfo.Username == h.config.BackendServiceAccount.username() {
			return admission.Allowed("Backend evidence cleanup")
		}
		return deny
	case admissionv1.Create:
		if req.UserInfo.Username != h.config.ProbeServiceAccount.username() {
			return deny
		}
	default:
		// PATCH and apply are UPDATE operations in admission. No status or other
		// subresource is exempt, including requests from privileged identities.
		return deny
	}
	body, err := strictJSON(req.Object.Raw)
	if err != nil {
		return deny
	}
	obj, ok := exactShape(body, "apiVersion", "kind", "metadata", "spec")
	if !ok || obj["apiVersion"] != storage.SchemeGroupVersion.String() || obj["kind"] != observationKind {
		return deny
	}
	metadata, ok := obj["metadata"].(map[string]any)
	if !ok || metadata["name"] != req.Name || metadata["namespace"] != h.config.ReleaseNamespace {
		return deny
	}
	// Finalizers would require forbidden UPDATEs for cleanup. Owner references
	// would introduce garbage-collector deletion rather than Backend cleanup.
	for _, key := range []string{"finalizers", "ownerReferences"} {
		if value, exists := metadata[key]; exists && value != nil {
			entries, isList := value.([]any)
			if !isList || len(entries) != 0 {
				return deny
			}
		}
	}
	if metadata["deletionTimestamp"] != nil || metadata["deletionGracePeriodSeconds"] != nil {
		return deny
	}
	created, ok := metadata["creationTimestamp"].(string)
	if !ok {
		return deny
	}
	spec, err := decodeSpec(obj["spec"])
	owner, ownerOK := nodeBoundCaller(req, h.config, spec.Node)
	if err != nil || validateTimes(spec, created) != nil || !ownerOK {
		return deny
	}
	name, err := CanonicalName(spec.ProbeRef.UID, spec.ProbeRef.Generation, spec.Node.PublicID, spec.IntervalStartedAt)
	if err != nil || req.Name != name {
		return deny
	}
	// Empty ResourceVersion requests the most recent API state, not cache RV=0.
	probe, err := h.clients.StorageIntentV1alpha1().NFSReachabilityProbes().Get(ctx, spec.ProbeRef.Name, meta.GetOptions{})
	if err != nil || !matchesProbe(probe, spec) {
		return deny
	}
	node, err := h.clients.CoreV1().Nodes().Get(ctx, spec.Node.Name, meta.GetOptions{})
	if err != nil || !matchesNode(node, spec.Node) {
		return deny
	}
	key := probefence.Key{
		ProbeName: spec.ProbeRef.Name, ProbeUID: spec.ProbeRef.UID, ProbeGeneration: spec.ProbeRef.Generation,
		PolicyPublicID: spec.PolicyRef.PublicID, PolicyRevision: spec.PolicyRef.Revision,
		ClusterPublicID: spec.ClusterPublicID, PersistentVolumeTypeRef: probe.Spec.PersistentVolumeTypeRef.Name,
		EndpointFingerprint: spec.EndpointFingerprint, NodePublicID: spec.Node.PublicID, NodeName: spec.Node.Name,
		NodeUID: spec.Node.UID, IntervalStartedAt: spec.IntervalStartedAt,
	}
	leaseName, err := probefence.Name(key)
	if err != nil {
		return deny
	}
	lease, err := h.clients.CoordinationV1().Leases(h.config.ReleaseNamespace).Get(ctx, leaseName, meta.GetOptions{})
	if err != nil || !probefence.MatchesStored(lease, key, owner) {
		return deny
	}
	pod, err := h.clients.CoreV1().Pods(owner.Namespace).Get(ctx, owner.PodName, meta.GetOptions{})
	if err != nil || pod == nil || pod.DeletionTimestamp != nil || string(pod.UID) != owner.PodUID ||
		pod.Spec.NodeName != owner.NodeName || pod.Spec.ServiceAccountName != owner.ServiceAccountName {
		return deny
	}
	return admission.Allowed("create-only evidence validated; not placement authority")
}

func nodeBoundCaller(req admission.Request, config Config, node storage.NFSObservedNode) (probefence.Owner, bool) {
	one := func(key string) (string, bool) {
		values := req.UserInfo.Extra[key]
		return first(values), len(values) == 1 && first(values) != ""
	}
	podName, podNameOK := one(serviceaccount.PodNameKey)
	podUID, podUIDOK := one(serviceaccount.PodUIDKey)
	nodeName, nodeNameOK := one(serviceaccount.NodeNameKey)
	nodeUID, nodeUIDOK := one(serviceaccount.NodeUIDKey)
	owner := probefence.Owner{
		Namespace: config.ReleaseNamespace, PodName: podName, PodUID: podUID,
		NodeName: nodeName, NodeUID: nodeUID, ServiceAccountName: config.ProbeServiceAccount.Name,
	}
	return owner, podNameOK && podUIDOK && nodeNameOK && nodeUIDOK && nodeName == node.Name && nodeUID == node.UID
}

func first(values []string) string {
	if len(values) == 0 {
		return ""
	}
	return values[0]
}

func (h *Handler) matches(req admission.Request) bool {
	kind := meta.GroupVersionKind{Group: storage.GroupName, Version: "v1alpha1", Kind: observationKind}
	resource := meta.GroupVersionResource{Group: storage.GroupName, Version: "v1alpha1", Resource: observationResource}
	return req.Namespace == h.config.ReleaseNamespace && req.Name != "" && req.Kind == kind && req.Resource == resource &&
		req.SubResource == "" && req.RequestSubResource == "" &&
		(req.RequestKind == nil || *req.RequestKind == kind) && (req.RequestResource == nil || *req.RequestResource == resource)
}

func matchesProbe(probe *storage.NFSReachabilityProbe, spec storage.NFSReachabilityObservationSpec) bool {
	if probe == nil || probe.DeletionTimestamp != nil || probe.Namespace != "" || probe.Name != spec.ProbeRef.Name ||
		string(probe.UID) != spec.ProbeRef.UID || probe.Generation != spec.ProbeRef.Generation ||
		probe.Spec.ContractVersion != 1 || probe.Spec.PolicyRef != spec.PolicyRef ||
		probe.Spec.ClusterPublicID != spec.ClusterPublicID || probe.Spec.EndpointFingerprint != spec.EndpointFingerprint ||
		probe.Spec.IntervalSeconds != 60 || probe.Spec.TimeoutSeconds != 10 || probe.Spec.MaxOutstandingIntervals != 10 ||
		!validText(probe.Spec.PersistentVolumeTypeRef.Name) {
		return false
	}
	previous := ""
	matched := false
	for _, target := range probe.Spec.Targets {
		if !validText(target.NodePublicID) || !validText(target.NodeName) || !validText(target.NodeUID) ||
			target.IdentityLabelValue != target.NodePublicID || target.NodePublicID <= previous {
			return false
		}
		previous = target.NodePublicID
		if target.NodePublicID == spec.Node.PublicID {
			matched = target.NodeName == spec.Node.Name && target.NodeUID == spec.Node.UID
		}
	}
	return matched
}

func matchesNode(node *corev1.Node, expected storage.NFSObservedNode) bool {
	return node != nil && node.DeletionTimestamp == nil && node.Namespace == "" && node.Name == expected.Name &&
		string(node.UID) == expected.UID && node.Labels[identityLabel] == expected.PublicID
}
