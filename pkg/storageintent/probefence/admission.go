package probefence

import (
	"context"
	"encoding/json"
	"errors"
	"reflect"

	admissionv1 "k8s.io/api/admission/v1"
	coordination "k8s.io/api/coordination/v1"
	apiequality "k8s.io/apimachinery/pkg/api/equality"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	meta "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/util/validation"
	"k8s.io/apiserver/pkg/authentication/serviceaccount"
	"sigs.k8s.io/controller-runtime/pkg/webhook/admission"

	storage "gpustack.ai/gpustack/api/storageintent/v1alpha1"
	"gpustack.ai/gpustack/pkg/kubeclients/kubernetes"
)

const WebhookPath = "/validate-storage-gpustack-ai-probe-leases"

type Config struct {
	Enabled                               bool
	ReleaseNamespace, ProbeServiceAccount string
}

type Handler struct {
	config  Config
	clients kubernetes.Interface
}

func NewHandler(config Config, clients kubernetes.Interface) (*Handler, error) {
	if !config.Enabled {
		return nil, nil
	}
	if len(validation.IsDNS1123Label(config.ReleaseNamespace)) != 0 ||
		len(validation.IsDNS1123Subdomain(config.ProbeServiceAccount)) != 0 || clients == nil {
		return nil, errors.New("probe Lease admission unavailable")
	}
	return &Handler{config: config, clients: clients}, nil
}

func (h *Handler) HTTPWebhook() *admission.Webhook {
	if h == nil || !h.config.Enabled {
		return nil
	}
	return (&admission.Webhook{Handler: h}).WithRecoverPanic(true)
}

func (h *Handler) Handle(ctx context.Context, req admission.Request) admission.Response {
	deny := admission.Denied("probe Lease rejected")
	if h == nil || !h.matches(req) || req.UserInfo.Username != "system:serviceaccount:"+h.config.ReleaseNamespace+":"+h.config.ProbeServiceAccount {
		return deny
	}
	owner, ok := boundOwner(req, h.config.ReleaseNamespace, h.config.ProbeServiceAccount)
	if !ok {
		return deny
	}
	client := h.clients.CoordinationV1().Leases(h.config.ReleaseNamespace)
	switch req.Operation {
	case admissionv1.Create:
		next, key, ok := candidate(req.Object.Raw, req.Name, req.Namespace, owner, false)
		if !ok || !h.currentAuthority(ctx, key, owner) {
			return deny
		}
		if next.UID != "" || next.ResourceVersion != "" {
			return deny
		}
		if _, getErr := client.Get(ctx, next.Name, meta.GetOptions{}); !apierrors.IsNotFound(getErr) {
			return deny
		}
	case admissionv1.Update:
		next, key, ok := candidate(req.Object.Raw, req.Name, req.Namespace, owner, false)
		if !ok || !h.currentAuthority(ctx, key, owner) {
			return deny
		}
		old, oldKey, oldOK := candidate(req.OldObject.Raw, req.Name, req.Namespace, owner, true)
		if !oldOK || oldKey != key ||
			next.UID != old.UID || next.ResourceVersion != old.ResourceVersion {
			return deny
		}
		current, getErr := client.Get(ctx, old.Name, meta.GetOptions{})
		if getErr != nil || !sameAPIObject(current, old) || !renewalOnly(old, next) {
			return deny
		}
	case admissionv1.Delete:
		old, key, oldOwner, ok := storedCandidate(
			req.OldObject.Raw, req.Name, req.Namespace, h.config.ProbeServiceAccount,
		)
		if !ok || !h.currentOwner(ctx, owner, "") || !exactDeleteOptions(req.Options.Raw, old) {
			return deny
		}
		current, getErr := client.Get(ctx, old.Name, meta.GetOptions{})
		if getErr != nil || !sameAPIObject(current, old) {
			return deny
		}
		orphan, live := h.classifyStoredOwner(ctx, key, oldOwner)
		if !orphan && (!live || oldOwner != owner) {
			return deny
		}
	default:
		return deny
	}
	return admission.Allowed("exact node probe Lease validated")
}

func storedCandidate(raw []byte, name, namespace, serviceAccount string) (*coordination.Lease, Key, Owner, bool) {
	var lease coordination.Lease
	if json.Unmarshal(raw, &lease) != nil || lease.APIVersion != coordination.SchemeGroupVersion.String() || lease.Kind != "Lease" ||
		lease.Name != name || lease.Namespace != namespace {
		return nil, Key{}, Owner{}, false
	}
	key, owner, ok := StoredOwner(&lease, namespace, serviceAccount)
	return &lease, key, owner, ok
}

func candidate(raw []byte, name, namespace string, owner Owner, stored bool) (*coordination.Lease, Key, bool) {
	var lease coordination.Lease
	if json.Unmarshal(raw, &lease) != nil || lease.APIVersion != coordination.SchemeGroupVersion.String() || lease.Kind != "Lease" ||
		lease.Name != name || lease.Namespace != namespace {
		return nil, Key{}, false
	}
	key, err := Decode(&lease)
	if err != nil || stored && !MatchesStored(&lease, key, owner) || !stored && !MatchesCandidate(&lease, key, owner) {
		return nil, Key{}, false
	}
	return &lease, key, true
}

func exactDeleteOptions(raw []byte, lease *coordination.Lease) bool {
	var options meta.DeleteOptions
	return lease != nil && json.Unmarshal(raw, &options) == nil && options.Preconditions != nil &&
		options.Preconditions.UID != nil && *options.Preconditions.UID == lease.UID &&
		options.Preconditions.ResourceVersion != nil && *options.Preconditions.ResourceVersion == lease.ResourceVersion &&
		options.GracePeriodSeconds == nil && options.PropagationPolicy == nil && len(options.DryRun) == 0 &&
		(options.TypeMeta == meta.TypeMeta{} || options.TypeMeta == (meta.TypeMeta{APIVersion: "v1", Kind: "DeleteOptions"}))
}

func (h *Handler) matches(req admission.Request) bool {
	kind := meta.GroupVersionKind{Group: "coordination.k8s.io", Version: "v1", Kind: "Lease"}
	resource := meta.GroupVersionResource{Group: "coordination.k8s.io", Version: "v1", Resource: "leases"}
	return req.Namespace == h.config.ReleaseNamespace && req.Name != "" && req.Kind == kind && req.Resource == resource &&
		req.SubResource == "" && req.RequestSubResource == "" &&
		(req.RequestKind == nil || *req.RequestKind == kind) && (req.RequestResource == nil || *req.RequestResource == resource)
}

func boundOwner(req admission.Request, namespace, account string) (Owner, bool) {
	one := func(key string) (string, bool) {
		values := req.UserInfo.Extra[key]
		return first(values), len(values) == 1 && validText(first(values))
	}
	podName, podNameOK := one(serviceaccount.PodNameKey)
	podUID, podUIDOK := one(serviceaccount.PodUIDKey)
	nodeName, nodeNameOK := one(serviceaccount.NodeNameKey)
	nodeUID, nodeUIDOK := one(serviceaccount.NodeUIDKey)
	owner := Owner{
		Namespace: namespace, PodName: podName, PodUID: podUID, NodeName: nodeName, NodeUID: nodeUID, ServiceAccountName: account,
	}
	return owner, podNameOK && podUIDOK && nodeNameOK && nodeUIDOK
}

func first(values []string) string {
	if len(values) == 0 {
		return ""
	}
	return values[0]
}

func (h *Handler) currentAuthority(ctx context.Context, key Key, owner Owner) bool {
	probe, err := h.clients.StorageIntentV1alpha1().NFSReachabilityProbes().Get(ctx, key.ProbeName, meta.GetOptions{})
	if err != nil || !matchesProbe(probe, key) {
		return false
	}
	return owner.NodeName == key.NodeName && owner.NodeUID == key.NodeUID && h.currentOwner(ctx, owner, key.NodePublicID)
}

func (h *Handler) currentOwner(ctx context.Context, owner Owner, nodePublicID string) bool {
	node, err := h.clients.CoreV1().Nodes().Get(ctx, owner.NodeName, meta.GetOptions{})
	if err != nil || node == nil || node.DeletionTimestamp != nil || string(node.UID) != owner.NodeUID ||
		(nodePublicID != "" && node.Labels["storage.gpustack.ai/node-public-id"] != nodePublicID) {
		return false
	}
	pod, err := h.clients.CoreV1().Pods(owner.Namespace).Get(ctx, owner.PodName, meta.GetOptions{})
	return err == nil && pod != nil && pod.DeletionTimestamp == nil && string(pod.UID) == owner.PodUID &&
		pod.Spec.NodeName == owner.NodeName && pod.Spec.ServiceAccountName == owner.ServiceAccountName
}

func (h *Handler) classifyStoredOwner(ctx context.Context, key Key, owner Owner) (orphan, live bool) {
	pod, err := h.clients.CoreV1().Pods(owner.Namespace).Get(ctx, owner.PodName, meta.GetOptions{})
	if apierrors.IsNotFound(err) {
		return true, false
	}
	if err != nil || pod == nil || pod.Name != owner.PodName || pod.Namespace != owner.Namespace {
		return false, false
	}
	if string(pod.UID) != owner.PodUID || pod.DeletionTimestamp != nil {
		return true, false
	}
	if pod.Spec.NodeName != owner.NodeName || pod.Spec.ServiceAccountName != owner.ServiceAccountName {
		return false, false
	}
	node, err := h.clients.CoreV1().Nodes().Get(ctx, owner.NodeName, meta.GetOptions{})
	if err != nil || node == nil || node.Name != owner.NodeName || string(node.UID) != owner.NodeUID ||
		node.DeletionTimestamp != nil || node.Labels["storage.gpustack.ai/node-public-id"] != key.NodePublicID {
		return false, false
	}
	return false, true
}

func matchesProbe(probe *storage.NFSReachabilityProbe, key Key) bool {
	if probe == nil || probe.DeletionTimestamp != nil || probe.Namespace != "" || probe.Name != key.ProbeName || string(probe.UID) != key.ProbeUID ||
		probe.Generation != key.ProbeGeneration || probe.Spec.ContractVersion != 1 || probe.Spec.PolicyRef.PublicID != key.PolicyPublicID ||
		probe.Spec.PolicyRef.Revision != key.PolicyRevision || probe.Spec.ClusterPublicID != key.ClusterPublicID ||
		probe.Spec.PersistentVolumeTypeRef.Name != key.PersistentVolumeTypeRef || probe.Spec.EndpointFingerprint != key.EndpointFingerprint ||
		probe.Spec.IntervalSeconds != 60 || probe.Spec.TimeoutSeconds != 10 || probe.Spec.MaxOutstandingIntervals != 10 {
		return false
	}
	previous := ""
	matched := false
	names, uids := make(map[string]bool), make(map[string]bool)
	for _, target := range probe.Spec.Targets {
		if !validText(target.NodePublicID) || !validText(target.NodeName) || !validText(target.NodeUID) ||
			target.IdentityLabelValue != target.NodePublicID || target.NodePublicID <= previous || names[target.NodeName] || uids[target.NodeUID] {
			return false
		}
		previous, names[target.NodeName], uids[target.NodeUID] = target.NodePublicID, true, true
		if target.NodePublicID == key.NodePublicID {
			if matched || target.NodeName != key.NodeName || target.NodeUID != key.NodeUID {
				return false
			}
			matched = true
		}
	}
	return matched
}

func sameAPIObject(a, b *coordination.Lease) bool {
	if a == nil || b == nil {
		return false
	}
	x, y := a.DeepCopy(), b.DeepCopy()
	x.TypeMeta, y.TypeMeta = meta.TypeMeta{}, meta.TypeMeta{}
	x.ManagedFields, y.ManagedFields = nil, nil
	return apiequality.Semantic.DeepEqual(x, y)
}

func renewalOnly(old, next *coordination.Lease) bool {
	if old.Spec.RenewTime == nil || next.Spec.RenewTime == nil || !next.Spec.RenewTime.After(old.Spec.RenewTime.Time) {
		return false
	}
	x := next.DeepCopy()
	x.Spec.RenewTime = old.Spec.RenewTime
	return reflect.DeepEqual(x, old)
}
