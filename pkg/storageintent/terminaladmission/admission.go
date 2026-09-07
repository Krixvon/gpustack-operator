package terminaladmission

import (
	"context"
	"encoding/json"
	"reflect"
	"sort"
	"strconv"
	"strings"
	"time"

	admissionv1 "k8s.io/api/admission/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	meta "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apiserver/pkg/authentication/serviceaccount"
	"sigs.k8s.io/controller-runtime/pkg/webhook/admission"

	storage "gpustack.ai/gpustack/api/storageintent/v1alpha1"
	worker "gpustack.ai/gpustack/api/worker/v1alpha1"
	"gpustack.ai/gpustack/pkg/storageintent/placementname"
)

const (
	intentKind      = "NFSDetachIntent"
	receiptKind     = "NFSUnmountReceipt"
	intentResource  = "nfsdetachintents"
	receiptResource = "nfsunmountreceipts"
	identityLabel   = "storage.gpustack.ai/node-public-id"
)

var (
	intentGVR  = schema.GroupVersionResource{Group: storage.GroupName, Version: "v1alpha1", Resource: intentResource}
	receiptGVR = schema.GroupVersionResource{Group: storage.GroupName, Version: "v1alpha1", Resource: receiptResource}
)

// Handle admits only authenticated immutable carriers whose full binding is
// reproduced by direct current reads. Any unavailable authority fails dark.
func (h *Handler) Handle(ctx context.Context, req admission.Request) admission.Response {
	deny := admission.Denied("terminal carrier rejected")
	kind, resource, ok := h.matches(req)
	if h == nil || !ok {
		return deny
	}
	if req.Operation == admissionv1.Delete {
		if req.UserInfo.Username != h.config.BackendServiceAccount.username() {
			return deny
		}
		ctx, cancel := context.WithTimeout(ctx, 4*time.Second)
		defer cancel()
		if h.preconditionedDelete(ctx, resource, req) {
			return admission.Allowed("Backend preconditioned carrier cleanup")
		}
		return deny
	}
	if req.Operation != admissionv1.Create {
		return deny
	}
	if (kind == intentKind && req.UserInfo.Username != h.config.BackendServiceAccount.username()) ||
		(kind == receiptKind && req.UserInfo.Username != h.config.ReceiptServiceAccount.username()) {
		return deny
	}
	ctx, cancel := context.WithTimeout(ctx, 4*time.Second)
	defer cancel()
	current, err := h.deps.Carriers.Resource(resource).Namespace(req.Namespace).Get(ctx, req.Name, meta.GetOptions{})
	if err == nil || current != nil || !apierrors.IsNotFound(err) {
		return deny
	}
	binding, intentUID, err := decodeCarrier(req.Object.Raw, kind, req.Name, req.Namespace, false)
	if err != nil || carrierName(binding.InstancePublicID, binding.FenceEpoch) != req.Name {
		return deny
	}
	boundNodeName, boundNodeUID := "", ""
	if kind == receiptKind {
		boundNodeName, boundNodeUID, ok = nodeBoundIdentity(req)
		if !ok || boundNodeUID != binding.NodeUID {
			return deny
		}
		intent, err := h.deps.Carriers.Resource(intentGVR).Namespace(req.Namespace).Get(ctx, req.Name, meta.GetOptions{})
		if err != nil || intent == nil || intent.GetUID() == "" || intent.GetResourceVersion() == "" || intent.GetDeletionTimestamp() != nil ||
			string(intent.GetUID()) != intentUID {
			return deny
		}
		raw, err := json.Marshal(intent.Object)
		if err != nil {
			return deny
		}
		original, _, err := decodeCarrier(raw, intentKind, req.Name, req.Namespace, true)
		if err != nil || !reflect.DeepEqual(original, binding) {
			return deny
		}
	}
	if !h.matchesCurrentBinding(ctx, kind, binding, boundNodeName, boundNodeUID) {
		return deny
	}
	if ctx.Err() != nil {
		return deny
	}
	return admission.Allowed("current fenced terminal carrier validated")
}

func (h *Handler) preconditionedDelete(ctx context.Context, resource schema.GroupVersionResource, req admission.Request) bool {
	current, err := h.deps.Carriers.Resource(resource).Namespace(req.Namespace).Get(ctx, req.Name, meta.GetOptions{})
	if err != nil || current == nil || current.GetUID() == "" || current.GetResourceVersion() == "" {
		return false
	}
	var options meta.DeleteOptions
	if json.Unmarshal(req.Options.Raw, &options) != nil || options.Preconditions == nil || options.Preconditions.UID == nil ||
		options.Preconditions.ResourceVersion == nil || *options.Preconditions.UID != current.GetUID() ||
		*options.Preconditions.ResourceVersion != current.GetResourceVersion() {
		return false
	}
	raw, err := json.Marshal(current.Object)
	if err != nil {
		return false
	}
	kind := intentKind
	if resource == receiptGVR {
		kind = receiptKind
	}
	_, _, err = decodeCarrier(raw, kind, req.Name, req.Namespace, true)
	return err == nil && ctx.Err() == nil
}

func (h *Handler) matches(req admission.Request) (string, schema.GroupVersionResource, bool) {
	if h == nil || !h.config.Enabled || req.Namespace != h.config.ReleaseNamespace || req.Name == "" ||
		req.SubResource != "" || req.RequestSubResource != "" {
		return "", schema.GroupVersionResource{}, false
	}
	for _, candidate := range []struct {
		kind     string
		resource schema.GroupVersionResource
	}{{intentKind, intentGVR}, {receiptKind, receiptGVR}} {
		kind := meta.GroupVersionKind{Group: storage.GroupName, Version: "v1alpha1", Kind: candidate.kind}
		resource := meta.GroupVersionResource(candidate.resource)
		if req.Kind == kind && req.Resource == resource && (req.RequestKind == nil || *req.RequestKind == kind) &&
			(req.RequestResource == nil || *req.RequestResource == resource) {
			return candidate.kind, candidate.resource, true
		}
	}
	return "", schema.GroupVersionResource{}, false
}

func nodeBoundIdentity(req admission.Request) (string, string, bool) {
	names := req.UserInfo.Extra[serviceaccount.NodeNameKey]
	uids := req.UserInfo.Extra[serviceaccount.NodeUIDKey]
	return first(names), first(uids), len(names) == 1 && len(uids) == 1 && validText(first(names)) && validText(first(uids))
}

func first(values []string) string {
	if len(values) == 0 {
		return ""
	}
	return values[0]
}

func carrierName(instance string, epoch int64) string {
	if !validText(instance) || len(instance) > 96 || epoch < 1 {
		return ""
	}
	var base strings.Builder
	for _, r := range strings.ToLower(instance) {
		if (r >= 'a' && r <= 'z') || (r >= '0' && r <= '9') || r == '.' || r == '-' {
			base.WriteRune(r)
		} else {
			base.WriteByte('-')
		}
	}
	value := strings.Trim(base.String(), ".-")
	if value == "" {
		return ""
	}
	suffix := "-" + strconv.FormatInt(epoch, 10)
	name := "detach-" + value
	if len(name) > 253-len(suffix) {
		name = strings.TrimRight(name[:253-len(suffix)], ".-")
	}
	return name + suffix
}

func (h *Handler) matchesCurrentBinding(ctx context.Context, kind string, binding storage.NFSTerminalBinding, nodeName, nodeUID string) bool {
	if binding.ContractVersion != 1 || binding.HolderIdentity != "backend-publisher/"+binding.InstancePublicID ||
		len(binding.OwnerPodUIDs) == 0 {
		return false
	}
	state, err := h.deps.Backend.ReadPublication(ctx, binding.InstancePublicID)
	if err != nil || state.ReservationState != "current" || state.InstancePublicID != binding.InstancePublicID ||
		state.RelationshipPublicID != binding.RelationshipPublicID || state.PublicationGeneration != binding.PublicationGeneration ||
		state.Pending == nil || state.Committed == nil || state.Committed.Spec.Phase != "Active" ||
		state.Committed.Spec.InstancePublicID != binding.InstancePublicID ||
		state.Committed.Spec.RelationshipPublicID != binding.RelationshipPublicID || state.Committed.Spec.PodBinding == nil {
		return false
	}
	namespace := state.Committed.Spec.PodBinding.Namespace
	if namespace == "" {
		return false
	}
	name, err := placementname.CanonicalName(binding.InstancePublicID)
	if err != nil {
		return false
	}
	snapshot, err := h.deps.Clients.StorageIntentV1alpha1().NFSPlacementSnapshots(h.config.ReleaseNamespace).Get(ctx, name, meta.GetOptions{})
	if err != nil || snapshot == nil || snapshot.DeletionTimestamp != nil || snapshot.UID == "" || snapshot.ResourceVersion == "" ||
		snapshot.Spec.ContractVersion != 1 || snapshot.Spec.Phase != "Pending" || snapshot.Spec.InstancePublicID != binding.InstancePublicID ||
		snapshot.Spec.RelationshipPublicID != binding.RelationshipPublicID || snapshot.Spec.PublicationGeneration != binding.PublicationGeneration ||
		snapshot.Spec.PlacementRevision != state.Pending.PriorRevision || snapshot.Spec.CandidatePlacementRevision == nil ||
		*snapshot.Spec.CandidatePlacementRevision != state.Pending.CandidateRevision || snapshot.Spec.CandidateDigest == nil ||
		*snapshot.Spec.CandidateDigest != state.Pending.CandidateDigest || state.Committed.Spec.PlacementRevision != state.Pending.PriorRevision ||
		state.Committed.CandidateDigest != state.Pending.PriorDigest {
		return false
	}
	fence, err := h.deps.Fence.ReadPublisherFence(ctx, binding.InstancePublicID)
	lease := fence.Lease
	if err != nil || lease == nil || lease.Namespace != h.config.ReleaseNamespace || lease.Name != name || lease.DeletionTimestamp != nil ||
		string(lease.UID) != binding.LeaseUID || lease.ResourceVersion != binding.LeaseResourceVersion ||
		lease.Spec.HolderIdentity == nil || *lease.Spec.HolderIdentity != binding.HolderIdentity ||
		lease.Annotations["storage.gpustack.ai/fence-epoch"] != strconv.FormatInt(binding.FenceEpoch, 10) ||
		fence.Request.LeaseUID != binding.LeaseUID || fence.Request.BackendHolderIdentity != binding.HolderIdentity ||
		fence.Request.FenceEpoch != binding.FenceEpoch || fence.Request.TargetGeneration != binding.PublicationGeneration {
		return false
	}
	boundNodeName, ok := eligibleNodeName(state.Committed.Spec.EligibleNodes, binding)
	if !ok || (nodeName != "" && (nodeName != boundNodeName || nodeUID != binding.NodeUID)) {
		return false
	}
	instance, ok := h.currentInstance(ctx, namespace, binding.InstanceUID)
	if !ok || instance.Spec.Stop == nil ||
		instance.Spec.Volume.Persistent == nil || instance.Spec.Volume.Persistent.Name == "" {
		return false
	}
	pv, err := h.deps.Clients.WorkerV1().InstancePersistentVolumes(namespace).Get(ctx, instance.Spec.Volume.Persistent.Name, meta.GetOptions{})
	if err != nil || pv == nil || pv.Namespace != namespace || pv.DeletionTimestamp != nil || string(pv.UID) != binding.PVUID {
		return false
	}
	node, err := h.deps.Clients.CoreV1().Nodes().Get(ctx, boundNodeName, meta.GetOptions{})
	if err != nil || node == nil || node.DeletionTimestamp != nil || string(node.UID) != binding.NodeUID ||
		node.Labels[identityLabel] != binding.NodePublicID {
		return false
	}
	owners, ok := h.ownerPods(ctx, namespace, instance.Name, binding.InstanceUID)
	if !ok {
		return false
	}
	switch kind {
	case intentKind:
		phaseAllowed := instance.Status.Phase == "Ready"
		if *instance.Spec.Stop {
			phaseAllowed = phaseAllowed || instance.Status.Phase == "Stopping" || instance.Status.Phase == "Deleting"
		}
		if !phaseAllowed ||
			instance.Status.NodeName != boundNodeName || !reflect.DeepEqual(owners, binding.OwnerPodUIDs) {
			return false
		}
	case receiptKind:
		if !*instance.Spec.Stop || instance.Status.Phase != "Stopped" || len(owners) != 0 {
			return false
		}
	default:
		return false
	}
	latest, err := h.deps.Clients.CoordinationV1().Leases(h.config.ReleaseNamespace).Get(ctx, name, meta.GetOptions{})
	return err == nil && reflect.DeepEqual(latest, lease)
}

func eligibleNodeName(nodes []storage.NFSEligibleNode, binding storage.NFSTerminalBinding) (string, bool) {
	name := ""
	for _, node := range nodes {
		matchesPublic := node.PublicID == binding.NodePublicID
		matchesUID := node.UID == binding.NodeUID
		if matchesPublic != matchesUID {
			return "", false
		}
		if !matchesPublic {
			continue
		}
		if name != "" || node.Name == "" || node.IdentityLabelValue != binding.NodePublicID {
			return "", false
		}
		name = node.Name
	}
	return name, name != ""
}

func (h *Handler) currentInstance(ctx context.Context, namespace, uid string) (*worker.Instance, bool) {
	list, err := h.deps.Clients.WorkerV1alpha1().Instances(namespace).List(ctx, meta.ListOptions{})
	if err != nil {
		return nil, false
	}
	var match *worker.Instance
	for i := range list.Items {
		item := &list.Items[i]
		if string(item.UID) != uid {
			continue
		}
		if match != nil {
			return nil, false
		}
		match = item
	}
	if match == nil || match.Namespace != namespace || match.Name == "" || match.ResourceVersion == "" || match.DeletionTimestamp != nil {
		return nil, false
	}
	current, err := h.deps.Clients.WorkerV1alpha1().Instances(namespace).Get(ctx, match.Name, meta.GetOptions{})
	return current, err == nil && current != nil && current.UID == match.UID && current.ResourceVersion != "" &&
		current.DeletionTimestamp == nil
}

func (h *Handler) ownerPods(ctx context.Context, namespace, instanceName, instanceUID string) ([]string, bool) {
	list, err := h.deps.Clients.CoreV1().Pods(namespace).List(ctx, meta.ListOptions{})
	if err != nil {
		return nil, false
	}
	result := make([]string, 0)
	for i := range list.Items {
		pod := &list.Items[i]
		if pod.Namespace != namespace || pod.Name == "" || pod.UID == "" || pod.ResourceVersion == "" {
			return nil, false
		}
		controllers := make([]meta.OwnerReference, 0, 1)
		matchedUID := false
		for _, owner := range pod.OwnerReferences {
			if owner.Controller != nil && *owner.Controller {
				controllers = append(controllers, owner)
			}
			matchedUID = matchedUID || string(owner.UID) == instanceUID
		}
		if !matchedUID && pod.Name != instanceName {
			continue
		}
		if len(controllers) != 1 || string(controllers[0].UID) != instanceUID || controllers[0].APIVersion != "worker.gpustack.ai/v1alpha1" ||
			controllers[0].Kind != "Instance" || controllers[0].Name != instanceName {
			return nil, false
		}
		result = append(result, string(pod.UID))
	}
	sort.Strings(result)
	return result, true
}
