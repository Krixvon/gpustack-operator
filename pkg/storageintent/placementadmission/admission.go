package placementadmission

import (
	"context"
	"encoding/json"
	"reflect"
	"time"

	admissionv1 "k8s.io/api/admission/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	meta "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/webhook/admission"

	storage "gpustack.ai/gpustack/api/storageintent/v1alpha1"
	"gpustack.ai/gpustack/pkg/storageintent/placementname"
)

const (
	snapshotKind     = "NFSPlacementSnapshot"
	snapshotResource = "nfsplacementsnapshots"
	identityLabel    = "storage.gpustack.ai/node-public-id"
)

// Handle trusts AdmissionRequest identity only over an authenticated
// API-server-only transport. The inert HTTP wrapper does not provide it.
func (h *Handler) Handle(ctx context.Context, req admission.Request) admission.Response {
	deny := admission.Denied("placement carrier rejected")
	if h == nil || !h.config.Enabled || !h.matches(req) || req.UserInfo.Username != h.config.BackendServiceAccount.username() {
		return deny
	}
	if req.Operation != admissionv1.Create && req.Operation != admissionv1.Update && req.Operation != admissionv1.Delete {
		return deny
	}
	if h.deps.Clients == nil || h.deps.Backend == nil || h.deps.Fence == nil {
		return admission.Denied("placement authority unavailable")
	}
	ctx, cancel := context.WithTimeout(ctx, 4*time.Second)
	defer cancel()
	var old *storage.NFSPlacementSnapshot
	if req.Operation != admissionv1.Create {
		var err error
		old, err = decodeObject(req.OldObject.Raw, req.Name, req.Namespace)
		if err != nil || old.UID == "" || old.ResourceVersion == "" {
			return deny
		}
	}
	obj := old
	if req.Operation != admissionv1.Delete {
		var err error
		obj, err = decodeObject(req.Object.Raw, req.Name, req.Namespace)
		if err != nil {
			return deny
		}
		if old != nil && (obj.UID != old.UID || obj.ResourceVersion != old.ResourceVersion || !transition(old.Spec, obj.Spec)) {
			return deny
		}
		if old == nil && obj.Spec.Phase != "Pending" {
			return deny
		}
	}
	client := h.deps.Clients.StorageIntentV1alpha1().NFSPlacementSnapshots(req.Namespace)
	current, err := client.Get(ctx, req.Name, meta.GetOptions{})
	if req.Operation == admissionv1.Create {
		if !apierrors.IsNotFound(err) {
			return deny
		}
	} else if err != nil || current == nil || current.UID != old.UID || current.ResourceVersion != old.ResourceVersion ||
		!reflect.DeepEqual(current.Spec, old.Spec) {
		return deny
	}
	state, err := h.deps.Backend.ReadPublication(ctx, obj.Spec.InstancePublicID)
	if err != nil || !matchesPublication(state, obj.Spec, req.Operation == admissionv1.Delete) {
		return deny
	}
	fence, err := h.deps.Fence.ReadPublisherFence(ctx, obj.Spec.InstancePublicID)
	if err != nil || !h.matchesFence(fence, obj.Spec.InstancePublicID, state.PublicationGeneration) {
		return deny
	}
	// Independently match the concrete current Lease to the adapter's lineage
	// readback; an arbitrary tuple detached from its raw carrier cannot pass.
	lease, err := h.deps.Clients.CoordinationV1().Leases(req.Namespace).Get(ctx, req.Name, meta.GetOptions{})
	if err != nil || !reflect.DeepEqual(lease, fence.Lease) {
		return deny
	}
	leaderPod, err := h.deps.Clients.CoreV1().Pods(h.config.ReleaseNamespace).Get(ctx, fence.LeaderPod.Name, meta.GetOptions{})
	if err != nil || !reflect.DeepEqual(leaderPod, fence.LeaderPod) {
		return deny
	}
	if req.Operation != admissionv1.Delete && obj.Spec.Phase == "Active" && !h.matchesCurrentTargets(ctx, obj.Spec, state.Effective) {
		return deny
	}
	// Re-read the Lease after other authority lookups. These reads still are not
	// an atomic API/DB transaction or a substitute for the publisher holding it.
	latest, err := h.deps.Clients.CoordinationV1().Leases(req.Namespace).Get(ctx, req.Name, meta.GetOptions{})
	if err != nil || !reflect.DeepEqual(latest, fence.Lease) || ctx.Err() != nil {
		return deny
	}
	return admission.Allowed("Backend carrier validated; Pod admission remains required")
}

func (h *Handler) matches(req admission.Request) bool {
	kind := meta.GroupVersionKind{Group: storage.GroupName, Version: "v1alpha1", Kind: snapshotKind}
	resource := meta.GroupVersionResource{Group: storage.GroupName, Version: "v1alpha1", Resource: snapshotResource}
	return req.Namespace == h.config.ReleaseNamespace && req.Name != "" && req.Kind == kind && req.Resource == resource &&
		req.SubResource == "" && req.RequestSubResource == "" &&
		(req.RequestKind == nil || *req.RequestKind == kind) && (req.RequestResource == nil || *req.RequestResource == resource)
}

func decodeObject(raw []byte, name, namespace string) (*storage.NFSPlacementSnapshot, error) {
	body, err := strictJSON(raw)
	if err != nil {
		return nil, errWire
	}
	obj, ok := exactShape(body, "apiVersion", "kind", "metadata", "spec")
	if !ok || obj["apiVersion"] != storage.GroupVersion.String() || obj["kind"] != snapshotKind {
		return nil, errWire
	}
	metadata, ok := obj["metadata"].(map[string]any)
	if !ok || metadata["name"] != name || metadata["namespace"] != namespace {
		return nil, errWire
	}
	for _, key := range []string{"finalizers", "ownerReferences"} {
		if value := metadata[key]; value != nil {
			entries, ok := value.([]any)
			if !ok || len(entries) != 0 {
				return nil, errWire
			}
		}
	}
	if metadata["deletionTimestamp"] != nil || metadata["deletionGracePeriodSeconds"] != nil {
		return nil, errWire
	}
	spec, err := decodeSpec(obj["spec"])
	if err != nil {
		return nil, err
	}
	canonical, err := placementname.CanonicalName(spec.InstancePublicID)
	if err != nil || canonical != name {
		return nil, errWire
	}
	var typed storage.NFSPlacementSnapshot
	encoded, err := json.Marshal(body)
	if err != nil || json.Unmarshal(encoded, &typed) != nil {
		return nil, errWire
	}
	typed.Spec = spec
	return &typed, nil
}

func transition(old, next storage.NFSPlacementSnapshotSpec) bool {
	if old.ContractVersion != next.ContractVersion || old.InstancePublicID != next.InstancePublicID ||
		old.RelationshipPublicID != next.RelationshipPublicID || next.PublicationGeneration < old.PublicationGeneration ||
		next.PlacementRevision < old.PlacementRevision {
		return false
	}
	if reflect.DeepEqual(old, next) {
		return true
	} // exact idempotent replay still requires current DB/fence
	switch old.Phase {
	case "Terminal":
		return false
	case "Active":
		return next.Phase == "Pending" && next.PublicationGeneration > old.PublicationGeneration && next.PlacementRevision == old.PlacementRevision
	case "Pending":
		if next.Phase == "Pending" {
			return next.PublicationGeneration > old.PublicationGeneration
		}
		if next.Phase == "Terminal" && (old.CandidatePlacementRevision == nil || next.PlacementRevision < *old.CandidatePlacementRevision) {
			return false
		}
		return next.PublicationGeneration == old.PublicationGeneration && (next.Phase == "Active" || next.Phase == "Terminal")
	default:
		return false
	}
}
