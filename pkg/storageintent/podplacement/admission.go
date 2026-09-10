package podplacement

import (
	"context"
	"encoding/json"
	"strings"
	"time"

	admissionv1 "k8s.io/api/admission/v1"
	core "k8s.io/api/core/v1"
	meta "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/webhook/admission"
)

// Handler is inert until explicitly registered with authenticated API-server
// transport, failurePolicy Fail and CREATE/UPDATE (including subresources).
type Handler struct{ runtime *Runtime }

func NewHandler(enabled bool, r *Runtime) (*Handler, error) {
	if !enabled {
		return nil, nil
	}
	if r == nil {
		return nil, errUnavailable
	}
	return &Handler{r}, nil
}

func (h *Handler) Handle(ctx context.Context, r admission.Request) admission.Response {
	deny := func() admission.Response {
		return admission.Denied("Pod storage placement or immutable fence unavailable")
	}
	if h == nil || r.Kind.Group != "" || r.Kind.Version != "v1" || r.Kind.Kind != "Pod" || r.Resource.Group != "" ||
		r.Resource.Version != "v1" || r.Resource.Resource != "pods" || r.Namespace == "" {
		return deny()
	}
	if (r.RequestKind != nil && *r.RequestKind != r.Kind) || (r.RequestResource != nil && *r.RequestResource != r.Resource) ||
		r.RequestSubResource != r.SubResource {
		return deny()
	}
	if r.Operation != admissionv1.Create && r.Operation != admissionv1.Update {
		return deny()
	}
	var p, old core.Pod
	if json.Unmarshal(r.Object.Raw, &p) != nil || p.Namespace != r.Namespace || p.Name != r.Name {
		return deny()
	}
	ctx, cancel := context.WithTimeout(ctx, 4*time.Second)
	defer cancel()
	if r.Operation == admissionv1.Update {
		if json.Unmarshal(r.OldObject.Raw, &old) != nil || old.Name != p.Name || old.Namespace != p.Namespace {
			return deny()
		}
		_, _, owned := instanceOwner(&old)
		_, _, nextOwned := instanceOwner(&p)
		if (claimsInstance(&old) && !owned) || (claimsInstance(&p) && !nextOwned) {
			return deny()
		}
		if owned != nextOwned {
			return deny()
		}
		if !owned && !hasFence(old.Annotations) && !hasFence(p.Annotations) {
			return admission.Allowed("outside Instance fence scope")
		}
		if owned && !hasFence(old.Annotations) && !hasFence(p.Annotations) {
			name, uid, _ := instanceOwner(&old)
			nextName, nextUID, _ := instanceOwner(&p)
			if nextName != name || nextUID != uid {
				return deny()
			}
			raw, err := h.runtime.clients.WorkerV1alpha1().Instances(old.Namespace).Get(ctx, name, meta.GetOptions{})
			if err != nil || raw == nil || string(raw.UID) != uid {
				return deny()
			}
			nfs, err := h.runtime.RequiresNFS(ctx, raw)
			if err == nil && !nfs {
				return admission.Allowed("non-NFS Instance update")
			}
		}
		if !immutablePod(&old, &p) {
			return deny()
		}
		// Binding subresource is handled by the scheduler API, not a Pod UPDATE.
		// Status must preserve spec; all ordinary PATCH/UPDATE nodeName changes
		// are forbidden here. Existing bound Pods keep their existing nodeName.
		if old.Spec.NodeName != p.Spec.NodeName {
			return deny()
		}
		if r.SubResource != "" && r.SubResource != "status" {
			return deny()
		}
		return admission.Allowed("admitted Pod storage and fence remain immutable")
	}
	if r.SubResource != "" {
		return deny()
	}
	name, uid, owned := instanceOwner(&p)
	if claimsInstance(&p) && !owned {
		return deny()
	}
	if !owned {
		if hasFence(p.Annotations) {
			return deny()
		}
		return admission.Allowed("outside Instance fence scope")
	}
	raw, err := h.runtime.clients.WorkerV1alpha1().Instances(p.Namespace).Get(ctx, name, meta.GetOptions{})
	if err != nil || raw == nil || string(raw.UID) != uid {
		return deny()
	}
	nfs, err := h.runtime.RequiresNFS(ctx, raw)
	if err != nil {
		return deny()
	}
	if !nfs {
		if hasFence(p.Annotations) {
			return deny()
		}
		return admission.Allowed("non-NFS Instance")
	}
	c, err := h.runtime.reader.Resolve(ctx, p.Namespace, name, uid)
	if err != nil || validatePod(&p, c) != nil {
		return deny()
	}
	callerUID, err := h.runtime.fence.AuthorizePodCreator(ctx, r.UserInfo)
	if err != nil {
		return deny()
	}
	f, err := h.runtime.fence.ReadOperatorFence(ctx, c.Binding.InstancePublicID)
	if err != nil || string(f.LeaderPod.UID) != callerUID || f.PublicationGeneration != c.Binding.PublicationGeneration {
		return deny()
	}
	want := Fence{
		string(c.Snapshot.UID), c.Snapshot.ResourceVersion, c.Binding.PublicationGeneration, c.Snapshot.Spec.PlacementRevision,
		string(f.Lease.UID), f.Lease.ResourceVersion, *f.Lease.Spec.HolderIdentity,
	}
	got, err := DecodeFence(p.Annotations)
	if err != nil || got != want {
		return deny()
	}
	return admission.Allowed("current Instance, snapshot, leader, Lease and complete Pod storage verified")
}

func hasFence(a map[string]string) bool {
	for _, k := range []string{SnapshotUIDKey, SnapshotRVKey, GenerationKey, RevisionKey, LeaseUIDKey, LeaseRVKey, HolderKey} {
		if _, ok := a[k]; ok {
			return true
		}
	}
	return false
}

func claimsInstance(p *core.Pod) bool {
	for _, o := range p.OwnerReferences {
		if o.Kind == "Instance" && strings.HasPrefix(o.APIVersion, "worker.gpustack.ai/") {
			return true
		}
	}
	return false
}
