// Package placementread joins the v1-only projection without reading that same
// aggregated API recursively. Missing authenticated Backend adapters fail shut.
package placementread

import (
	"context"
	"errors"
	"reflect"
	"time"

	apiequality "k8s.io/apimachinery/pkg/api/equality"
	meta "k8s.io/apimachinery/pkg/apis/meta/v1"

	storage "gpustack.ai/gpustack/api/storageintent/v1alpha1"
	worker "gpustack.ai/gpustack/api/worker/v1"
	workercore "gpustack.ai/gpustack/api/worker/v1alpha1"
	"gpustack.ai/gpustack/pkg/kubeclients/kubernetes"
	"gpustack.ai/gpustack/pkg/storageintent/placementadmission"
	"gpustack.ai/gpustack/pkg/storageintent/placementname"
)

var ErrUnavailable = errors.New("durably bound current Instance placement unavailable")

// CurrentInstanceBinding is returned only by the server-bound Backend reader
// after an immutable durable UID binding, current DB relationship, desired
// storage and raw v1alpha1 double-read agree. It is not a caller capability.
// A recreated same-name UID never remaps this binding. Cluster stays server-side.
type CurrentInstanceBinding struct {
	InstancePublicID      string `json:"instancePublicID"`
	RelationshipPublicID  string `json:"relationshipPublicID"`
	Namespace             string `json:"namespace"`
	Name                  string `json:"name"`
	UID                   string `json:"uid"`
	ResourceVersion       string `json:"resourceVersion"`
	ReservationState      string `json:"reservationState"`
	PublicationGeneration int64  `json:"publicationGeneration"`
}

type BackendReader interface {
	placementadmission.PublicationReader
	ReadInstance(context.Context, string) (*CurrentInstanceBinding, error)
	ResolveInstance(context.Context, string, string, string) (*CurrentInstanceBinding, error)
}

type Reader struct {
	clients   kubernetes.Interface
	backend   BackendReader
	namespace string
}
type Current struct {
	Binding   CurrentInstanceBinding
	Instance  *workercore.Instance
	Snapshot  *storage.NFSPlacementSnapshot
	Placement *worker.InstanceStoragePlacement
}

func NewReader(clients kubernetes.Interface, backend BackendReader, releaseNamespace string) (*Reader, error) {
	if clients == nil || backend == nil || releaseNamespace == "" {
		return nil, ErrUnavailable
	}
	return &Reader{clients, backend, releaseNamespace}, nil
}

func (r *Reader) Resolve(ctx context.Context, namespace, name, uid string) (*Current, error) {
	if r == nil || namespace == "" || name == "" || uid == "" {
		return nil, ErrUnavailable
	}
	b, err := r.backend.ResolveInstance(ctx, namespace, name, uid)
	if err != nil || b == nil || b.Namespace != namespace || b.Name != name || b.UID != uid {
		return nil, ErrUnavailable
	}
	return r.read(ctx, b)
}

func (r *Reader) Read(ctx context.Context, id string) (*Current, error) {
	if r == nil || id == "" {
		return nil, ErrUnavailable
	}
	b, err := r.backend.ReadInstance(ctx, id)
	if err != nil || b == nil || b.InstancePublicID != id {
		return nil, ErrUnavailable
	}
	return r.read(ctx, b)
}

func (r *Reader) read(ctx context.Context, b *CurrentInstanceBinding) (*Current, error) {
	if b.InstancePublicID == "" || b.RelationshipPublicID == "" || b.Namespace == "" || b.Name == "" || b.UID == "" ||
		b.ResourceVersion == "" || b.ReservationState != "current" || b.PublicationGeneration < 1 {
		return nil, ErrUnavailable
	}
	ctx, cancel := context.WithTimeout(ctx, 4*time.Second)
	defer cancel()
	instances := r.clients.WorkerV1alpha1().Instances(b.Namespace)
	raw, err := instances.Get(ctx, b.Name, meta.GetOptions{})
	if err != nil || !boundRaw(b, raw) {
		return nil, ErrUnavailable
	}
	p, err := r.backend.ReadPublication(ctx, b.InstancePublicID)
	if err != nil || p.ReservationState != "current" || p.PublicationGeneration != b.PublicationGeneration ||
		p.RelationshipPublicID != b.RelationshipPublicID {
		return nil, ErrUnavailable
	}
	name, err := placementname.CanonicalName(b.InstancePublicID)
	if err != nil {
		return nil, ErrUnavailable
	}
	snapshots := r.clients.StorageIntentV1alpha1().NFSPlacementSnapshots(r.namespace)
	snapshot, err := snapshots.Get(ctx, name, meta.GetOptions{})
	if err != nil || snapshot == nil || snapshot.Name != name || snapshot.Namespace != r.namespace || snapshot.UID == "" ||
		snapshot.ResourceVersion == "" || snapshot.DeletionTimestamp != nil ||
		placementadmission.ValidateActiveReadback(ctx, r.clients, p, snapshot.Spec) != nil || snapshot.Spec.PodBinding.Namespace != b.Namespace {
		return nil, ErrUnavailable
	}
	last, err := instances.Get(ctx, b.Name, meta.GetOptions{})
	if err != nil || !boundRaw(b, last) || !reflect.DeepEqual(raw.Spec, last.Spec) {
		return nil, ErrUnavailable
	}
	lastSnapshot, err := snapshots.Get(ctx, name, meta.GetOptions{})
	if err != nil || lastSnapshot == nil || lastSnapshot.UID != snapshot.UID || lastSnapshot.ResourceVersion != snapshot.ResourceVersion ||
		lastSnapshot.DeletionTimestamp != nil || !reflect.DeepEqual(lastSnapshot.Spec, snapshot.Spec) {
		return nil, ErrUnavailable
	}
	return &Current{*b, raw, snapshot, Projection(snapshot.Spec)}, nil
}

func boundRaw(b *CurrentInstanceBinding, raw *workercore.Instance) bool {
	return raw != nil && raw.Namespace == b.Namespace && raw.Name == b.Name && string(raw.UID) == b.UID &&
		raw.ResourceVersion == b.ResourceVersion && raw.DeletionTimestamp == nil && raw.Spec.Volume.Persistent != nil
}

// Projection is mechanical only; callers must validate the complete read first.
func Projection(s storage.NFSPlacementSnapshotSpec) *worker.InstanceStoragePlacement {
	if s.Phase != "Active" || s.PodBinding == nil || s.PolicyRef == nil || s.ProbeRef == nil || s.EndpointFingerprint == nil {
		return nil
	}
	return &worker.InstanceStoragePlacement{
		ContractVersion: s.ContractVersion, BackendKind: "nfs", PlacementRevision: s.PlacementRevision,
		RelationshipPublicID: s.RelationshipPublicID, PodBinding: *s.PodBinding, PolicyRef: *s.PolicyRef, ProbeRef: *s.ProbeRef,
		EndpointFingerprint: *s.EndpointFingerprint, EligibleNodes: append([]storage.NFSEligibleNode(nil), s.EligibleNodes...),
	}
}

// ReadAggregated is used only by handoff, never by the APIService join itself.
func (r *Reader) ReadAggregated(ctx context.Context, id string) (*Current, error) {
	c, err := r.Read(ctx, id)
	if err != nil {
		return nil, err
	}
	inst, err := r.clients.WorkerV1().Instances(c.Binding.Namespace).Get(ctx, c.Binding.Name, meta.GetOptions{})
	if err != nil || inst == nil || string(inst.UID) != c.Binding.UID || inst.ResourceVersion != c.Binding.ResourceVersion ||
		inst.DeletionTimestamp != nil || !reflect.DeepEqual(inst.Spec.StoragePlacement, c.Placement) {
		return nil, ErrUnavailable
	}
	instanceCopy := inst.DeepCopy()
	instanceCopy.Spec.StoragePlacement = nil
	var raw workercore.Instance
	if worker.Convert_v1_Instance_To_v1alpha1_Instance(instanceCopy, &raw, nil) != nil || !apiequality.Semantic.DeepEqual(raw.Spec, c.Instance.Spec) {
		return nil, ErrUnavailable
	}
	return c, nil
}
