package placementlease

import (
	"context"
	"encoding/json"
	"math"
	"reflect"
	"strings"
	"time"

	admissionv1 "k8s.io/api/admission/v1"
	coordination "k8s.io/api/coordination/v1"
	apiequality "k8s.io/apimachinery/pkg/api/equality"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	meta "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/webhook/admission"

	"gpustack.ai/gpustack/pkg/kubeclients/kubernetes"
	"gpustack.ai/gpustack/pkg/storageintent/placementadmission"
	"gpustack.ai/gpustack/pkg/storageintent/placementname"
	"gpustack.ai/gpustack/pkg/storageintent/placementread"
)

// Config is inert by default. No webhook registration or installation occurs.
// Its authenticated API-server transport must retain Pod-bound UserInfo extras.
type Config struct {
	Enabled                    bool
	Namespace, BackendUsername string
}
type Dependencies struct {
	Clients   kubernetes.Interface
	Leader    *LeaderObserver
	Backend   placementadmission.PublicationReader
	Publisher FenceAuthority
	Instances *placementread.Reader
	Operator  *DirectFenceObserver
}

// FenceAuthority is sealed to actual private session/observation implementations
// in this package. A caller-supplied readback DTO cannot implement these methods.
type FenceAuthority interface {
	placementadmission.PublisherFenceReader
	checkAckAdmission(string, *coordination.Lease, Acknowledgement) error
	checkCurrent(string, *coordination.Lease) error
}
type Handler struct {
	config Config
	deps   Dependencies
}

func NewHandler(c Config, d Dependencies) (*Handler, error) {
	if !c.Enabled {
		return nil, nil
	}
	if c.Namespace == "" || !strings.HasPrefix(c.BackendUsername, "system:serviceaccount:") || d.Leader == nil ||
		c.Namespace != d.Leader.config.Namespace || c.BackendUsername == "system:serviceaccount:"+c.Namespace+":"+d.Leader.config.OperatorServiceAccount {
		return nil, errUnavailable
	}
	return &Handler{c, d}, nil
}

func (h *Handler) Handle(ctx context.Context, r admission.Request) admission.Response {
	deny := func() admission.Response {
		return admission.Denied("placement Lease authority unavailable or mutation forbidden")
	}
	if h == nil || h.deps.Clients == nil || r.Namespace != h.config.Namespace || r.SubResource != "" || r.RequestSubResource != "" ||
		r.Resource.Group != "coordination.k8s.io" || r.Resource.Version != "v1" || r.Resource.Resource != "leases" ||
		r.Kind.Group != "coordination.k8s.io" || r.Kind.Version != "v1" || r.Kind.Kind != "Lease" {
		return deny()
	}
	if (r.RequestKind != nil && *r.RequestKind != r.Kind) || (r.RequestResource != nil && *r.RequestResource != r.Resource) {
		return deny()
	}
	ctx, cancel := context.WithTimeout(ctx, 4*time.Second)
	defer cancel()
	var next, old coordination.Lease
	if r.Operation != admissionv1.Delete && (json.Unmarshal(r.Object.Raw, &next) != nil || next.Namespace != r.Namespace || next.Name != r.Name ||
		next.GenerateName != "" || next.DeletionTimestamp != nil || len(next.OwnerReferences) != 0 || len(next.Finalizers) != 0) {
		return deny()
	}
	if r.Operation != admissionv1.Create {
		if json.Unmarshal(r.OldObject.Raw, &old) != nil || old.Name != r.Name || old.Namespace != r.Namespace ||
			old.UID == "" || old.ResourceVersion == "" {
			return deny()
		}
		current, err := h.deps.Clients.CoordinationV1().Leases(r.Namespace).Get(ctx, r.Name, meta.GetOptions{})
		if err != nil || current == nil || !sameObject(current, &old) {
			return deny()
		}
		if r.Operation == admissionv1.Update && (next.UID != old.UID || next.ResourceVersion != old.ResourceVersion || !sameMetadata(&next, &old)) {
			return deny()
		}
		if r.Operation == admissionv1.Delete {
			var options meta.DeleteOptions
			if json.Unmarshal(r.Options.Raw, &options) != nil || options.Preconditions == nil ||
				options.Preconditions.UID == nil || options.Preconditions.ResourceVersion == nil ||
				*options.Preconditions.UID != old.UID || *options.Preconditions.ResourceVersion != old.ResourceVersion {
				return deny()
			}
		}
	} else if r.Name != h.deps.Leader.config.Name {
		_, err := h.deps.Clients.CoordinationV1().Leases(r.Namespace).Get(ctx, r.Name, meta.GetOptions{})
		if !apierrors.IsNotFound(err) {
			return deny()
		}
	}
	var err error
	if r.Name == h.deps.Leader.config.Name {
		err = h.leaderMutation(ctx, r, &old, &next)
	} else {
		err = h.placementMutation(ctx, r, &old, &next)
	}
	if err != nil {
		return deny()
	}
	return admission.Allowed("exact Lease ownership and current fence verified")
}

func sameObject(a, b *coordination.Lease) bool {
	x, y := a.DeepCopy(), b.DeepCopy()
	x.TypeMeta = meta.TypeMeta{}
	y.TypeMeta = meta.TypeMeta{}
	x.ManagedFields = nil
	y.ManagedFields = nil
	// Kubernetes MicroTime.UnmarshalJSON uses Local(); compare API instants,
	// not Go's private location pointers or monotonic clock representation.
	return apiequality.Semantic.DeepEqual(x, y)
}

func sameMetadata(a, b *coordination.Lease) bool {
	x, y := a.DeepCopy(), b.DeepCopy()
	x.Spec = coordination.LeaseSpec{}
	y.Spec = coordination.LeaseSpec{}
	// Protected annotation changes are checked by each exact action below.
	x.Annotations = nil
	y.Annotations = nil
	return sameObject(x, y)
}

func transitions(l *coordination.Lease) int32 {
	if l.Spec.LeaseTransitions == nil {
		return 0
	}
	return *l.Spec.LeaseTransitions
}

func (h *Handler) leaderMutation(ctx context.Context, r admission.Request, old, next *coordination.Lease) error {
	p, err := h.deps.Leader.boundPod(ctx, r.UserInfo)
	if err != nil {
		return err
	}
	if r.Operation != admissionv1.Create && r.Operation != admissionv1.Update {
		return errUnavailable
	}
	if next.Spec.Strategy != nil || next.Spec.PreferredHolder != nil || next.Spec.RenewTime == nil || next.Spec.AcquireTime == nil ||
		next.Spec.LeaseTransitions == nil || !reflect.DeepEqual(next.Annotations, old.Annotations) {
		return errUnavailable
	}
	uid := string(p.UID)
	if r.Operation == admissionv1.Create {
		if holder(next) != uid || duration(next) != h.deps.Leader.config.Duration || transitions(next) != 0 {
			return errUnavailable
		}
		return nil
	}
	if holder(old) == uid {
		// Native client-go release is an empty holder with duration=1, fresh
		// acquire/renew time and unchanged transitions. It is not a new grant.
		if holder(next) == "" && duration(next) == time.Second && transitions(next) == transitions(old) {
			return nil
		}
		if holder(next) != uid || duration(next) != h.deps.Leader.config.Duration || transitions(next) != transitions(old) ||
			!apiequality.Semantic.DeepEqual(next.Spec.AcquireTime, old.Spec.AcquireTime) {
			return errUnavailable
		}
		return nil
	}
	if holder(next) != uid || duration(next) != h.deps.Leader.config.Duration ||
		transitions(old) == math.MaxInt32 || transitions(next) != transitions(old)+1 {
		return errUnavailable
	}
	if holder(old) != "" && !h.deps.Leader.permitsTakeover(old) {
		return errUnavailable
	}
	return nil
}

func instanceID(l *coordination.Lease) string {
	if strings.HasPrefix(holder(l), "backend-publisher/") {
		return strings.TrimPrefix(holder(l), "backend-publisher/")
	}
	return ""
}

func (h *Handler) placementMutation(ctx context.Context, r admission.Request, old, next *coordination.Lease) error {
	id := instanceID(next)
	if r.Operation == admissionv1.Delete {
		id = instanceID(old)
	}
	if id == "" {
		id = instanceID(old)
	}
	// Operator-held carriers have no request tuple. Resolve only from a direct
	// snapshot, not an extra identity supplied by the caller.
	if id == "" {
		s, err := h.deps.Clients.StorageIntentV1alpha1().NFSPlacementSnapshots(r.Namespace).Get(ctx, r.Name, meta.GetOptions{})
		if err != nil || s == nil {
			return errUnavailable
		}
		id = s.Spec.InstancePublicID
	}
	name, err := placementname.CanonicalName(id)
	if err != nil || name != r.Name {
		return errUnavailable
	}
	if r.UserInfo.Username == h.config.BackendUsername {
		return h.backendMutation(ctx, r, id, old, next)
	}
	p, err := h.deps.Leader.boundPod(ctx, r.UserInfo)
	if err != nil || r.Operation != admissionv1.Update {
		return errUnavailable
	}
	_, leader, err := h.deps.Leader.Current(ctx)
	if err != nil || leader.UID != p.UID {
		return errUnavailable
	}
	if duration(next) != 30*time.Second || holder(old) != holder(next) {
		return errUnavailable
	}
	if holder(old) == "operator/"+string(p.UID) {
		x := next.DeepCopy()
		x.Spec.RenewTime = old.Spec.RenewTime
		if next.Spec.RenewTime == nil || reflect.DeepEqual(next.Spec.RenewTime, old.Spec.RenewTime) || !sameObject(x, old) {
			return errUnavailable
		}
		if h.deps.Operator == nil {
			return errUnavailable
		}
		return h.deps.Operator.checkOperatorCurrent(id, old)
	}
	if instanceID(old) != id || h.deps.Publisher == nil || old.Annotations[AckKey] != "" || next.Annotations[AckKey] == "" {
		return errUnavailable
	}
	x := next.DeepCopy()
	delete(x.Annotations, AckKey)
	if !sameObject(x, old) {
		return errUnavailable
	}
	a, err := DecodeAcknowledgement(next.Annotations[AckKey])
	if err != nil || a.OperatorPodUID != string(p.UID) {
		return errUnavailable
	}
	return h.deps.Publisher.checkAckAdmission(id, old, a)
}

func (h *Handler) backendMutation(ctx context.Context, r admission.Request, id string, old, next *coordination.Lease) error {
	if h.deps.Backend == nil {
		return errUnavailable
	}
	// The in-process production observer must witness absence/the prior epoch
	// before this admitted write can commit. That gives the later ack observer a
	// private monotonic baseline; the mutation itself still needs every check
	// below and this selection grants no authority.
	if observer, ok := h.deps.Publisher.(*DirectFenceObserver); ok {
		_ = observer.Observe(ctx, id)
	}
	publication, err := h.deps.Backend.ReadPublication(ctx, id)
	if err != nil || publication.InstancePublicID != id || publication.PublicationGeneration <= 0 {
		return errUnavailable
	}
	if r.Operation == admissionv1.Delete {
		if publication.ReservationState != "terminal" || publication.Committed == nil || publication.Committed.Spec.Phase != "Terminal" ||
			instanceID(old) != id || h.deps.Publisher == nil || h.deps.Publisher.checkCurrent(id, old) != nil {
			return errUnavailable
		}
		_, err := h.deps.Clients.StorageIntentV1alpha1().NFSPlacementSnapshots(r.Namespace).Get(ctx, r.Name, meta.GetOptions{})
		if !apierrors.IsNotFound(err) {
			return errUnavailable
		}
		return nil
	}
	if r.Operation != admissionv1.Create && r.Operation != admissionv1.Update {
		return errUnavailable
	}
	if duration(next) != 30*time.Second || next.Spec.RenewTime == nil {
		return errUnavailable
	}
	if holder(next) != "backend-publisher/"+id {
		if r.Operation != admissionv1.Update || h.deps.Instances == nil || h.deps.Publisher == nil ||
			h.deps.Publisher.checkCurrent(id, old) != nil || publication.ReservationState != "current" {
			return errUnavailable
		}
		f, err := h.deps.Publisher.ReadPublisherFence(ctx, id)
		if err != nil || !sameObject(f.Lease, old) || !exactHandoff(old, next, f.CurrentLeaderPodUID) {
			return errUnavailable
		}
		current, err := h.deps.Instances.ReadAggregated(ctx, id)
		if err != nil || current.Binding.PublicationGeneration != publication.PublicationGeneration ||
			current.Snapshot.Spec.PublicationGeneration != f.Request.TargetGeneration {
			return errUnavailable
		}
		return h.deps.Publisher.checkCurrent(id, old)
	}
	request, err := selectedRequest(next.Annotations)
	if err != nil || request.TargetPublicationGeneration != publication.PublicationGeneration {
		return errUnavailable
	}
	if r.Operation == admissionv1.Create {
		if request.FenceEpoch != 1 || len(next.Annotations) != 3 || next.Spec.Strategy != nil || next.Spec.PreferredHolder != nil ||
			next.Spec.AcquireTime != nil || next.Spec.LeaseTransitions != nil {
			return errUnavailable
		}
		return nil
	}
	if reflect.DeepEqual(next.Annotations, old.Annotations) {
		x := next.DeepCopy()
		x.Spec.RenewTime = old.Spec.RenewTime
		if !sameObject(x, old) || h.deps.Publisher == nil || old.Spec.RenewTime == nil ||
			!next.Spec.RenewTime.After(old.Spec.RenewTime.Time) {
			return errUnavailable
		}
		return h.deps.Publisher.checkCurrent(id, old)
	}
	oldEpoch, err := epoch(old.Annotations[EpochKey])
	if err != nil || oldEpoch == math.MaxInt64 || request.FenceEpoch != oldEpoch+1 ||
		request.RequestID == old.Annotations[RequestIDKey] || len(next.Annotations) != 3 {
		return errUnavailable
	}
	x := next.DeepCopy()
	x.Annotations = old.Annotations
	x.Spec.HolderIdentity = old.Spec.HolderIdentity
	x.Spec.RenewTime = old.Spec.RenewTime
	if !sameObject(x, old) {
		return errUnavailable
	}
	return nil
}
