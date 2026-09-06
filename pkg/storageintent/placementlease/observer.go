package placementlease

import (
	"context"
	"math"
	"sync"
	"time"

	coordination "k8s.io/api/coordination/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	meta "k8s.io/apimachinery/pkg/apis/meta/v1"

	"gpustack.ai/gpustack/pkg/kubeclients/kubernetes"
	"gpustack.ai/gpustack/pkg/storageintent/placementadmission"
	"gpustack.ai/gpustack/pkg/storageintent/placementname"
)

type fenceObservation struct {
	previous      *coordination.Lease
	absent        bool
	previousStart time.Time
	session       *publisherSession
	operator      *operatorObservation
}

// DirectFenceObserver proves commit-to-commit bounds using only most-current
// Kubernetes reads and a private monotonic clock. This is NOT the Backend's
// send-to-ack owner session. No request timestamp is accepted from a caller.
// All GETs deliberately use empty resourceVersion, never "0" (any/cache).
type DirectFenceObserver struct {
	clients kubernetes.Interface
	leader  *LeaderObserver
	mu      sync.Mutex
	states  map[string]*fenceObservation
	now     func() time.Time
}

func NewDirectFenceObserver(clients kubernetes.Interface, leader *LeaderObserver) (*DirectFenceObserver, error) {
	if clients == nil || leader == nil {
		return nil, errUnavailable
	}
	return &DirectFenceObserver{clients: clients, leader: leader, states: make(map[string]*fenceObservation), now: time.Now}, nil
}

// Observe serializes direct reads. A failed/slow read, skipped unacked request,
// unexplained mutation, or lost private state removes authority. Subsequent
// observation can recover only by witnessing a new epoch, never importing ack.
func (o *DirectFenceObserver) Observe(ctx context.Context, id string) error {
	name, err := placementname.CanonicalName(id)
	if err != nil {
		return errUnavailable
	}
	o.mu.Lock()
	defer o.mu.Unlock()
	ctx, cancel := context.WithTimeout(ctx, 4*time.Second)
	defer cancel()
	start := o.now()
	l, err := o.clients.CoordinationV1().Leases(o.leader.config.Namespace).Get(ctx, name, meta.GetOptions{})
	end := o.now()
	if apierrors.IsNotFound(err) {
		o.states[id] = &fenceObservation{absent: true, previousStart: start}
		return nil
	}
	if err != nil || l == nil || l.Name != name || l.Namespace != o.leader.config.Namespace || l.UID == "" || l.ResourceVersion == "" ||
		l.DeletionTimestamp != nil || duration(l) != 30*time.Second || end.Sub(start) > 4*time.Second {
		delete(o.states, id)
		return errUnavailable
	}
	state := o.states[id]
	if state == nil {
		o.states[id] = &fenceObservation{previous: l.DeepCopy(), previousStart: start}
		return errUnavailable
	}
	previous, priorStart := state.previous, state.previousStart
	defer func() { state.previous = l.DeepCopy(); state.previousStart = start; state.absent = false }()
	if previous != nil && l.UID == previous.UID && l.ResourceVersion == previous.ResourceVersion {
		if !sameObject(l, previous) {
			state.session = nil
			state.operator = nil
			return errUnavailable
		}
		return nil
	}
	// Request commit occurs strictly after the previous most-current GET was
	// linearized. Its send time is therefore a conservative earlier bound.
	if newObservedRequest(id, state, l) && end.Sub(priorStart) <= 8*time.Second {
		state.operator = nil
		state.session = &publisherSession{
			request: l.DeepCopy(), current: l.DeepCopy(), started: priorStart, renewed: priorStart,
			wall: priorStart.UTC(),
		}
		return nil
	}
	if state.operator != nil {
		current := state.operator
		x := l.DeepCopy()
		x.ResourceVersion = previous.ResourceVersion
		x.Spec.RenewTime = previous.Spec.RenewTime
		if end.Sub(current.renewed) >= 30*time.Second || !sameObject(previous, current.current) ||
			l.Spec.RenewTime == nil || previous.Spec.RenewTime == nil || !l.Spec.RenewTime.After(previous.Spec.RenewTime.Time) ||
			!sameObject(x, previous) {
			state.operator = nil
			return errUnavailable
		}
		current.current = l.DeepCopy()
		current.renewed = priorStart
		return nil
	}
	s := state.session
	if s == nil || previous == nil || l.UID != previous.UID || !sameObject(previous, s.current) || end.Sub(s.renewed) >= 30*time.Second {
		state.session = nil
		return errUnavailable
	}
	if !s.acknowledged.IsZero() && exactHandoff(previous, l, s.ack.OperatorPodUID) {
		state.operator = &operatorObservation{current: l.DeepCopy(), renewed: priorStart, generation: s.ack.TargetPublicationGeneration}
		state.session = nil
		return nil
	}
	if s.acknowledged.IsZero() {
		a, decodeErr := DecodeAcknowledgement(l.Annotations[AckKey])
		x := l.DeepCopy()
		delete(x.Annotations, AckKey)
		x.ResourceVersion = previous.ResourceVersion
		if decodeErr != nil || end.Sub(s.started) > 8*time.Second || !sameObject(x, previous) ||
			previous.ResourceVersion != s.request.ResourceVersion || !matchingAck(s, l, a) {
			state.session = nil
			return errUnavailable
		}
		s.acknowledged = end
		s.ack = a
		s.current = l.DeepCopy()
		return nil
	}
	// A renewal must be the only exact permitted change, committed while the
	// old private lease remains valid. Late observation cannot revive expiry.
	x := l.DeepCopy()
	x.ResourceVersion = previous.ResourceVersion
	x.Spec.RenewTime = previous.Spec.RenewTime
	if l.Spec.RenewTime == nil || previous.Spec.RenewTime == nil || !l.Spec.RenewTime.After(previous.Spec.RenewTime.Time) ||
		!sameObject(x, previous) || priorStart.Before(s.renewed) {
		state.session = nil
		return errUnavailable
	}
	s.current = l.DeepCopy()
	s.renewed = priorStart
	return nil
}

func newObservedRequest(id string, state *fenceObservation, l *coordination.Lease) bool {
	request, err := ParseRequestAnnotations(l.Annotations)
	if err != nil || holder(l) != "backend-publisher/"+id || l.Spec.RenewTime == nil {
		return false
	}
	if state.absent {
		return request.FenceEpoch == 1 && l.Spec.AcquireTime == nil && l.Spec.LeaseTransitions == nil &&
			l.Spec.Strategy == nil && l.Spec.PreferredHolder == nil
	}
	old := state.previous
	if old == nil || old.UID != l.UID || old.ResourceVersion == l.ResourceVersion {
		return false
	}
	oldEpoch, err := epoch(old.Annotations[EpochKey])
	if err != nil || oldEpoch == math.MaxInt64 || request.FenceEpoch != oldEpoch+1 || request.RequestID == old.Annotations[RequestIDKey] {
		return false
	}
	x := l.DeepCopy()
	x.ResourceVersion = old.ResourceVersion
	x.Annotations = old.Annotations
	x.Spec.HolderIdentity = old.Spec.HolderIdentity
	x.Spec.RenewTime = old.Spec.RenewTime
	return sameObject(x, old)
}

// Run observes runtime-selected identities once per second. Selection grants no
// authority; unknown names merely produce baseline reads. No Kubernetes LIST of
// a new GVR, background installation, or automatic process start is performed.
func (o *DirectFenceObserver) Run(ctx context.Context, instances func() []string) error {
	if instances == nil {
		return errUnavailable
	}
	ticker := time.NewTicker(time.Second)
	defer ticker.Stop()
	defer func() { o.mu.Lock(); o.states = make(map[string]*fenceObservation); o.mu.Unlock() }()
	for {
		for _, id := range instances() {
			_ = o.Observe(ctx, id)
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-ticker.C:
		}
	}
}

func (o *DirectFenceObserver) checkAckAdmission(id string, l *coordination.Lease, a Acknowledgement) error {
	o.mu.Lock()
	defer o.mu.Unlock()
	state := o.states[id]
	if state == nil || state.session == nil {
		return errUnavailable
	}
	s := state.session
	if !s.acknowledged.IsZero() || o.now().Sub(s.started) > 8*time.Second || !sameObject(l, s.request) || !matchingAck(s, l, a) {
		return errUnavailable
	}
	return nil
}

func (o *DirectFenceObserver) checkCurrent(id string, l *coordination.Lease) error {
	o.mu.Lock()
	defer o.mu.Unlock()
	state := o.states[id]
	if state == nil || state.session == nil {
		return errUnavailable
	}
	s := state.session
	if s.acknowledged.IsZero() || o.now().Sub(s.renewed) >= 30*time.Second || !sameObject(l, s.current) {
		return errUnavailable
	}
	return nil
}

func (o *DirectFenceObserver) ReadPublisherFence(ctx context.Context, id string) (placementadmission.PublisherFenceReadback, error) {
	var out placementadmission.PublisherFenceReadback
	if err := o.Observe(ctx, id); err != nil {
		return out, err
	}
	_, pod, err := o.leader.Current(ctx)
	if err != nil {
		return out, err
	}
	if err := o.Observe(ctx, id); err != nil {
		return out, err
	}
	o.mu.Lock()
	defer o.mu.Unlock()
	state := o.states[id]
	if state == nil || state.session == nil {
		return out, errUnavailable
	}
	s := state.session
	if s.acknowledged.IsZero() || o.now().Sub(s.renewed) >= 30*time.Second || s.ack.OperatorPodUID != string(pod.UID) {
		return out, errUnavailable
	}
	q := drainTuple(s.ack)
	q.OperatorPodUID = ""
	// Normalize the time projection to the actual carrier renewTime minus its
	// privately proven elapsed duration. This preserves Snapshot's expiry check
	// while deriving every interval from local monotonic observations.
	wall := s.current.Spec.RenewTime.Time.Add(-s.renewed.Sub(s.started)).UTC()
	out = placementadmission.PublisherFenceReadback{
		Lease: s.current.DeepCopy(), Request: q, Acknowledgement: drainTuple(s.ack), LeaderPod: pod,
		CurrentLeaderPodUID: string(pod.UID), RequestAt: wall.Format(time.RFC3339Nano),
		AcknowledgedAt: wall.Add(s.acknowledged.Sub(s.started)).Format(time.RFC3339Nano), Now: wall.Add(o.now().Sub(s.started)).Format(time.RFC3339Nano),
	}
	return out, nil
}

var (
	_ FenceAuthority = (*DirectFenceObserver)(nil)
	_ FenceAuthority = (*Publisher)(nil)
)
