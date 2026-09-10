package placementlease

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"math"
	"reflect"
	"strconv"
	"sync"
	"time"

	coordination "k8s.io/api/coordination/v1"
	apiequality "k8s.io/apimachinery/pkg/api/equality"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	meta "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/utils/ptr"

	"gpustack.ai/gpustack/pkg/kubeclients/kubernetes"
	"gpustack.ai/gpustack/pkg/storageintent/placementadmission"
	"gpustack.ai/gpustack/pkg/storageintent/placementname"
)

type publisherSession struct {
	request                        *coordination.Lease
	current                        *coordination.Lease
	started, renewed, acknowledged time.Time
	wall                           time.Time
	ack                            Acknowledgement
}

// Publisher is the CAS sender and the Snapshot fence reader, not a receipt DTO.
// Private session evidence exists only after its own successful API write. It
// cannot import callers' timestamps or register a supplied acknowledgement.
// Production Python Backend -> Go webhook transport is NOT installed here.
type Publisher struct {
	clients     kubernetes.Interface
	leader      *LeaderObserver
	namespace   string
	writeMu, mu sync.Mutex
	sessions    map[string]*publisherSession
	now         func() time.Time
}

func NewPublisher(clients kubernetes.Interface, leader *LeaderObserver) (*Publisher, error) {
	if clients == nil || leader == nil {
		return nil, errUnavailable
	}
	return &Publisher{
		clients: clients, leader: leader, namespace: leader.config.Namespace,
		sessions: make(map[string]*publisherSession), now: time.Now,
	}, nil
}

func epoch(s string) (int64, error) {
	v, err := strconv.ParseInt(s, 10, 64)
	if err != nil || v <= 0 || strconv.FormatInt(v, 10) != s {
		return 0, errUnavailable
	}
	return v, nil
}

// Begin reissues a new epoch even on process restart. An ambiguous API outcome
// produces no session; the next attempt must reread and advance the epoch again.
// Context lifetime is caller-owned but every call is additionally bounded.
func (p *Publisher) Begin(ctx context.Context, id string, generation int64) error {
	p.writeMu.Lock()
	defer p.writeMu.Unlock()
	name, err := placementname.CanonicalName(id)
	if err != nil || generation <= 0 {
		return errUnavailable
	}
	p.mu.Lock()
	delete(p.sessions, id)
	p.mu.Unlock()
	ctx, cancel := context.WithTimeout(ctx, 4*time.Second)
	defer cancel()
	leases := p.clients.CoordinationV1().Leases(p.namespace)
	old, err := leases.Get(ctx, name, meta.GetOptions{})
	create := apierrors.IsNotFound(err)
	if err != nil && !create {
		return errUnavailable
	}
	var next *coordination.Lease
	var version int64 = 1
	if create {
		next = &coordination.Lease{ObjectMeta: meta.ObjectMeta{Name: name, Namespace: p.namespace}}
	} else {
		if old == nil || old.UID == "" || old.ResourceVersion == "" || old.DeletionTimestamp != nil || duration(old) != 30*time.Second {
			return errUnavailable
		}
		version, err = epoch(old.Annotations[EpochKey])
		if err != nil || version == math.MaxInt64 {
			return errUnavailable
		}
		version++
		next = old.DeepCopy()
	}
	random := make([]byte, 24)
	if _, err = rand.Read(random); err != nil {
		return errUnavailable
	}
	next.Annotations, err = RequestAnnotations(Request{
		FenceEpoch: version, TargetPublicationGeneration: generation, RequestID: hex.EncodeToString(random),
	})
	if err != nil {
		return errUnavailable
	}
	start := p.now()
	wall := start.UTC().Truncate(time.Microsecond)
	next.Spec.HolderIdentity = ptr.To("backend-publisher/" + id)
	next.Spec.LeaseDurationSeconds = ptr.To(int32(30))
	next.Spec.RenewTime = &meta.MicroTime{Time: wall}
	var result *coordination.Lease
	if create {
		result, err = leases.Create(ctx, next, meta.CreateOptions{})
	} else {
		result, err = leases.Update(ctx, next, meta.UpdateOptions{})
	}
	if err != nil || result == nil || result.UID == "" || result.ResourceVersion == "" ||
		(!create && (result.UID != old.UID || result.ResourceVersion == old.ResourceVersion)) ||
		result.Name != name || result.Namespace != p.namespace || !apiequality.Semantic.DeepEqual(result.Spec, next.Spec) ||
		!reflect.DeepEqual(result.Annotations, next.Annotations) || p.now().Sub(start) > 8*time.Second {
		return errUnavailable
	}
	p.mu.Lock()
	p.sessions[id] = &publisherSession{request: result.DeepCopy(), current: result.DeepCopy(), started: start, renewed: start, wall: wall}
	p.mu.Unlock()
	return nil
}

func matchingAck(s *publisherSession, l *coordination.Lease, a Acknowledgement) bool {
	r, err := selectedRequest(s.request.Annotations)
	return err == nil && l.UID == s.request.UID && holder(l) == holder(s.request) && a.LeaseUID == string(l.UID) &&
		a.RequestResourceVersion == s.request.ResourceVersion && a.BackendHolderIdentity == holder(l) && a.FenceEpoch == r.FenceEpoch &&
		a.RequestID == r.RequestID && a.TargetPublicationGeneration == r.TargetPublicationGeneration
}

func (p *Publisher) checkAckAdmission(id string, l *coordination.Lease, a Acknowledgement) error {
	p.mu.Lock()
	defer p.mu.Unlock()
	s := p.sessions[id]
	if s == nil || p.now().Sub(s.started) > 8*time.Second || !s.acknowledged.IsZero() || l.ResourceVersion != s.request.ResourceVersion ||
		!sameObject(l, s.request) || !matchingAck(s, l, a) {
		return errUnavailable
	}
	return nil
}

func (p *Publisher) checkCurrent(id string, l *coordination.Lease) error {
	p.mu.Lock()
	defer p.mu.Unlock()
	s := p.sessions[id]
	if s == nil || s.acknowledged.IsZero() || p.now().Sub(s.renewed) >= 30*time.Second || !sameObject(l, s.current) {
		return errUnavailable
	}
	return nil
}

func drainTuple(a Acknowledgement) placementadmission.DrainTuple {
	return placementadmission.DrainTuple{
		LeaseUID: a.LeaseUID, RequestResourceVersion: a.RequestResourceVersion, BackendHolderIdentity: a.BackendHolderIdentity,
		FenceEpoch: a.FenceEpoch, TargetGeneration: a.TargetPublicationGeneration, RequestID: a.RequestID, OperatorPodUID: a.OperatorPodUID,
	}
}

// ReadPublisherFence first observes an ack by a direct read completed within
// eight seconds of request send. Commit must precede that read completion. This
// is a conservative upper bound, NOT an API-server clock claim. Later reads
// preserve the original ack receipt and compare exact current UID/RV and leader.
func (p *Publisher) ReadPublisherFence(ctx context.Context, id string) (placementadmission.PublisherFenceReadback, error) {
	var out placementadmission.PublisherFenceReadback
	p.mu.Lock()
	s := p.sessions[id]
	p.mu.Unlock()
	if s == nil {
		return out, errUnavailable
	}
	ctx, cancel := context.WithTimeout(ctx, 4*time.Second)
	defer cancel()
	lease, err := p.clients.CoordinationV1().Leases(p.namespace).Get(ctx, s.request.Name, meta.GetOptions{})
	if err != nil || lease == nil {
		return out, errUnavailable
	}
	a, err := DecodeAcknowledgement(lease.Annotations[AckKey])
	if err != nil {
		return out, errUnavailable
	}
	_, pod, err := p.leader.Current(ctx)
	if err != nil || string(pod.UID) != a.OperatorPodUID {
		return out, errUnavailable
	}
	last, err := p.clients.CoordinationV1().Leases(p.namespace).Get(ctx, s.request.Name, meta.GetOptions{})
	if err != nil || last == nil || !sameObject(last, lease) {
		return out, errUnavailable
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.sessions[id] != s || p.now().Sub(s.renewed) >= 30*time.Second || !matchingAck(s, lease, a) || duration(lease) != 30*time.Second {
		return out, errUnavailable
	}
	if s.acknowledged.IsZero() {
		x := lease.DeepCopy()
		delete(x.Annotations, AckKey)
		x.ResourceVersion = s.request.ResourceVersion
		if p.now().Sub(s.started) > 8*time.Second || lease.ResourceVersion == s.request.ResourceVersion || !sameObject(x, s.request) {
			return out, errUnavailable
		}
		s.acknowledged = p.now()
		s.ack = a
		s.current = lease.DeepCopy()
	} else if a != s.ack || !sameObject(lease, s.current) {
		return out, errUnavailable
	}
	request := drainTuple(a)
	request.OperatorPodUID = ""
	out = placementadmission.PublisherFenceReadback{
		Lease: lease, Request: request, Acknowledgement: drainTuple(a), LeaderPod: pod, CurrentLeaderPodUID: string(pod.UID),
		RequestAt: s.wall.Format(time.RFC3339Nano), AcknowledgedAt: s.wall.Add(s.acknowledged.Sub(s.started)).Format(time.RFC3339Nano),
		Now: s.wall.Add(p.now().Sub(s.started)).Format(time.RFC3339Nano),
	}
	return out, nil
}

// Renew must start by ten seconds from the prior send, after the first ack.
// No mutex needed by admission is held across the actual API request.
func (p *Publisher) Renew(ctx context.Context, id string) error {
	p.writeMu.Lock()
	defer p.writeMu.Unlock()
	if _, err := p.ReadPublisherFence(ctx, id); err != nil {
		return err
	}
	p.mu.Lock()
	s := p.sessions[id]
	start := p.now()
	if s == nil || start.Sub(s.renewed) > 10*time.Second {
		p.mu.Unlock()
		return errUnavailable
	}
	next := s.current.DeepCopy()
	next.Spec.RenewTime = &meta.MicroTime{Time: s.wall.Add(start.Sub(s.started)).Truncate(time.Microsecond)}
	p.mu.Unlock()
	ctx, cancel := context.WithTimeout(ctx, 4*time.Second)
	defer cancel()
	result, err := p.clients.CoordinationV1().Leases(p.namespace).Update(ctx, next, meta.UpdateOptions{})
	p.mu.Lock()
	defer p.mu.Unlock()
	if err != nil || result == nil || p.sessions[id] != s || p.now().Sub(start) >= 30*time.Second {
		delete(p.sessions, id)
		return errUnavailable
	}
	x := result.DeepCopy()
	x.ResourceVersion = next.ResourceVersion
	if result.ResourceVersion == next.ResourceVersion || !sameObject(x, next) {
		delete(p.sessions, id)
		return errUnavailable
	}
	s.current = result.DeepCopy()
	s.renewed = start
	return nil
}
