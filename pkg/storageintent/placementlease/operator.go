package placementlease

import (
	"context"
	"math"
	"strconv"
	"time"

	authentication "k8s.io/api/authentication/v1"
	coordination "k8s.io/api/coordination/v1"
	core "k8s.io/api/core/v1"
	meta "k8s.io/apimachinery/pkg/apis/meta/v1"
)

type operatorObservation struct {
	current    *coordination.Lease
	renewed    time.Time
	generation int64
}

func exactHandoff(old, next *coordination.Lease, podUID string) bool {
	if old == nil || next == nil || podUID == "" || holder(next) != "operator/"+podUID || old.UID != next.UID || duration(next) != 30*time.Second ||
		next.Spec.RenewTime == nil || len(next.Annotations) != 1 {
		return false
	}
	e, err := epoch(old.Annotations[EpochKey])
	if err != nil || e == math.MaxInt64 || next.Annotations[EpochKey] != strconv.FormatInt(e+1, 10) {
		return false
	}
	x := next.DeepCopy()
	x.ResourceVersion = old.ResourceVersion
	x.Spec.HolderIdentity = old.Spec.HolderIdentity
	x.Spec.RenewTime = old.Spec.RenewTime
	x.Annotations = old.Annotations
	return sameObject(x, old)
}

// OperatorFence is a read-only result of a privately observed ack→handoff
// lineage and current leader/direct Pod readbacks, never a public constructor.
type OperatorFence struct {
	Lease                 *coordination.Lease
	LeaderPod             *core.Pod
	PublicationGeneration int64
}

func (o *DirectFenceObserver) Namespace() string { return o.leader.config.Namespace }

// AuthorizePodCreator reads the actual Pod-bound credential identity and the
// current enforced leader, not a username alone or a requested annotation.
func (o *DirectFenceObserver) AuthorizePodCreator(ctx context.Context, user authentication.UserInfo) (string, error) {
	p, err := o.leader.boundPod(ctx, user)
	if err != nil {
		return "", errUnavailable
	}
	_, leader, err := o.leader.Current(ctx)
	if err != nil || leader.UID != p.UID {
		return "", errUnavailable
	}
	return string(p.UID), nil
}

func (o *DirectFenceObserver) ReadOperatorFence(ctx context.Context, id string) (OperatorFence, error) {
	var out OperatorFence
	if o == nil || o.Observe(ctx, id) != nil {
		return out, errUnavailable
	}
	_, pod, err := o.leader.Current(ctx)
	if err != nil {
		return out, errUnavailable
	}
	if o.Observe(ctx, id) != nil {
		return out, errUnavailable
	}
	o.mu.Lock()
	defer o.mu.Unlock()
	s := o.states[id]
	if s == nil || s.operator == nil || o.now().Sub(s.operator.renewed) >= 10*time.Second ||
		holder(s.operator.current) != "operator/"+string(pod.UID) {
		return out, errUnavailable
	}
	return OperatorFence{s.operator.current.DeepCopy(), pod, s.operator.generation}, nil
}

func (o *DirectFenceObserver) checkOperatorCurrent(id string, l *coordination.Lease) error {
	o.mu.Lock()
	defer o.mu.Unlock()
	s := o.states[id]
	if s == nil || s.operator == nil || o.now().Sub(s.operator.renewed) >= 10*time.Second || !sameObject(l, s.operator.current) {
		return errUnavailable
	}
	return nil
}

// RenewOperator uses the operator's existing Pod-bound client and exact RV CAS.
// No cold-start lease adoption or timestamp supplied by a caller is possible.
func (o *DirectFenceObserver) RenewOperator(ctx context.Context, id, podUID string) error {
	f, err := o.ReadOperatorFence(ctx, id)
	if err != nil || string(f.LeaderPod.UID) != podUID {
		return errUnavailable
	}
	next := f.Lease.DeepCopy()
	now := meta.NewMicroTime(o.now().UTC().Truncate(time.Microsecond))
	next.Spec.RenewTime = &now
	result, err := o.clients.CoordinationV1().Leases(next.Namespace).Update(ctx, next, meta.UpdateOptions{})
	if err != nil || result == nil || result.ResourceVersion == next.ResourceVersion {
		o.invalidate(id)
		return errUnavailable
	}
	// The private observer, not this API result, establishes the new bound.
	if o.Observe(ctx, id) != nil {
		return errUnavailable
	}
	return nil
}

func (o *DirectFenceObserver) invalidate(id string) { o.mu.Lock(); delete(o.states, id); o.mu.Unlock() }
