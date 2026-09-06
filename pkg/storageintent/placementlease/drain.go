package placementlease

import (
	"context"
	"time"

	meta "k8s.io/apimachinery/pkg/apis/meta/v1"

	"gpustack.ai/gpustack/pkg/kubeclients/kubernetes"
	"gpustack.ai/gpustack/pkg/storageintent/placementname"
)

// PodRequestDrainer must stop dequeueing for this immutable instance, then wait
// for EVERY real in-flight Pod API request to finish before returning nil. It
// remains stopped on success, failure, timeout or lost leadership. Resumption
// belongs to the separately fenced handoff path, never this acknowledgement.
// A test drainer is not evidence that the existing controller is wired through
// this interface; absent real controller integration leaves runtime disabled.
type PodRequestDrainer interface {
	StopAndDrain(context.Context, string) error
}

// OperatorAcknowledger uses trusted Downward API identity and the operator's
// own Pod-bound client. It does not obtain, exchange, or mint credentials.
type OperatorAcknowledger struct {
	clients         kubernetes.Interface
	leader          *LeaderObserver
	fence           *DirectFenceObserver
	podName, podUID string
	drainer         PodRequestDrainer
}

func NewOperatorAcknowledger(clients kubernetes.Interface, leader *LeaderObserver, fence *DirectFenceObserver,
	podName, podUID string, drainer PodRequestDrainer,
) (*OperatorAcknowledger, error) {
	if clients == nil || leader == nil || fence == nil || podName == "" || podUID == "" || drainer == nil {
		return nil, errUnavailable
	}
	return &OperatorAcknowledger{clients, leader, fence, podName, podUID, drainer}, nil
}

// Acknowledge retains the exact unacked request RV across drain. A renewal,
// takeover, new epoch, restart, leader change or incomplete drain invalidates the
// operation. There is no retry with a newer RV or caller-supplied ack tuple.
func (a *OperatorAcknowledger) Acknowledge(ctx context.Context, id string) error {
	name, err := placementname.CanonicalName(id)
	if err != nil {
		return errUnavailable
	}
	ctx, cancel := context.WithTimeout(ctx, 8*time.Second)
	defer cancel()
	leader, pod, err := a.leader.Current(ctx)
	if err != nil || pod.Name != a.podName || string(pod.UID) != a.podUID {
		return errUnavailable
	}
	leases := a.clients.CoordinationV1().Leases(a.leader.config.Namespace)
	request, err := leases.Get(ctx, name, meta.GetOptions{})
	if err != nil || request == nil || request.UID == "" || request.ResourceVersion == "" || holder(request) != "backend-publisher/"+id ||
		duration(request) != 30*time.Second || request.DeletionTimestamp != nil {
		return errUnavailable
	}
	q, err := ParseRequestAnnotations(request.Annotations)
	if err != nil {
		return errUnavailable
	}
	tuple := Acknowledgement{
		holder(request), q.FenceEpoch, string(request.UID), a.podUID,
		q.RequestID, request.ResourceVersion, q.TargetPublicationGeneration,
	}
	// A restarted operator has no private pre-request observation. It must
	// witness a new epoch; an existing unacked request cannot be adopted.
	if a.fence.checkAckAdmission(id, request, tuple) != nil {
		return errUnavailable
	}
	if err := a.drainer.StopAndDrain(ctx, id); err != nil {
		return errUnavailable
	}
	currentLeader, currentPod, err := a.leader.Current(ctx)
	if err != nil || currentLeader.UID != leader.UID || holder(currentLeader) != holder(leader) || currentPod.UID != pod.UID {
		return errUnavailable
	}
	current, err := leases.Get(ctx, name, meta.GetOptions{})
	if err != nil || current == nil || !sameObject(current, request) || ctx.Err() != nil {
		return errUnavailable
	}
	if a.fence.checkAckAdmission(id, request, tuple) != nil {
		return errUnavailable
	}
	ack, err := EncodeAcknowledgement(tuple)
	if err != nil {
		return errUnavailable
	}
	next := request.DeepCopy()
	next.Annotations[AckKey] = ack
	result, err := leases.Update(ctx, next, meta.UpdateOptions{})
	if err != nil || result == nil || result.ResourceVersion == request.ResourceVersion {
		return errUnavailable
	}
	x := result.DeepCopy()
	x.ResourceVersion = request.ResourceVersion
	if !sameObject(x, next) {
		return errUnavailable
	}
	return nil
}
