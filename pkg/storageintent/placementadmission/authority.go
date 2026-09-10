package placementadmission

import (
	"context"
	"encoding/json"
	"reflect"
	"strconv"
	"time"

	meta "k8s.io/apimachinery/pkg/apis/meta/v1"

	storage "gpustack.ai/gpustack/api/storageintent/v1alpha1"
	"gpustack.ai/gpustack/pkg/kubeclients/kubernetes"
	"gpustack.ai/gpustack/pkg/storageintent/placementname"
)

// ValidateActiveReadback reuses the admission contract for actual read paths.
// No candidate shape is authority: Backend current proof and direct Probe/Node
// identity are mandatory. It does not validate a publisher or operator Lease.
func ValidateActiveReadback(ctx context.Context,
	clients kubernetes.Interface,
	state PublicationReadback,
	spec storage.NFSPlacementSnapshotSpec,
) error {
	if clients == nil || spec.Phase != "Active" || !matchesPublication(state, spec, false) {
		return errWire
	}
	h := Handler{deps: Dependencies{Clients: clients}}
	if !h.matchesCurrentTargets(ctx, spec, state.Effective) {
		return errWire
	}
	return nil
}

func matchesPublication(state PublicationReadback, spec storage.NFSPlacementSnapshotSpec, deleting bool) bool {
	if state.InstancePublicID != spec.InstancePublicID || state.RelationshipPublicID != spec.RelationshipPublicID ||
		state.PublicationGeneration < 1 {
		return false
	}
	if state.Committed != nil {
		raw, err := json.Marshal(state.Committed.Spec)
		body, parseErr := strictJSON(raw)
		_, shapeErr := decodeSpec(body)
		if err != nil || parseErr != nil || shapeErr != nil {
			return false
		}
	}
	terminal := state.ReservationState == "aborted" || state.ReservationState == "terminal"
	if !terminal && state.ReservationState != "reserved" && state.ReservationState != "current" {
		return false
	}
	if deleting {
		return terminal && state.Pending == nil && state.Committed != nil && state.Committed.Spec.Phase == "Terminal" &&
			state.Committed.Spec.InstancePublicID == spec.InstancePublicID && state.Committed.Spec.RelationshipPublicID == spec.RelationshipPublicID &&
			state.Committed.Spec.PublicationGeneration == state.PublicationGeneration && state.PublicationGeneration >= spec.PublicationGeneration &&
			state.Committed.Spec.PlacementRevision >= spec.PlacementRevision && validText(state.Committed.CandidateDigest)
	}
	if state.PublicationGeneration != spec.PublicationGeneration {
		return false
	}
	switch spec.Phase {
	case "Pending":
		p := state.Pending
		if terminal || p == nil || spec.CandidatePlacementRevision == nil || spec.CandidateDigest == nil ||
			p.PriorRevision != spec.PlacementRevision || p.CandidateRevision != *spec.CandidatePlacementRevision ||
			p.CandidateDigest != *spec.CandidateDigest {
			return false
		}
		if p.PriorRevision == 0 {
			return state.Committed == nil && p.PriorDigest == "" && state.ReservationState == "reserved"
		}
		return state.Committed != nil && state.Committed.Spec.Phase == "Active" && state.Committed.Spec.InstancePublicID == spec.InstancePublicID &&
			state.Committed.Spec.RelationshipPublicID == spec.RelationshipPublicID && state.Committed.Spec.PlacementRevision == p.PriorRevision &&
			state.Committed.Spec.PublicationGeneration < state.PublicationGeneration && validText(p.PriorDigest) &&
			state.Committed.CandidateDigest == p.PriorDigest
	case "Active":
		return !terminal && state.Pending == nil && state.Committed != nil && validText(state.Committed.CandidateDigest) &&
			reflect.DeepEqual(state.Committed.Spec, spec) && matchesEffective(spec, state.Effective)
	case "Terminal":
		return terminal && state.Pending == nil && state.Committed != nil && validText(state.Committed.CandidateDigest) &&
			spec.PlacementRevision > 0 && reflect.DeepEqual(state.Committed.Spec, spec)
	default:
		return false
	}
}

func matchesEffective(spec storage.NFSPlacementSnapshotSpec, effective *EffectiveReadback) bool {
	if effective == nil || !validText(effective.ClusterPublicID) || spec.PodBinding == nil || spec.PolicyRef == nil || spec.ProbeRef == nil ||
		spec.EndpointFingerprint == nil || effective.PodBinding != *spec.PodBinding || effective.PolicyRef != *spec.PolicyRef ||
		effective.ProbeRef != *spec.ProbeRef || effective.EndpointFingerprint != *spec.EndpointFingerprint ||
		!reflect.DeepEqual(effective.EligibleNodes, spec.EligibleNodes) {
		return false
	}
	now, ok := parseInstant(effective.Now)
	if !ok {
		return false
	}
	for _, node := range spec.EligibleNodes {
		at, atOK := parseInstant(node.ProofObservedAt)
		expiry, expiryOK := parseInstant(node.ProofExpiresAt)
		if !atOK || !expiryOK || at.compare(now) > 0 || expiry.compare(now) <= 0 {
			return false
		}
	}
	return true
}

func (h *Handler) matchesFence(f PublisherFenceReadback, instance string, generation int64) bool {
	name, err := placementname.CanonicalName(instance)
	l := f.Lease
	if err != nil || l == nil || l.Name != name || l.Namespace != h.config.ReleaseNamespace || l.UID == "" || l.ResourceVersion == "" ||
		l.DeletionTimestamp != nil || l.Spec.HolderIdentity == nil || *l.Spec.HolderIdentity != "backend-publisher/"+instance ||
		l.Spec.LeaseDurationSeconds == nil || *l.Spec.LeaseDurationSeconds != 30 || l.Spec.RenewTime == nil {
		return false
	}
	q := f.Request
	if q.LeaseUID != string(l.UID) || !validText(q.RequestResourceVersion) || q.RequestResourceVersion == l.ResourceVersion ||
		q.BackendHolderIdentity != *l.Spec.HolderIdentity ||
		q.FenceEpoch < 1 || l.Annotations["storage.gpustack.ai/fence-epoch"] != strconv.FormatInt(q.FenceEpoch, 10) ||
		q.TargetGeneration != generation || !validText(q.RequestID) || q.OperatorPodUID != "" {
		return false
	}
	pod := f.LeaderPod
	if pod == nil || pod.Namespace != h.config.ReleaseNamespace || pod.Name == "" || pod.UID == "" || pod.DeletionTimestamp != nil ||
		string(pod.UID) != f.CurrentLeaderPodUID || pod.Spec.ServiceAccountName != h.config.OperatorServiceAccount.Name {
		return false
	}
	expected := q
	expected.OperatorPodUID = f.CurrentLeaderPodUID
	if f.Acknowledgement != expected {
		return false
	}
	now, nowOK := parseInstant(f.Now)
	requested, reqOK := parseInstant(f.RequestAt)
	ack, ackOK := parseInstant(f.AcknowledgedAt)
	renew, renewOK := parseInstant(l.Spec.RenewTime.UTC().Format(time.RFC3339Nano))
	return nowOK && reqOK && ackOK && renewOK && within(requested, ack, 8) && ack.compare(now) <= 0 && renew.compare(now) <= 0 &&
		now.compare(instant{renew.second + 30, renew.fraction}) < 0
}

func (h *Handler) matchesCurrentTargets(ctx context.Context, spec storage.NFSPlacementSnapshotSpec, effective *EffectiveReadback) bool {
	probe, err := h.deps.Clients.StorageIntentV1alpha1().NFSReachabilityProbes().Get(ctx, spec.ProbeRef.Name, meta.GetOptions{})
	if err != nil || probe == nil || probe.DeletionTimestamp != nil || probe.Namespace != "" || probe.Name != spec.ProbeRef.Name ||
		string(probe.UID) != spec.ProbeRef.UID || probe.Generation != spec.ProbeRef.Generation || probe.Spec.ContractVersion != 1 ||
		probe.Spec.PolicyRef != *spec.PolicyRef || probe.Spec.ClusterPublicID != effective.ClusterPublicID ||
		probe.Spec.EndpointFingerprint != *spec.EndpointFingerprint || probe.Spec.IntervalSeconds != 60 || probe.Spec.TimeoutSeconds != 10 ||
		probe.Spec.MaxOutstandingIntervals != 10 {
		return false
	}
	targets := make(map[string]storage.NFSProbeTarget, len(probe.Spec.Targets))
	previous := ""
	for _, target := range probe.Spec.Targets {
		if !validText(target.NodePublicID) || target.NodePublicID <= previous || target.IdentityLabelValue != target.NodePublicID ||
			!validText(target.NodeName) || !validText(target.NodeUID) {
			return false
		}
		targets[target.NodePublicID] = target
		previous = target.NodePublicID
	}
	for _, eligible := range spec.EligibleNodes {
		target, ok := targets[eligible.PublicID]
		if !ok || target.NodeName != eligible.Name || target.NodeUID != eligible.UID || target.IdentityLabelValue != eligible.IdentityLabelValue {
			return false
		}
		node, err := h.deps.Clients.CoreV1().Nodes().Get(ctx, eligible.Name, meta.GetOptions{})
		if err != nil || node == nil || node.Name != eligible.Name || string(node.UID) != eligible.UID || node.DeletionTimestamp != nil ||
			node.Labels[identityLabel] != eligible.PublicID {
			return false
		}
	}
	return true
}
