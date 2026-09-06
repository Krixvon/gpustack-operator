package placementadmission

import (
	"context"
	"encoding/json"
	"errors"
	"reflect"
	"testing"
	"time"

	admissionv1 "k8s.io/api/admission/v1"
	authentication "k8s.io/api/authentication/v1"
	coordination "k8s.io/api/coordination/v1"
	core "k8s.io/api/core/v1"
	meta "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	clienttesting "k8s.io/client-go/testing"
	"k8s.io/utils/ptr"
	"sigs.k8s.io/controller-runtime/pkg/webhook/admission"

	storage "gpustack.ai/gpustack/api/storageintent/v1alpha1"
	"gpustack.ai/gpustack/pkg/kubeclients/kubernetes/fake"
	"gpustack.ai/gpustack/pkg/storageintent/placementname"
)

type publicationFunc func(context.Context, string) (PublicationReadback, error)

func (f publicationFunc) ReadPublication(ctx context.Context, id string) (PublicationReadback, error) {
	return f(ctx, id)
}

type fenceFunc func(context.Context, string) (PublisherFenceReadback, error)

func (f fenceFunc) ReadPublisherFence(ctx context.Context, id string) (PublisherFenceReadback, error) {
	return f(ctx, id)
}

func mustJSON(t *testing.T, value any) []byte {
	t.Helper()
	b, err := json.Marshal(value)
	if err != nil {
		t.Fatal(err)
	}
	return b
}

func asMap(t *testing.T, raw []byte) map[string]any {
	t.Helper()
	var m map[string]any
	if err := json.Unmarshal(raw, &m); err != nil {
		t.Fatal(err)
	}
	return m
}

func testSpec(phase string, generation, revision int64) storage.NFSPlacementSnapshotSpec {
	s := storage.NFSPlacementSnapshotSpec{
		ContractVersion: 1, InstancePublicID: "instance-a", RelationshipPublicID: "relationship-a",
		PublicationGeneration: generation, PlacementRevision: revision, Phase: phase,
	}
	switch phase {
	case "Pending":
		s.CandidatePlacementRevision = ptr.To(revision + 1)
		s.CandidateDigest = ptr.To("candidate-digest")
	case "Active":
		s.PodBinding = &storage.NFSPodBinding{Namespace: "workload-a", ServiceAccountName: "workload-sa", SchedulerName: "default-scheduler", StorageBindingDigest: "storage-digest"}
		s.PolicyRef = &storage.NFSPolicyReference{PublicID: "policy-a", Revision: 1}
		s.ProbeRef = &storage.NFSProbeReference{Name: "probe-a", UID: "probe-uid", Generation: 2}
		s.EndpointFingerprint = ptr.To("endpoint-fingerprint")
		s.EligibleNodes = []storage.NFSEligibleNode{{
			PublicID: "node-public-a", Name: "node-a", UID: "node-uid", IdentityLabelValue: "node-public-a",
			ProofObservedAt: "2026-09-06T12:00:00Z", ProofExpiresAt: "2026-09-06T12:05:00Z",
		}}
	}
	return s
}

func fixture(t *testing.T, phase string) (*Handler, *fake.Clientset, admission.Request, *PublicationReadback, *PublisherFenceReadback) {
	t.Helper()
	config := Config{Enabled: true, ReleaseNamespace: "release-a", BackendServiceAccount: ServiceAccount{"backend-a", "publisher"}, OperatorServiceAccount: ServiceAccount{"release-a", "operator"}}
	name, err := placementname.CanonicalName("instance-a")
	if err != nil {
		t.Fatal(err)
	}
	obj := &storage.NFSPlacementSnapshot{
		TypeMeta:   meta.TypeMeta{APIVersion: storage.GroupVersion.String(), Kind: snapshotKind},
		ObjectMeta: meta.ObjectMeta{Name: name, Namespace: "release-a", UID: "snapshot-uid", ResourceVersion: "1"}, Spec: testSpec(phase, 1, 1),
	}
	var old *storage.NFSPlacementSnapshot
	state := &PublicationReadback{InstancePublicID: "instance-a", RelationshipPublicID: "relationship-a", ReservationState: "reserved", PublicationGeneration: 1}
	operation := admissionv1.Update
	switch phase {
	case "Pending":
		obj.Spec = testSpec("Pending", 1, 0)
		obj.ResourceVersion = ""
		operation = admissionv1.Create
		state.Pending = &PendingRecord{PriorRevision: 0, CandidateRevision: 1, CandidateDigest: "candidate-digest"}
	case "Active":
		old = obj.DeepCopy()
		old.Spec = testSpec("Pending", 1, 0)
		state.Committed = &CommittedRecord{Spec: obj.Spec, CandidateDigest: "candidate-digest"}
		state.Effective = &EffectiveReadback{
			Now: "2026-09-06T12:00:04Z", ClusterPublicID: "cluster-a", PodBinding: *obj.Spec.PodBinding,
			PolicyRef: *obj.Spec.PolicyRef, ProbeRef: *obj.Spec.ProbeRef, EndpointFingerprint: *obj.Spec.EndpointFingerprint, EligibleNodes: append([]storage.NFSEligibleNode(nil), obj.Spec.EligibleNodes...),
		}
	case "Terminal", "Delete":
		obj.Spec = testSpec("Terminal", 2, 2)
		old = obj.DeepCopy()
		old.Spec = testSpec("Pending", 2, 1)
		state.PublicationGeneration = 2
		state.ReservationState = "terminal"
		state.Committed = &CommittedRecord{Spec: obj.Spec, CandidateDigest: "terminal-digest"}
		if phase == "Delete" {
			operation = admissionv1.Delete
			old.Spec = testSpec("Active", 1, 1)
		}
	}
	renew := meta.NewMicroTime(time.Date(2026, 9, 6, 12, 0, 3, 0, time.UTC))
	lease := &coordination.Lease{
		ObjectMeta: meta.ObjectMeta{Name: name, Namespace: "release-a", UID: "lease-uid", ResourceVersion: "2", Annotations: map[string]string{"storage.gpustack.ai/fence-epoch": "5"}},
		Spec:       coordination.LeaseSpec{HolderIdentity: ptr.To("backend-publisher/instance-a"), LeaseDurationSeconds: ptr.To(int32(30)), RenewTime: &renew},
	}
	leader := &core.Pod{ObjectMeta: meta.ObjectMeta{Name: "operator-1", Namespace: "release-a", UID: "operator-uid"}, Spec: core.PodSpec{ServiceAccountName: "operator"}}
	q := DrainTuple{LeaseUID: "lease-uid", RequestResourceVersion: "1", BackendHolderIdentity: "backend-publisher/instance-a", FenceEpoch: 5, TargetGeneration: state.PublicationGeneration, RequestID: "random-request"}
	ack := q
	ack.OperatorPodUID = "operator-uid"
	f := &PublisherFenceReadback{Lease: lease, Request: q, Acknowledgement: ack, LeaderPod: leader, CurrentLeaderPodUID: "operator-uid", RequestAt: "2026-09-06T12:00:00Z", AcknowledgedAt: "2026-09-06T12:00:02Z", Now: "2026-09-06T12:00:04Z"}
	objects := []runtime.Object{
		lease, leader,
		&core.Node{ObjectMeta: meta.ObjectMeta{Name: "node-a", UID: "node-uid", Labels: map[string]string{identityLabel: "node-public-a"}}},
		&storage.NFSReachabilityProbe{ObjectMeta: meta.ObjectMeta{Name: "probe-a", UID: "probe-uid", Generation: 2}, Spec: storage.NFSReachabilityProbeSpec{
			ContractVersion: 1, PolicyRef: storage.NFSPolicyReference{PublicID: "policy-a", Revision: 1}, ClusterPublicID: "cluster-a", EndpointFingerprint: "endpoint-fingerprint",
			IntervalSeconds: 60, TimeoutSeconds: 10, MaxOutstandingIntervals: 10, Targets: []storage.NFSProbeTarget{{NodePublicID: "node-public-a", NodeName: "node-a", NodeUID: "node-uid", IdentityLabelValue: "node-public-a"}},
		}},
	}
	if old != nil {
		objects = append(objects, old)
	}
	clients := fake.NewSimpleClientset(objects...)
	h, err := NewHandler(config, Dependencies{
		Clients: clients,
		Backend: publicationFunc(func(ctx context.Context, id string) (PublicationReadback, error) {
			if id != "instance-a" || ctx.Err() != nil {
				return PublicationReadback{}, errors.New("unavailable")
			}
			return *state, nil
		}),
		Fence: fenceFunc(func(ctx context.Context, id string) (PublisherFenceReadback, error) {
			if id != "instance-a" || ctx.Err() != nil {
				return PublisherFenceReadback{}, errors.New("unavailable")
			}
			return *f, nil
		}),
	})
	if err != nil {
		t.Fatal(err)
	}
	req := admission.Request{AdmissionRequest: admissionv1.AdmissionRequest{
		Operation: operation, Name: name, Namespace: "release-a",
		Kind: meta.GroupVersionKind{Group: storage.GroupName, Version: "v1alpha1", Kind: snapshotKind}, Resource: meta.GroupVersionResource{Group: storage.GroupName, Version: "v1alpha1", Resource: snapshotResource},
		UserInfo: authentication.UserInfo{Username: config.BackendServiceAccount.username()}, Object: runtime.RawExtension{Raw: mustJSON(t, obj)},
	}}
	if old != nil {
		req.OldObject.Raw = mustJSON(t, old)
	}
	if operation == admissionv1.Delete {
		req.Object.Raw = nil
	}
	return h, clients, req, state, f
}

func TestPhasePublicationAndTerminalOrphanCleanup(t *testing.T) {
	for _, phase := range []string{"Pending", "Active", "Terminal", "Delete"} {
		t.Run(phase, func(t *testing.T) {
			h, clients, req, _, _ := fixture(t, phase)
			if response := h.Handle(context.Background(), req); !response.Allowed {
				t.Fatalf("valid protocol denied: %v", response.Result)
			}
			for _, action := range clients.Actions() {
				if action.GetVerb() != "get" {
					t.Fatal("admission mutated state")
				}
				if get, ok := action.(clienttesting.GetActionImpl); ok && get.GetGetOptions().ResourceVersion != "" {
					t.Fatal("non-current read")
				}
			}
		})
	}
}

func TestIdentityRoutingAndMissingSourcesFailClosed(t *testing.T) {
	for _, variant := range []string{"tenant", "operator", "admin", "namespace", "status", "kind", "version", "converted", "connect", "no-backend", "no-fence", "no-clients", "backend-error", "fence-error", "canceled"} {
		t.Run(variant, func(t *testing.T) {
			h, _, req, _, _ := fixture(t, "Active")
			ctx := context.Background()
			switch variant {
			case "tenant", "admin":
				req.UserInfo.Username = variant
			case "operator":
				req.UserInfo.Username = h.config.OperatorServiceAccount.username()
			case "namespace":
				req.Namespace = "wrong"
			case "status":
				req.SubResource = "status"
			case "kind":
				req.Kind.Kind = "Other"
			case "version":
				req.Resource.Version = "v2"
			case "converted":
				req.RequestKind = &meta.GroupVersionKind{Kind: "Other"}
			case "connect":
				req.Operation = admissionv1.Connect
			case "no-backend":
				h.deps.Backend = nil
			case "no-fence":
				h.deps.Fence = nil
			case "no-clients":
				h.deps.Clients = nil
			case "backend-error":
				h.deps.Backend = publicationFunc(func(context.Context, string) (PublicationReadback, error) {
					return PublicationReadback{}, errors.New("secret")
				})
			case "fence-error":
				h.deps.Fence = fenceFunc(func(context.Context, string) (PublisherFenceReadback, error) {
					return PublisherFenceReadback{}, errors.New("secret")
				})
			case "canceled":
				var cancel context.CancelFunc
				ctx, cancel = context.WithCancel(ctx)
				cancel()
			}
			if h.Handle(ctx, req).Allowed {
				t.Fatal("unavailable/unauthorized accepted")
			}
		})
	}
}

func TestBackendFactsCannotBeReplacedByShape(t *testing.T) {
	for _, variant := range []string{"terminal", "missing-effective", "expired", "future-proof", "wrong-pod-digest", "wrong-policy", "wrong-probe", "wrong-nodes", "row-digest-missing", "row-generation", "pending-still-set", "reservation-missing"} {
		t.Run(variant, func(t *testing.T) {
			h, _, req, state, _ := fixture(t, "Active")
			switch variant {
			case "terminal":
				state.ReservationState = "terminal"
			case "missing-effective":
				state.Effective = nil
			case "expired":
				state.Effective.Now = "2026-09-06T12:05:00Z"
			case "future-proof":
				state.Effective.Now = "2026-09-06T11:59:59.999999999999999Z"
			case "wrong-pod-digest":
				state.Effective.PodBinding.StorageBindingDigest = "different"
			case "wrong-policy":
				state.Effective.PolicyRef.Revision++
			case "wrong-probe":
				state.Effective.ProbeRef.Generation++
			case "wrong-nodes":
				state.Effective.EligibleNodes = nil
			case "row-digest-missing":
				state.Committed.CandidateDigest = ""
			case "row-generation":
				state.PublicationGeneration++
			case "pending-still-set":
				state.Pending = &PendingRecord{}
			case "reservation-missing":
				state.ReservationState = ""
			}
			if h.Handle(context.Background(), req).Allowed {
				t.Fatal("structural payload became authority")
			}
		})
	}
}

func TestFenceTupleLeaderExpiryAndCAS(t *testing.T) {
	for _, variant := range []string{"lease-uid", "lease-rv", "holder", "epoch", "target", "request-id", "ack-rv", "ack-pod", "current-leader", "pod-sa", "expired", "late-ack", "fraction-late-ack", "unknown-clock", "duration", "future-renew"} {
		t.Run(variant, func(t *testing.T) {
			h, _, req, _, f := fixture(t, "Active")
			switch variant {
			case "lease-uid":
				f.Request.LeaseUID = "other"
			case "lease-rv":
				f.Lease.ResourceVersion = "3"
			case "holder":
				f.Lease.Spec.HolderIdentity = ptr.To("operator/operator-uid")
			case "epoch":
				f.Request.FenceEpoch++
			case "target":
				f.Request.TargetGeneration++
			case "request-id":
				f.Request.RequestID = "new"
			case "ack-rv":
				f.Acknowledgement.RequestResourceVersion = "other"
			case "ack-pod":
				f.Acknowledgement.OperatorPodUID = "stale"
			case "current-leader":
				f.CurrentLeaderPodUID = "stale"
			case "pod-sa":
				f.LeaderPod.Spec.ServiceAccountName = "wrong"
			case "expired":
				f.Now = "2026-09-06T12:00:33Z"
			case "late-ack":
				f.AcknowledgedAt = "2026-09-06T12:00:09Z"
				f.Now = "2026-09-06T12:00:10Z"
			case "fraction-late-ack":
				f.AcknowledgedAt = "2026-09-06T12:00:08.000000000000001Z"
				f.Now = "2026-09-06T12:00:10Z"
			case "unknown-clock":
				f.Now = ""
			case "duration":
				f.Lease.Spec.LeaseDurationSeconds = ptr.To(int32(31))
			case "future-renew":
				f.Now = "2026-09-06T12:00:02Z"
			}
			if h.Handle(context.Background(), req).Allowed {
				t.Fatal("stale/forged fence accepted")
			}
		})
	}
}

func TestAPIFailureAndMidReadFenceChangeDeny(t *testing.T) {
	for _, resource := range []string{snapshotResource, "leases", "pods", "nfsreachabilityprobes", "nodes"} {
		t.Run(resource, func(t *testing.T) {
			h, clients, req, _, _ := fixture(t, "Active")
			clients.PrependReactor("get", resource, func(clienttesting.Action) (bool, runtime.Object, error) { return true, nil, errors.New("private") })
			if h.Handle(context.Background(), req).Allowed {
				t.Fatal("API failure accepted")
			}
		})
	}
	h, clients, req, _, f := fixture(t, "Active")
	calls := 0
	clients.PrependReactor("get", "leases", func(clienttesting.Action) (bool, runtime.Object, error) {
		calls++
		if calls == 2 {
			l := f.Lease.DeepCopy()
			l.ResourceVersion = "3"
			return true, l, nil
		}
		return false, nil, nil
	})
	if h.Handle(context.Background(), req).Allowed {
		t.Fatal("lease changed during validation")
	}
}

func TestSnapshotCASAndMonotonicTransitions(t *testing.T) {
	for _, variant := range []string{"rv", "uid", "instance", "relationship", "generation-down", "revision-down", "active-create", "active-direct-update", "terminal-republish"} {
		t.Run(variant, func(t *testing.T) {
			h, _, req, _, _ := fixture(t, "Active")
			body := asMap(t, req.Object.Raw)
			spec := body["spec"].(map[string]any)
			metadata := body["metadata"].(map[string]any)
			switch variant {
			case "rv":
				metadata["resourceVersion"] = "stale"
			case "uid":
				metadata["uid"] = "other"
			case "instance":
				spec["instancePublicID"] = "other"
			case "relationship":
				spec["relationshipPublicID"] = "other"
			case "generation-down":
				spec["publicationGeneration"] = 0
			case "revision-down":
				spec["placementRevision"] = 0
			case "active-create":
				req.Operation = admissionv1.Create
				req.OldObject.Raw = nil
			case "active-direct-update":
				old := asMap(t, req.OldObject.Raw)
				old["spec"] = asMap(t, mustJSON(t, testSpec("Active", 1, 1)))
				req.OldObject.Raw = mustJSON(t, old)
				spec["publicationGeneration"] = 2
				spec["placementRevision"] = 2
			case "terminal-republish":
				old := asMap(t, req.OldObject.Raw)
				old["spec"] = asMap(t, mustJSON(t, testSpec("Terminal", 1, 1)))
				req.OldObject.Raw = mustJSON(t, old)
			}
			req.Object.Raw = mustJSON(t, body)
			if h.Handle(context.Background(), req).Allowed {
				t.Fatal("invalid transition accepted")
			}
		})
	}
	for i, pair := range [][2]storage.NFSPlacementSnapshotSpec{
		{testSpec("Active", 1, 1), testSpec("Pending", 2, 1)},
		{testSpec("Pending", 2, 1), testSpec("Active", 2, 1)}, // locked exact prior restore; Backend must independently match it
		{testSpec("Pending", 2, 1), testSpec("Active", 2, 3)}, // forward repair, never inferred from carrier alone
	} {
		if !transition(pair[0], pair[1]) {
			t.Fatalf("valid local transition %d rejected", i)
		}
	}
}

func TestDeleteRequiresDurableTerminalNotOldPhase(t *testing.T) {
	for _, variant := range []string{"active-db", "no-row", "pending", "older-generation", "older-revision", "other-instance"} {
		t.Run(variant, func(t *testing.T) {
			h, _, req, state, _ := fixture(t, "Delete")
			switch variant {
			case "active-db":
				state.ReservationState = "current"
			case "no-row":
				state.Committed = nil
			case "pending":
				state.Pending = &PendingRecord{}
			case "older-generation":
				state.PublicationGeneration = 0
			case "older-revision":
				state.Committed.Spec.PlacementRevision = 0
			case "other-instance":
				state.Committed.Spec.InstancePublicID = "other"
			}
			if h.Handle(context.Background(), req).Allowed {
				t.Fatal("terminal cleanup trusted carrier alone")
			}
		})
	}
}

func TestReaderLookupReceivesIdentityNotCandidate(t *testing.T) {
	h, _, req, state, _ := fixture(t, "Pending")
	calls := 0
	h.deps.Backend = publicationFunc(func(_ context.Context, id string) (PublicationReadback, error) {
		calls++
		if id != "instance-a" {
			t.Fatal("wrong lookup")
		}
		return *state, nil
	})
	before := append([]byte(nil), req.Object.Raw...)
	if !h.Handle(context.Background(), req).Allowed || calls != 1 || !reflect.DeepEqual(before, req.Object.Raw) {
		t.Fatal("reader/candidate contract changed")
	}
}
