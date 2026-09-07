package probefence

import (
	"context"
	"encoding/json"
	"errors"
	"testing"
	"time"

	admissionv1 "k8s.io/api/admission/v1"
	authentication "k8s.io/api/authentication/v1"
	coordination "k8s.io/api/coordination/v1"
	core "k8s.io/api/core/v1"
	meta "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apiserver/pkg/authentication/serviceaccount"
	clienttesting "k8s.io/client-go/testing"
	"sigs.k8s.io/controller-runtime/pkg/webhook/admission"

	storage "gpustack.ai/gpustack/api/storageintent/v1alpha1"
	"gpustack.ai/gpustack/pkg/kubeclients/kubernetes/fake"
)

func testKey() Key {
	return Key{
		ProbeName: "probe-a", ProbeUID: "probe-uid-a", ProbeGeneration: 2,
		PolicyPublicID: "policy-a", PolicyRevision: 3, ClusterPublicID: "cluster-a",
		PersistentVolumeTypeRef: "pvt-a", EndpointFingerprint: "sha256:endpoint-a",
		NodePublicID: "node-public-a", NodeName: "node-a", NodeUID: "node-uid-a",
		IntervalStartedAt: "2026-09-07T12:00:00Z",
	}
}

func testOwner() Owner {
	return Owner{
		Namespace: "release-a", PodName: "probe-pod", PodUID: "pod-uid-a",
		NodeName: "node-a", NodeUID: "node-uid-a", ServiceAccountName: "probe-sa",
	}
}

func admissionFixture(t *testing.T) (*Handler, *fake.Clientset, *coordination.Lease) {
	t.Helper()
	key, owner := testKey(), testOwner()
	probe := &storage.NFSReachabilityProbe{
		ObjectMeta: meta.ObjectMeta{Name: key.ProbeName, UID: "probe-uid-a", Generation: key.ProbeGeneration, ResourceVersion: "probe-rv"},
		Spec: storage.NFSReachabilityProbeSpec{
			ContractVersion: 1, PolicyRef: storage.NFSPolicyReference{PublicID: key.PolicyPublicID, Revision: key.PolicyRevision},
			ClusterPublicID: key.ClusterPublicID, PersistentVolumeTypeRef: storage.NFSVolumeTypeReference{Name: key.PersistentVolumeTypeRef},
			EndpointFingerprint: key.EndpointFingerprint, IntervalSeconds: 60, TimeoutSeconds: 10, MaxOutstandingIntervals: 10,
			Targets: []storage.NFSProbeTarget{{
				NodePublicID: key.NodePublicID, NodeName: key.NodeName, NodeUID: key.NodeUID, IdentityLabelValue: key.NodePublicID,
			}},
		},
	}
	node := &core.Node{ObjectMeta: meta.ObjectMeta{
		Name: key.NodeName, UID: "node-uid-a", ResourceVersion: "node-rv",
		Labels: map[string]string{"storage.gpustack.ai/node-public-id": key.NodePublicID},
	}}
	pod := &core.Pod{ObjectMeta: meta.ObjectMeta{
		Name: owner.PodName, Namespace: owner.Namespace, UID: "pod-uid-a", ResourceVersion: "pod-rv",
	}, Spec: core.PodSpec{NodeName: owner.NodeName, ServiceAccountName: owner.ServiceAccountName}}
	clients := fake.NewSimpleClientset(probe, node, pod)
	handler, err := NewHandler(Config{Enabled: true, ReleaseNamespace: owner.Namespace, ProbeServiceAccount: owner.ServiceAccountName}, clients)
	if err != nil {
		t.Fatal(err)
	}
	lease, err := NewLease(key, owner, meta.NewMicroTime(time.Date(2026, 9, 7, 12, 0, 1, 0, time.UTC)))
	if err != nil {
		t.Fatal(err)
	}
	return handler, clients, lease
}

func leaseRequest(t *testing.T, operation admissionv1.Operation, old, next *coordination.Lease) admission.Request {
	t.Helper()
	raw, err := json.Marshal(next)
	if err != nil {
		t.Fatal(err)
	}
	req := admission.Request{AdmissionRequest: admissionv1.AdmissionRequest{
		Name: next.Name, Namespace: next.Namespace, Operation: operation,
		Kind:     meta.GroupVersionKind{Group: "coordination.k8s.io", Version: "v1", Kind: "Lease"},
		Resource: meta.GroupVersionResource{Group: "coordination.k8s.io", Version: "v1", Resource: "leases"},
		UserInfo: authentication.UserInfo{
			Username: "system:serviceaccount:release-a:probe-sa",
			Extra: map[string]authentication.ExtraValue{
				serviceaccount.PodNameKey: {"probe-pod"}, serviceaccount.PodUIDKey: {"pod-uid-a"},
				serviceaccount.NodeNameKey: {"node-a"}, serviceaccount.NodeUIDKey: {"node-uid-a"},
			},
		},
		Object: runtime.RawExtension{Raw: raw},
	}}
	if old != nil {
		req.OldObject.Raw, err = json.Marshal(old)
		if err != nil {
			t.Fatal(err)
		}
	}
	return req
}

func leaseDeleteRequest(t *testing.T, old *coordination.Lease) admission.Request {
	t.Helper()
	req := leaseRequest(t, admissionv1.Delete, old, old)
	req.Object.Raw = nil
	options := meta.DeleteOptions{Preconditions: &meta.Preconditions{
		UID: pointerUID(old.UID), ResourceVersion: pointer(old.ResourceVersion),
	}}
	var err error
	req.Options.Raw, err = json.Marshal(options)
	if err != nil {
		t.Fatal(err)
	}
	return req
}

func requestAs(req *admission.Request, owner Owner) {
	req.UserInfo.Username = "system:serviceaccount:" + owner.Namespace + ":" + owner.ServiceAccountName
	req.UserInfo.Extra = map[string]authentication.ExtraValue{
		serviceaccount.PodNameKey:  {owner.PodName},
		serviceaccount.PodUIDKey:   {owner.PodUID},
		serviceaccount.NodeNameKey: {owner.NodeName},
		serviceaccount.NodeUIDKey:  {owner.NodeUID},
	}
}

func storedLeaseForOwner(t *testing.T, owner Owner) *coordination.Lease {
	t.Helper()
	lease, err := NewLease(testKey(), owner, meta.NewMicroTime(time.Date(2026, 9, 7, 12, 0, 1, 0, time.UTC)))
	if err != nil {
		t.Fatal(err)
	}
	lease.UID, lease.ResourceVersion = "lease-uid", "lease-rv"
	return lease
}

func TestAdmissionAllowsOnlyExactCreateAndRenewal(t *testing.T) {
	handler, clients, lease := admissionFixture(t)
	decoded, err := Decode(lease)
	if err != nil || !MatchesCandidate(lease, decoded, testOwner()) {
		t.Fatal("fixture Lease contract invalid", err)
	}
	if !handler.currentAuthority(context.Background(), decoded, testOwner()) {
		t.Fatal("fixture current authority invalid")
	}
	req := leaseRequest(t, admissionv1.Create, nil, lease)
	var roundTrip coordination.Lease
	if err := json.Unmarshal(req.Object.Raw, &roundTrip); err != nil {
		t.Fatal(err)
	}
	roundKey, roundErr := Decode(&roundTrip)
	roundOwner, ownerOK := boundOwner(req, "release-a", "probe-sa")
	if roundErr != nil || !ownerOK || !MatchesCandidate(&roundTrip, roundKey, roundOwner) || !handler.currentAuthority(context.Background(), roundKey, roundOwner) {
		t.Fatalf("round-trip candidate invalid: keyErr=%v ownerOK=%v lease=%#v owner=%#v", roundErr, ownerOK, roundTrip, roundOwner)
	}
	if response := handler.Handle(context.Background(), req); !response.Allowed {
		t.Fatal("exact create denied", response.Result)
	}
	lease.UID, lease.ResourceVersion = "lease-uid", "lease-rv"
	if _, err := clients.CoordinationV1().Leases("release-a").Create(context.Background(), lease, meta.CreateOptions{}); err != nil {
		t.Fatal(err)
	}
	next := lease.DeepCopy()
	next.Spec.RenewTime = &meta.MicroTime{Time: lease.Spec.RenewTime.Add(time.Second)}
	if response := handler.Handle(context.Background(), leaseRequest(t, admissionv1.Update, lease, next)); !response.Allowed {
		t.Fatal("exact renewal denied", response.Result)
	}
	if response := handler.Handle(context.Background(), leaseDeleteRequest(t, lease)); !response.Allowed {
		t.Fatal("exact delete denied", response.Result)
	}
}

func TestAdmissionAllowsExactHolderCleanupAfterProbeAuthorityRotates(t *testing.T) {
	handler, clients, lease := admissionFixture(t)
	lease.UID, lease.ResourceVersion = "lease-uid", "lease-rv"
	if _, err := clients.CoordinationV1().Leases("release-a").Create(context.Background(), lease, meta.CreateOptions{}); err != nil {
		t.Fatal(err)
	}
	probe, err := clients.StorageIntentV1alpha1().NFSReachabilityProbes().Get(context.Background(), "probe-a", meta.GetOptions{})
	if err != nil {
		t.Fatal(err)
	}
	probe.Generation++
	if _, err = clients.StorageIntentV1alpha1().NFSReachabilityProbes().Update(context.Background(), probe, meta.UpdateOptions{}); err != nil {
		t.Fatal(err)
	}
	if response := handler.Handle(context.Background(), leaseDeleteRequest(t, lease)); !response.Allowed {
		t.Fatal("authority rotation stranded exact holder Lease", response.Result)
	}
}

func TestAdmissionAllowsReplacementPodToCleanOrphanedLease(t *testing.T) {
	handler, clients, old := admissionFixture(t)
	old.UID, old.ResourceVersion = "lease-uid", "lease-rv"
	if _, err := clients.CoordinationV1().Leases("release-a").Create(context.Background(), old, meta.CreateOptions{}); err != nil {
		t.Fatal(err)
	}
	if err := clients.CoreV1().Pods("release-a").Delete(context.Background(), "probe-pod", meta.DeleteOptions{}); err != nil {
		t.Fatal(err)
	}
	replacement := testOwner()
	replacement.PodUID = "pod-uid-b"
	if _, err := clients.CoreV1().Pods("release-a").Create(context.Background(), &core.Pod{
		ObjectMeta: meta.ObjectMeta{Name: replacement.PodName, Namespace: replacement.Namespace, UID: types.UID(replacement.PodUID)},
		Spec:       core.PodSpec{NodeName: replacement.NodeName, ServiceAccountName: replacement.ServiceAccountName},
	}, meta.CreateOptions{}); err != nil {
		t.Fatal(err)
	}
	req := leaseDeleteRequest(t, old)
	requestAs(&req, replacement)
	if response := handler.Handle(context.Background(), req); !response.Allowed {
		t.Fatal("replacement Pod could not clean a same-name UID-mismatched fence", response.Result)
	}
}

func TestAdmissionAllowsCurrentPodToCleanMissingOrDeletingOldOwner(t *testing.T) {
	for _, scenario := range []string{"missing", "deleting"} {
		t.Run(scenario, func(t *testing.T) {
			handler, clients, _ := admissionFixture(t)
			oldOwner := testOwner()
			oldOwner.PodName, oldOwner.PodUID = "old-probe-pod", "old-probe-uid"
			old := storedLeaseForOwner(t, oldOwner)
			if _, err := clients.CoordinationV1().Leases("release-a").Create(context.Background(), old, meta.CreateOptions{}); err != nil {
				t.Fatal(err)
			}
			if scenario == "deleting" {
				now := meta.Now()
				if _, err := clients.CoreV1().Pods("release-a").Create(context.Background(), &core.Pod{
					ObjectMeta: meta.ObjectMeta{
						Name: oldOwner.PodName, Namespace: oldOwner.Namespace, UID: types.UID(oldOwner.PodUID), DeletionTimestamp: &now,
					},
					Spec: core.PodSpec{NodeName: oldOwner.NodeName, ServiceAccountName: oldOwner.ServiceAccountName},
				}, meta.CreateOptions{}); err != nil {
					t.Fatal(err)
				}
			}
			if response := handler.Handle(context.Background(), leaseDeleteRequest(t, old)); !response.Allowed {
				t.Fatalf("current Pod could not clean %s old owner: %#v", scenario, response.Result)
			}
		})
	}
}

func TestAdmissionRejectsCleanupWhileOldOwnerIsLiveOrUncertain(t *testing.T) {
	for _, scenario := range []string{"live", "read error"} {
		t.Run(scenario, func(t *testing.T) {
			handler, clients, _ := admissionFixture(t)
			oldOwner := testOwner()
			oldOwner.PodName, oldOwner.PodUID = "old-probe-pod", "old-probe-uid"
			old := storedLeaseForOwner(t, oldOwner)
			if _, err := clients.CoordinationV1().Leases("release-a").Create(context.Background(), old, meta.CreateOptions{}); err != nil {
				t.Fatal(err)
			}
			if scenario == "live" {
				if _, err := clients.CoreV1().Pods("release-a").Create(context.Background(), &core.Pod{
					ObjectMeta: meta.ObjectMeta{Name: oldOwner.PodName, Namespace: oldOwner.Namespace, UID: types.UID(oldOwner.PodUID)},
					Spec:       core.PodSpec{NodeName: oldOwner.NodeName, ServiceAccountName: oldOwner.ServiceAccountName},
				}, meta.CreateOptions{}); err != nil {
					t.Fatal(err)
				}
			} else {
				clients.PrependReactor("get", "pods", func(action clienttesting.Action) (bool, runtime.Object, error) {
					if action.(clienttesting.GetAction).GetName() == oldOwner.PodName {
						return true, nil, errors.New("pod read failed")
					}
					return false, nil, nil
				})
			}
			if response := handler.Handle(context.Background(), leaseDeleteRequest(t, old)); response.Allowed {
				t.Fatalf("cleanup admitted while old owner was %s", scenario)
			}
		})
	}
}

func TestAdmissionRejectsArbitraryLeaseAndEveryFenceDrift(t *testing.T) {
	for _, test := range []struct {
		name   string
		change func(*testing.T, *Handler, *fake.Clientset, *coordination.Lease, *admission.Request)
	}{
		{"foreign identity", func(_ *testing.T, _ *Handler, _ *fake.Clientset, _ *coordination.Lease, req *admission.Request) {
			req.UserInfo.Username = "admin"
		}},
		{"unbound Pod", func(_ *testing.T, _ *Handler, _ *fake.Clientset, _ *coordination.Lease, req *admission.Request) {
			delete(req.UserInfo.Extra, serviceaccount.PodUIDKey)
		}},
		{"arbitrary Lease name", func(_ *testing.T, _ *Handler, _ *fake.Clientset, lease *coordination.Lease, req *admission.Request) {
			lease.Name, req.Name = "other", "other"
			req.Object.Raw, _ = json.Marshal(lease)
		}},
		{"holder", func(_ *testing.T, _ *Handler, _ *fake.Clientset, lease *coordination.Lease, req *admission.Request) {
			lease.Spec.HolderIdentity = pointer("storage-probe/foreign")
			req.Object.Raw, _ = json.Marshal(lease)
		}},
		{"wire", func(_ *testing.T, _ *Handler, _ *fake.Clientset, lease *coordination.Lease, req *admission.Request) {
			lease.Annotations[WireAnnotation] = `{}`
			req.Object.Raw, _ = json.Marshal(lease)
		}},
		{"stale Probe", func(t *testing.T, _ *Handler, clients *fake.Clientset, _ *coordination.Lease, _ *admission.Request) {
			probe, err := clients.StorageIntentV1alpha1().NFSReachabilityProbes().Get(context.Background(), "probe-a", meta.GetOptions{})
			if err != nil {
				t.Fatal(err)
			}
			probe.Generation++
			if _, err = clients.StorageIntentV1alpha1().NFSReachabilityProbes().Update(context.Background(), probe, meta.UpdateOptions{}); err != nil {
				t.Fatal(err)
			}
		}},
		{"foreign node", func(_ *testing.T, _ *Handler, _ *fake.Clientset, _ *coordination.Lease, req *admission.Request) {
			req.UserInfo.Extra[serviceaccount.NodeUIDKey] = []string{"foreign"}
		}},
		{"delete", func(_ *testing.T, _ *Handler, _ *fake.Clientset, _ *coordination.Lease, req *admission.Request) {
			req.Operation = admissionv1.Delete
		}},
	} {
		t.Run(test.name, func(t *testing.T) {
			handler, clients, lease := admissionFixture(t)
			req := leaseRequest(t, admissionv1.Create, nil, lease)
			test.change(t, handler, clients, lease, &req)
			if response := handler.Handle(context.Background(), req); response.Allowed {
				t.Fatal("invalid probe Lease admitted")
			}
		})
	}
}

func TestAdmissionRejectsNonRenewalAndStaleCurrentLease(t *testing.T) {
	for _, scenario := range []string{"holder mutation", "key mutation", "stale current"} {
		t.Run(scenario, func(t *testing.T) {
			handler, clients, old := admissionFixture(t)
			old.UID, old.ResourceVersion = "lease-uid", "lease-rv"
			if _, err := clients.CoordinationV1().Leases("release-a").Create(context.Background(), old, meta.CreateOptions{}); err != nil {
				t.Fatal(err)
			}
			next := old.DeepCopy()
			next.Spec.RenewTime = &meta.MicroTime{Time: old.Spec.RenewTime.Add(time.Second)}
			switch scenario {
			case "holder mutation":
				next.Spec.HolderIdentity = pointer("storage-probe/foreign")
			case "key mutation":
				next.Annotations[WireAnnotation] = `{}`
			case "stale current":
				current, err := clients.CoordinationV1().Leases("release-a").Get(context.Background(), old.Name, meta.GetOptions{})
				if err != nil {
					t.Fatal(err)
				}
				current.ResourceVersion = "new-rv"
				if _, err = clients.CoordinationV1().Leases("release-a").Update(context.Background(), current, meta.UpdateOptions{}); err != nil {
					t.Fatal(err)
				}
			}
			if response := handler.Handle(context.Background(), leaseRequest(t, admissionv1.Update, old, next)); response.Allowed {
				t.Fatal("non-renewal or stale Lease update admitted")
			}
		})
	}
}

func TestAdmissionRejectsInexactLeaseDelete(t *testing.T) {
	for _, scenario := range []string{
		"missing preconditions", "wrong UID precondition", "wrong resourceVersion precondition", "dry run", "propagation policy",
		"foreign identity", "stale current", "owner gone",
	} {
		t.Run(scenario, func(t *testing.T) {
			handler, clients, lease := admissionFixture(t)
			lease.UID, lease.ResourceVersion = "lease-uid", "lease-rv"
			if _, err := clients.CoordinationV1().Leases("release-a").Create(context.Background(), lease, meta.CreateOptions{}); err != nil {
				t.Fatal(err)
			}
			req := leaseDeleteRequest(t, lease)
			switch scenario {
			case "missing preconditions":
				req.Options.Raw, _ = json.Marshal(meta.DeleteOptions{})
			case "wrong UID precondition":
				req.Options.Raw, _ = json.Marshal(meta.DeleteOptions{Preconditions: &meta.Preconditions{
					UID: pointerUID("foreign"), ResourceVersion: pointer(lease.ResourceVersion),
				}})
			case "wrong resourceVersion precondition":
				req.Options.Raw, _ = json.Marshal(meta.DeleteOptions{Preconditions: &meta.Preconditions{
					UID: pointerUID(lease.UID), ResourceVersion: pointer("foreign"),
				}})
			case "dry run":
				req.Options.Raw, _ = json.Marshal(meta.DeleteOptions{Preconditions: &meta.Preconditions{
					UID: pointerUID(lease.UID), ResourceVersion: pointer(lease.ResourceVersion),
				}, DryRun: []string{meta.DryRunAll}})
			case "propagation policy":
				policy := meta.DeletePropagationBackground
				req.Options.Raw, _ = json.Marshal(meta.DeleteOptions{Preconditions: &meta.Preconditions{
					UID: pointerUID(lease.UID), ResourceVersion: pointer(lease.ResourceVersion),
				}, PropagationPolicy: &policy})
			case "foreign identity":
				req.UserInfo.Username = "admin"
			case "stale current":
				current, err := clients.CoordinationV1().Leases("release-a").Get(context.Background(), lease.Name, meta.GetOptions{})
				if err != nil {
					t.Fatal(err)
				}
				current.ResourceVersion = "new-rv"
				if _, err = clients.CoordinationV1().Leases("release-a").Update(context.Background(), current, meta.UpdateOptions{}); err != nil {
					t.Fatal(err)
				}
			case "owner gone":
				if err := clients.CoreV1().Pods("release-a").Delete(context.Background(), "probe-pod", meta.DeleteOptions{}); err != nil {
					t.Fatal(err)
				}
			}
			if response := handler.Handle(context.Background(), req); response.Allowed {
				t.Fatal("inexact probe Lease delete admitted")
			}
		})
	}
}

func pointer(value string) *string { return &value }

func pointerUID(value types.UID) *types.UID { return &value }
