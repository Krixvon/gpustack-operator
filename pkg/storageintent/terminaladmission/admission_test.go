package terminaladmission

import (
	"context"
	"encoding/json"
	"errors"
	"reflect"
	"strings"
	"testing"
	"time"

	admissionv1 "k8s.io/api/admission/v1"
	admreg "k8s.io/api/admissionregistration/v1"
	auth "k8s.io/api/authentication/v1"
	coordination "k8s.io/api/coordination/v1"
	core "k8s.io/api/core/v1"
	meta "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apiserver/pkg/authentication/serviceaccount"
	dynamicfake "k8s.io/client-go/dynamic/fake"
	"sigs.k8s.io/controller-runtime/pkg/webhook/admission"

	storage "gpustack.ai/gpustack/api/storageintent/v1alpha1"
	workerv1 "gpustack.ai/gpustack/api/worker/v1"
	workerv1alpha1 "gpustack.ai/gpustack/api/worker/v1alpha1"
	kubefake "gpustack.ai/gpustack/pkg/kubeclients/kubernetes/fake"
	"gpustack.ai/gpustack/pkg/storageintent/placementadmission"
	"gpustack.ai/gpustack/pkg/storageintent/placementname"
	"gpustack.ai/gpustack/pkg/storageintent/terminalprep"
)

type backendFixture struct {
	state placementadmission.PublicationReadback
	err   error
}

func (f *backendFixture) ReadPublication(_ context.Context, _ string) (placementadmission.PublicationReadback, error) {
	return f.state, f.err
}

type fenceFixture struct {
	state placementadmission.PublisherFenceReadback
	err   error
}

func (f *fenceFixture) ReadPublisherFence(_ context.Context, _ string) (placementadmission.PublisherFenceReadback, error) {
	return f.state, f.err
}

type fixture struct {
	h        *Handler
	clients  *kubefake.Clientset
	carriers *dynamicfake.FakeDynamicClient
	backend  *backendFixture
	fence    *fenceFixture
	binding  storage.NFSTerminalBinding
	name     string
}

func newFixture(t *testing.T) *fixture {
	t.Helper()
	instanceID := "ins_A"
	leaseName, err := placementname.CanonicalName(instanceID)
	if err != nil {
		t.Fatal(err)
	}
	holder := "backend-publisher/" + instanceID
	duration := int32(30)
	renewed := meta.NewMicroTime(time.Now().UTC())
	lease := &coordination.Lease{
		ObjectMeta: meta.ObjectMeta{
			Namespace: "release", Name: leaseName, UID: "lease-uid", ResourceVersion: "10",
			Annotations: map[string]string{"storage.gpustack.ai/fence-epoch": "7"},
		},
		Spec: coordination.LeaseSpec{HolderIdentity: &holder, LeaseDurationSeconds: &duration, RenewTime: &renewed},
	}
	candidateRevision := int64(2)
	candidateDigest := "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb"
	priorDigest := "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"
	snapshot := &storage.NFSPlacementSnapshot{
		ObjectMeta: meta.ObjectMeta{Namespace: "release", Name: leaseName, UID: "snapshot-uid", ResourceVersion: "11"},
		Spec: storage.NFSPlacementSnapshotSpec{
			ContractVersion: 1, InstancePublicID: instanceID, PublicationGeneration: 2, Phase: "Pending", PlacementRevision: 1,
			RelationshipPublicID: "relationship-a", CandidatePlacementRevision: &candidateRevision, CandidateDigest: &candidateDigest,
		},
	}
	stop := false
	instance := &workerv1alpha1.Instance{
		ObjectMeta: meta.ObjectMeta{Namespace: "workload", Name: "raw-instance", UID: "instance-uid", ResourceVersion: "20"},
		Spec: workerv1alpha1.InstanceSpec{Stop: &stop, Volume: workerv1alpha1.InstanceVolume{
			Persistent: &core.LocalObjectReference{Name: "pv-a"},
		}},
		Status: workerv1alpha1.InstanceStatus{Phase: "Ready", NodeName: "node-a"},
	}
	controller := true
	pod := &core.Pod{ObjectMeta: meta.ObjectMeta{
		Namespace: "workload", Name: "raw-instance", UID: "pod-uid", ResourceVersion: "pod-rv",
		OwnerReferences: []meta.OwnerReference{{
			APIVersion: "worker.gpustack.ai/v1alpha1", Kind: "Instance", Name: "raw-instance",
			UID: "instance-uid", Controller: &controller,
		}},
	}}
	pv := &workerv1.InstancePersistentVolume{ObjectMeta: meta.ObjectMeta{
		Namespace: "workload", Name: "pv-a", UID: "pv-uid", ResourceVersion: "21",
	}}
	node := &core.Node{ObjectMeta: meta.ObjectMeta{
		Name: "node-a", UID: "node-uid", ResourceVersion: "22", Labels: map[string]string{identityLabel: "node-public-a"},
	}}
	clients := kubefake.NewSimpleClientset(lease, snapshot, instance, pv, node, pod)
	carriers := dynamicfake.NewSimpleDynamicClient(runtime.NewScheme())
	binding := storage.NFSTerminalBinding{
		ContractVersion: 1, PublicationGeneration: 2, LeaseUID: "lease-uid", LeaseResourceVersion: "10", FenceEpoch: 7,
		HolderIdentity: holder, InstancePublicID: instanceID, InstanceUID: "instance-uid", RelationshipPublicID: "relationship-a",
		PVUID: "pv-uid", OwnerPodUIDs: []string{"pod-uid"}, NodePublicID: "node-public-a", NodeUID: "node-uid",
	}
	backend := &backendFixture{state: placementadmission.PublicationReadback{
		InstancePublicID: instanceID, RelationshipPublicID: "relationship-a", ReservationState: "current", PublicationGeneration: 2,
		Pending: &placementadmission.PendingRecord{PriorRevision: 1, PriorDigest: priorDigest, CandidateRevision: 2, CandidateDigest: candidateDigest},
		Committed: &placementadmission.CommittedRecord{Spec: storage.NFSPlacementSnapshotSpec{
			ContractVersion: 1, InstancePublicID: instanceID, RelationshipPublicID: "relationship-a", PublicationGeneration: 1,
			Phase: "Active", PlacementRevision: 1, PodBinding: &storage.NFSPodBinding{Namespace: "workload"},
			EligibleNodes: []storage.NFSEligibleNode{{
				PublicID: "node-public-a", Name: "node-a", UID: "node-uid", IdentityLabelValue: "node-public-a",
			}},
		}, CandidateDigest: priorDigest},
	}}
	fence := &fenceFixture{state: placementadmission.PublisherFenceReadback{
		Lease: lease.DeepCopy(), Request: placementadmission.DrainTuple{
			LeaseUID: "lease-uid", BackendHolderIdentity: holder, FenceEpoch: 7, TargetGeneration: 2,
		},
	}}
	h, err := NewHandler(Config{
		Enabled: true, ReleaseNamespace: "release",
		BackendServiceAccount:  ServiceAccount{Namespace: "backend", Name: "publisher"},
		ReceiptServiceAccount:  ServiceAccount{Namespace: "release", Name: "unmounter"},
		OperatorServiceAccount: ServiceAccount{Namespace: "release", Name: "operator"},
	}, Dependencies{Clients: clients, Carriers: carriers, Backend: backend, Fence: fence})
	if err != nil {
		t.Fatal(err)
	}
	return &fixture{
		h: h, clients: clients, carriers: carriers, backend: backend, fence: fence,
		binding: binding, name: carrierName(instanceID, 7),
	}
}

func terminalizeFixture(t *testing.T, f *fixture) {
	t.Helper()
	if err := f.clients.CoreV1().Pods("workload").Delete(context.Background(), "raw-instance", meta.DeleteOptions{}); err != nil {
		t.Fatal(err)
	}
	instance, err := f.clients.WorkerV1alpha1().Instances("workload").Get(context.Background(), "raw-instance", meta.GetOptions{})
	if err != nil {
		t.Fatal(err)
	}
	instance.Status.Phase, instance.Status.NodeName = "Stopped", ""
	stop := true
	instance.Spec.Stop = &stop
	if _, err = f.clients.WorkerV1alpha1().Instances("workload").Update(context.Background(), instance, meta.UpdateOptions{}); err != nil {
		t.Fatal(err)
	}
}

func bindingMap(binding storage.NFSTerminalBinding) map[string]any {
	ownerPodUIDs := make([]any, len(binding.OwnerPodUIDs))
	for index, uid := range binding.OwnerPodUIDs {
		ownerPodUIDs[index] = uid
	}
	return map[string]any{
		"contractVersion": int64(binding.ContractVersion), "publicationGeneration": binding.PublicationGeneration,
		"leaseUID": binding.LeaseUID, "leaseResourceVersion": binding.LeaseResourceVersion, "fenceEpoch": binding.FenceEpoch,
		"holderIdentity": binding.HolderIdentity, "instancePublicID": binding.InstancePublicID, "instanceUID": binding.InstanceUID,
		"relationshipPublicID": binding.RelationshipPublicID, "pvUID": binding.PVUID, "ownerPodUIDs": ownerPodUIDs,
		"nodePublicID": binding.NodePublicID, "nodeUID": binding.NodeUID,
	}
}

func objectMap(kind, namespace, name string, binding storage.NFSTerminalBinding) map[string]any {
	return map[string]any{
		"apiVersion": storage.GroupVersion.String(), "kind": kind,
		"metadata": map[string]any{"namespace": namespace, "name": name}, "spec": bindingMap(binding),
	}
}

func request(t *testing.T, kind string, object map[string]any) admission.Request {
	t.Helper()
	resource := intentResource
	username := "system:serviceaccount:backend:publisher"
	if kind == receiptKind {
		resource, username = receiptResource, "system:serviceaccount:release:unmounter"
	}
	raw, err := json.Marshal(object)
	if err != nil {
		t.Fatal(err)
	}
	return admission.Request{AdmissionRequest: admissionv1.AdmissionRequest{
		Name: object["metadata"].(map[string]any)["name"].(string), Namespace: "release", Operation: admissionv1.Create,
		Kind:     meta.GroupVersionKind{Group: storage.GroupName, Version: "v1alpha1", Kind: kind},
		Resource: meta.GroupVersionResource{Group: storage.GroupName, Version: "v1alpha1", Resource: resource},
		UserInfo: auth.UserInfo{Username: username}, Object: runtime.RawExtension{Raw: raw},
	}}
}

func addNodeIdentity(req *admission.Request, name, uid string) {
	req.UserInfo.Extra = map[string]auth.ExtraValue{
		serviceaccount.NodeNameKey: {name}, serviceaccount.NodeUIDKey: {uid},
	}
}

func storeIntent(t *testing.T, f *fixture) map[string]any {
	t.Helper()
	object := objectMap(intentKind, "release", f.name, f.binding)
	value := &unstructured.Unstructured{Object: object}
	value.SetUID(types.UID("intent-uid"))
	value.SetResourceVersion("30")
	if _, err := f.carriers.Resource(intentGVR).Namespace("release").Create(context.Background(), value, meta.CreateOptions{}); err != nil {
		t.Fatal(err)
	}
	return object
}

func storeReceipt(t *testing.T, f *fixture) {
	t.Helper()
	object := objectMap(receiptKind, "release", f.name, f.binding)
	object["spec"].(map[string]any)["intentUID"] = "intent-uid"
	value := &unstructured.Unstructured{Object: object}
	value.SetUID(types.UID("receipt-uid"))
	value.SetResourceVersion("31")
	if _, err := f.carriers.Resource(receiptGVR).Namespace("release").Create(context.Background(), value, meta.CreateOptions{}); err != nil {
		t.Fatal(err)
	}
}

func TestHandleCurrentIntentAndNodeBoundReceipt(t *testing.T) {
	f := newFixture(t)
	intent := request(t, intentKind, objectMap(intentKind, "release", f.name, f.binding))
	if response := f.h.Handle(context.Background(), intent); !response.Allowed {
		t.Fatal("current Backend intent denied", response.Result)
	}
	storeIntent(t, f)
	terminalizeFixture(t, f)
	receiptObject := objectMap(receiptKind, "release", f.name, f.binding)
	receiptObject["spec"].(map[string]any)["intentUID"] = "intent-uid"
	receipt := request(t, receiptKind, receiptObject)
	addNodeIdentity(&receipt, "node-a", "node-uid")
	if response := f.h.Handle(context.Background(), receipt); !response.Allowed {
		t.Fatal("current node-bound receipt denied", response.Result)
	}
}

func TestPreStopIntentRequiresExactPendingBackendFenceAndReadyState(t *testing.T) {
	tests := []struct {
		name   string
		change func(*testing.T, *fixture)
	}{
		{"active snapshot", func(t *testing.T, f *fixture) {
			t.Helper()
			name, err := placementname.CanonicalName("ins_A")
			if err != nil {
				t.Fatal(err)
			}
			snapshot, err := f.clients.StorageIntentV1alpha1().NFSPlacementSnapshots("release").Get(context.Background(), name, meta.GetOptions{})
			if err != nil {
				t.Fatal(err)
			}
			snapshot.Spec.Phase = "Active"
			snapshot.Spec.CandidatePlacementRevision = nil
			snapshot.Spec.CandidateDigest = nil
			if _, err = f.clients.StorageIntentV1alpha1().NFSPlacementSnapshots("release").Update(context.Background(), snapshot, meta.UpdateOptions{}); err != nil {
				t.Fatal(err)
			}
		}},
		{"operator holder", func(t *testing.T, f *fixture) {
			t.Helper()
			name, err := placementname.CanonicalName("ins_A")
			if err != nil {
				t.Fatal(err)
			}
			lease, err := f.clients.CoordinationV1().Leases("release").Get(context.Background(), name, meta.GetOptions{})
			if err != nil {
				t.Fatal(err)
			}
			holder := "operator/operator-uid"
			lease.Spec.HolderIdentity = &holder
			updated, err := f.clients.CoordinationV1().Leases("release").Update(context.Background(), lease, meta.UpdateOptions{})
			if err != nil {
				t.Fatal(err)
			}
			f.fence.state.Lease = updated.DeepCopy()
		}},
		{"foreign backend fence", func(_ *testing.T, f *fixture) {
			f.fence.state.Request.BackendHolderIdentity = "backend-publisher/foreign"
		}},
		{"non-ready instance", func(t *testing.T, f *fixture) {
			t.Helper()
			instance, err := f.clients.WorkerV1alpha1().Instances("workload").Get(context.Background(), "raw-instance", meta.GetOptions{})
			if err != nil {
				t.Fatal(err)
			}
			instance.Status.Phase = "Stopping"
			if _, err = f.clients.WorkerV1alpha1().Instances("workload").Update(context.Background(), instance, meta.UpdateOptions{}); err != nil {
				t.Fatal(err)
			}
		}},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			f := newFixture(t)
			test.change(t, f)
			req := request(t, intentKind, objectMap(intentKind, "release", f.name, f.binding))
			if response := f.h.Handle(context.Background(), req); response.Allowed {
				t.Fatal("pre-stop intent admitted without exact Pending backend fence and Ready state")
			}
		})
	}
}

func TestCreateOnlyIdentityAndResponseLossBoundaries(t *testing.T) {
	tests := []struct {
		name   string
		change func(*testing.T, *fixture, *admission.Request)
	}{
		{"tenant intent", func(_ *testing.T, _ *fixture, req *admission.Request) { req.UserInfo.Username = "tenant" }},
		{"intent update", func(_ *testing.T, _ *fixture, req *admission.Request) { req.Operation = admissionv1.Update }},
		{"intent delete", func(_ *testing.T, _ *fixture, req *admission.Request) { req.Operation = admissionv1.Delete }},
		{"response loss repeat", func(t *testing.T, f *fixture, _ *admission.Request) { storeIntent(t, f) }},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			f := newFixture(t)
			req := request(t, intentKind, objectMap(intentKind, "release", f.name, f.binding))
			test.change(t, f, &req)
			if response := f.h.Handle(context.Background(), req); response.Allowed {
				t.Fatal("forbidden intent admitted")
			}
		})
	}
}

func TestReceiptRequiresLiveIntentAndExactNodeToken(t *testing.T) {
	tests := []struct {
		name   string
		change func(*testing.T, *fixture, *admission.Request)
	}{
		{"missing intent", func(_ *testing.T, _ *fixture, _ *admission.Request) {}},
		{"tenant", func(_ *testing.T, _ *fixture, req *admission.Request) { req.UserInfo.Username = "tenant" }},
		{"runtime operator", func(_ *testing.T, _ *fixture, req *admission.Request) {
			req.UserInfo.Username = "system:serviceaccount:release:operator"
		}},
		{"receipt update", func(_ *testing.T, _ *fixture, req *admission.Request) { req.Operation = admissionv1.Update }},
		{"receipt delete", func(_ *testing.T, _ *fixture, req *admission.Request) { req.Operation = admissionv1.Delete }},
		{"missing node token", func(_ *testing.T, _ *fixture, req *admission.Request) { req.UserInfo.Extra = nil }},
		{"foreign node token", func(_ *testing.T, _ *fixture, req *admission.Request) { addNodeIdentity(req, "node-b", "node-uid") }},
		{"stale intent uid", func(t *testing.T, _ *fixture, req *admission.Request) {
			req.Object.Raw = replaceJSON(t, req.Object.Raw, "intent-uid", "old-intent")
		}},
		{"response loss repeat", func(t *testing.T, f *fixture, req *admission.Request) {
			storeReceipt(t, f)
		}},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			f := newFixture(t)
			if test.name != "missing intent" {
				storeIntent(t, f)
			}
			terminalizeFixture(t, f)
			object := objectMap(receiptKind, "release", f.name, f.binding)
			object["spec"].(map[string]any)["intentUID"] = "intent-uid"
			req := request(t, receiptKind, object)
			addNodeIdentity(&req, "node-a", "node-uid")
			test.change(t, f, &req)
			if response := f.h.Handle(context.Background(), req); response.Allowed {
				t.Fatal("unverifiable receipt admitted")
			}
		})
	}
}

func TestOnlyBackendMayDeleteWithExactUIDRVPreconditions(t *testing.T) {
	for _, kind := range []string{intentKind, receiptKind} {
		t.Run(kind, func(t *testing.T) {
			f := newFixture(t)
			storeIntent(t, f)
			resource := intentGVR
			if kind == receiptKind {
				storeReceipt(t, f)
				resource = receiptGVR
			}
			current, err := f.carriers.Resource(resource).Namespace("release").Get(context.Background(), f.name, meta.GetOptions{})
			if err != nil {
				t.Fatal(err)
			}
			uid, rv := current.GetUID(), current.GetResourceVersion()
			options, err := json.Marshal(meta.DeleteOptions{Preconditions: &meta.Preconditions{UID: &uid, ResourceVersion: &rv}})
			if err != nil {
				t.Fatal(err)
			}
			req := request(t, kind, objectMap(kind, "release", f.name, f.binding))
			req.Operation = admissionv1.Delete
			req.UserInfo.Username = "system:serviceaccount:backend:publisher"
			req.Options.Raw = options
			if response := f.h.Handle(context.Background(), req); !response.Allowed {
				t.Fatal("preconditioned Backend cleanup denied")
			}
			for _, username := range []string{
				"system:serviceaccount:release:unmounter", "system:serviceaccount:release:operator", "tenant",
			} {
				req.UserInfo.Username = username
				if response := f.h.Handle(context.Background(), req); response.Allowed {
					t.Fatal("non-Backend cleanup admitted", username)
				}
			}
			req.UserInfo.Username = "system:serviceaccount:backend:publisher"
			stale := "stale"
			req.Options.Raw, _ = json.Marshal(meta.DeleteOptions{Preconditions: &meta.Preconditions{UID: &uid, ResourceVersion: &stale}})
			if response := f.h.Handle(context.Background(), req); response.Allowed {
				t.Fatal("stale cleanup precondition admitted")
			}
		})
	}
}

func TestConfigurationRequiresDistinctRuntimeIdentities(t *testing.T) {
	tests := []struct {
		name    string
		backend ServiceAccount
		receipt ServiceAccount
	}{
		{
			name:    "operator cannot produce receipt",
			backend: ServiceAccount{Namespace: "backend", Name: "publisher"},
			receipt: ServiceAccount{Namespace: "release", Name: "operator"},
		},
		{
			name:    "operator cannot publish Backend intent",
			backend: ServiceAccount{Namespace: "release", Name: "operator"},
			receipt: ServiceAccount{Namespace: "release", Name: "unmounter"},
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			config := Config{
				Enabled: true, ReleaseNamespace: "release",
				BackendServiceAccount:  test.backend,
				ReceiptServiceAccount:  test.receipt,
				OperatorServiceAccount: ServiceAccount{Namespace: "release", Name: "operator"},
			}
			if _, err := NewHandler(config, Dependencies{}); err == nil {
				t.Fatal("overlapping runtime identities accepted")
			}
		})
	}
}

func TestConfigurationRegistersAllTerminalOperationsFailClosed(t *testing.T) {
	config := Config{
		Enabled: true, ReleaseNamespace: "release",
		BackendServiceAccount:  ServiceAccount{Namespace: "backend", Name: "publisher"},
		ReceiptServiceAccount:  ServiceAccount{Namespace: "release", Name: "unmounter"},
		OperatorServiceAccount: ServiceAccount{Namespace: "release", Name: "operator"},
	}
	path := WebhookPath
	registration, err := Configuration(config, admreg.WebhookClientConfig{
		Service:  &admreg.ServiceReference{Namespace: "release", Name: "operator", Path: &path},
		CABundle: []byte("ca"),
	})
	if err != nil || registration == nil || len(registration.Webhooks) != 2 {
		t.Fatal("terminal admission registration unavailable", err)
	}
	webhook := registration.Webhooks[0]
	if webhook.FailurePolicy == nil || *webhook.FailurePolicy != admreg.Fail ||
		webhook.MatchPolicy == nil || *webhook.MatchPolicy != admreg.Exact || len(webhook.Rules) != 1 {
		t.Fatal("terminal admission is not fail-closed and exact")
	}
	if got, want := webhook.Rules[0].Operations, []admreg.OperationType{admreg.OperationAll}; !reflect.DeepEqual(got, want) {
		t.Fatalf("operations %v, want %v", got, want)
	}
	if got, want := webhook.Rules[0].Resources, []string{
		"nfsdetachintents", "nfsdetachintents/*", "nfsunmountreceipts", "nfsunmountreceipts/*",
	}; !reflect.DeepEqual(got, want) {
		t.Fatalf("resources %v, want %v", got, want)
	}
	preparation := registration.Webhooks[1]
	if len(preparation.Rules) != 1 || preparation.Rules[0].APIGroups[0] != "coordination.k8s.io" ||
		!reflect.DeepEqual(preparation.Rules[0].Resources, []string{"leases", "leases/*"}) || len(preparation.MatchConditions) != 1 ||
		!strings.Contains(preparation.MatchConditions[0].Expression, "request.namespace == 'release'") ||
		!strings.Contains(preparation.MatchConditions[0].Expression, "system:serviceaccount:release:unmounter") ||
		!strings.Contains(preparation.MatchConditions[0].Expression, "name.startsWith('detach-')") {
		t.Fatal("terminal preparation Lease admission registration unavailable")
	}
}

func preparationRequest(t *testing.T, f *fixture) admission.Request {
	t.Helper()
	storeIntent(t, f)
	mounts, err := terminalprep.MountsDigest([]string{"/var/lib/kubelet/owner-mount"})
	if err != nil {
		t.Fatal(err)
	}
	lease, err := terminalprep.NewLease("release", f.name, f.binding.NodePublicID, "intent-uid", "30", f.binding, mounts)
	if err != nil {
		t.Fatal(err)
	}
	raw, err := json.Marshal(lease)
	if err != nil {
		t.Fatal(err)
	}
	req := admission.Request{AdmissionRequest: admissionv1.AdmissionRequest{
		Name: f.name, Namespace: "release", Operation: admissionv1.Create,
		Kind:     meta.GroupVersionKind{Group: "coordination.k8s.io", Version: "v1", Kind: "Lease"},
		Resource: meta.GroupVersionResource{Group: "coordination.k8s.io", Version: "v1", Resource: "leases"},
		UserInfo: auth.UserInfo{Username: "system:serviceaccount:release:unmounter"}, Object: runtime.RawExtension{Raw: raw},
	}}
	addNodeIdentity(&req, "node-a", "node-uid")
	return req
}

func TestPreparationLeaseCreatorUpdateAndDelete(t *testing.T) {
	f := newFixture(t)
	create := preparationRequest(t, f)
	if response := f.h.Handle(context.Background(), create); !response.Allowed {
		t.Fatal("node preparation CREATE denied", response.Result)
	}
	create.UserInfo.Username = "tenant"
	if response := f.h.Handle(context.Background(), create); response.Allowed {
		t.Fatal("foreign preparation creator admitted")
	}
	create.UserInfo.Username = "system:serviceaccount:release:unmounter"
	create.Operation = admissionv1.Update
	if response := f.h.Handle(context.Background(), create); response.Allowed {
		t.Fatal("preparation UPDATE admitted")
	}

	var stored coordination.Lease
	if err := json.Unmarshal(create.Object.Raw, &stored); err != nil {
		t.Fatal(err)
	}
	stored.UID, stored.ResourceVersion = "prep-uid", "prep-rv"
	if _, err := f.clients.CoordinationV1().Leases("release").Create(context.Background(), &stored, meta.CreateOptions{}); err != nil {
		t.Fatal(err)
	}
	uid, rv := stored.UID, stored.ResourceVersion
	options, _ := json.Marshal(meta.DeleteOptions{Preconditions: &meta.Preconditions{UID: &uid, ResourceVersion: &rv}})
	create.Operation, create.UserInfo.Username, create.Options.Raw = admissionv1.Delete, "system:serviceaccount:backend:publisher", options
	if response := f.h.Handle(context.Background(), create); !response.Allowed {
		t.Fatal("preconditioned Backend preparation cleanup denied", response.Result)
	}
	create.UserInfo.Username = "system:serviceaccount:release:unmounter"
	if response := f.h.Handle(context.Background(), create); response.Allowed {
		t.Fatal("node preparation DELETE admitted")
	}
}

func TestPreparationLeaseAllowsOwnerDisappearanceBeforeStop(t *testing.T) {
	f := newFixture(t)
	if err := f.clients.CoreV1().Pods("workload").Delete(context.Background(), "raw-instance", meta.DeleteOptions{}); err != nil {
		t.Fatal(err)
	}
	request := preparationRequest(t, f)
	if response := f.h.Handle(context.Background(), request); !response.Allowed {
		t.Fatal("pre-stop preparation with narrowed owner inventory denied", response.Result)
	}
}

func TestPreparationLeaseAllowsStoppedSameAnchorRebind(t *testing.T) {
	f := newFixture(t)
	oldName, oldBinding := f.name, f.binding
	storeIntent(t, f)
	mounts, err := terminalprep.MountsDigest([]string{"/var/lib/kubelet/owner-mount"})
	if err != nil {
		t.Fatal(err)
	}
	oldPreparation, err := terminalprep.NewLease("release", oldName, oldBinding.NodePublicID, "intent-uid", "30", oldBinding, mounts)
	if err != nil {
		t.Fatal(err)
	}
	oldPreparation.UID, oldPreparation.ResourceVersion = "old-prep-uid", "old-prep-rv"
	if _, err = f.clients.CoordinationV1().Leases("release").Create(context.Background(), oldPreparation, meta.CreateOptions{}); err != nil {
		t.Fatal(err)
	}

	placementName, err := placementname.CanonicalName(oldBinding.InstancePublicID)
	if err != nil {
		t.Fatal(err)
	}
	placement, err := f.clients.CoordinationV1().Leases("release").Get(context.Background(), placementName, meta.GetOptions{})
	if err != nil {
		t.Fatal(err)
	}
	placement.ResourceVersion = "40"
	placement.Annotations["storage.gpustack.ai/fence-epoch"] = "8"
	placement, err = f.clients.CoordinationV1().Leases("release").Update(context.Background(), placement, meta.UpdateOptions{})
	if err != nil {
		t.Fatal(err)
	}
	f.binding.FenceEpoch, f.binding.LeaseResourceVersion = 8, placement.ResourceVersion
	f.name = carrierName(f.binding.InstancePublicID, f.binding.FenceEpoch)
	f.fence.state.Lease = placement.DeepCopy()
	f.fence.state.Request.FenceEpoch = 8

	if err = f.clients.CoreV1().Pods("workload").Delete(context.Background(), "raw-instance", meta.DeleteOptions{}); err != nil {
		t.Fatal(err)
	}
	instance, err := f.clients.WorkerV1alpha1().Instances("workload").Get(context.Background(), "raw-instance", meta.GetOptions{})
	if err != nil {
		t.Fatal(err)
	}
	stop := true
	instance.Spec.Stop, instance.Status.Phase, instance.Status.NodeName = &stop, "Stopped", ""
	if _, err = f.clients.WorkerV1alpha1().Instances("workload").Update(context.Background(), instance, meta.UpdateOptions{}); err != nil {
		t.Fatal(err)
	}

	intent := request(t, intentKind, objectMap(intentKind, "release", f.name, f.binding))
	if response := f.h.Handle(context.Background(), intent); !response.Allowed {
		t.Fatal("same-anchor stopped intent rebind denied", response.Result)
	}
	request := preparationRequest(t, f)
	if response := f.h.Handle(context.Background(), request); !response.Allowed {
		t.Fatal("same-anchor stopped preparation rebind denied", response.Result)
	}
}

func TestTerminalRecoveryRejectsAmbiguousPreparedAnchor(t *testing.T) {
	f := newFixture(t)
	storeIntent(t, f)
	mounts, err := terminalprep.MountsDigest([]string{"/var/lib/kubelet/owner-mount"})
	if err != nil {
		t.Fatal(err)
	}
	first, err := terminalprep.NewLease("release", f.name, f.binding.NodePublicID, "intent-uid", "30", f.binding, mounts)
	if err != nil {
		t.Fatal(err)
	}
	first.UID, first.ResourceVersion = "prep-one-uid", "prep-one-rv"
	if _, err = f.clients.CoordinationV1().Leases("release").Create(context.Background(), first, meta.CreateOptions{}); err != nil {
		t.Fatal(err)
	}

	secondBinding := f.binding
	secondBinding.FenceEpoch, secondBinding.LeaseResourceVersion = 6, "9"
	secondName := carrierName(secondBinding.InstancePublicID, secondBinding.FenceEpoch)
	secondObject := &unstructured.Unstructured{Object: objectMap(intentKind, "release", secondName, secondBinding)}
	secondObject.SetUID("second-intent-uid")
	secondObject.SetResourceVersion("31")
	if _, err = f.carriers.Resource(intentGVR).Namespace("release").Create(context.Background(), secondObject, meta.CreateOptions{}); err != nil {
		t.Fatal(err)
	}
	second, err := terminalprep.NewLease("release", secondName, secondBinding.NodePublicID, "second-intent-uid", "31", secondBinding, mounts)
	if err != nil {
		t.Fatal(err)
	}
	second.UID, second.ResourceVersion = "prep-two-uid", "prep-two-rv"
	if _, err = f.clients.CoordinationV1().Leases("release").Create(context.Background(), second, meta.CreateOptions{}); err != nil {
		t.Fatal(err)
	}

	placementName, err := placementname.CanonicalName(f.binding.InstancePublicID)
	if err != nil {
		t.Fatal(err)
	}
	placement, err := f.clients.CoordinationV1().Leases("release").Get(context.Background(), placementName, meta.GetOptions{})
	if err != nil {
		t.Fatal(err)
	}
	placement.ResourceVersion = "40"
	placement.Annotations["storage.gpustack.ai/fence-epoch"] = "8"
	placement, err = f.clients.CoordinationV1().Leases("release").Update(context.Background(), placement, meta.UpdateOptions{})
	if err != nil {
		t.Fatal(err)
	}
	f.binding.FenceEpoch, f.binding.LeaseResourceVersion = 8, placement.ResourceVersion
	f.name = carrierName(f.binding.InstancePublicID, f.binding.FenceEpoch)
	f.fence.state.Lease = placement.DeepCopy()
	f.fence.state.Request.FenceEpoch = 8
	terminalizeFixture(t, f)

	intent := request(t, intentKind, objectMap(intentKind, "release", f.name, f.binding))
	if response := f.h.Handle(context.Background(), intent); response.Allowed {
		t.Fatal("ambiguous same-anchor recovery intent admitted")
	}
}

func TestEveryBindingIsLiveAndExact(t *testing.T) {
	tests := []struct {
		name string
		key  string
		bad  any
	}{
		{"publication", "publicationGeneration", 3},
		{"lease uid", "leaseUID", "other"},
		{"lease resource version", "leaseResourceVersion", "9"},
		{"fence epoch", "fenceEpoch", 8},
		{"holder", "holderIdentity", "backend-publisher/other"},
		{"instance public", "instancePublicID", "other"},
		{"instance uid", "instanceUID", "other"},
		{"relationship", "relationshipPublicID", "other"},
		{"pv uid", "pvUID", "other"},
		{"owner pods", "ownerPodUIDs", []string{}},
		{"node public", "nodePublicID", "other"},
		{"node uid", "nodeUID", "other"},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			f := newFixture(t)
			object := objectMap(intentKind, "release", f.name, f.binding)
			object["spec"].(map[string]any)[test.key] = test.bad
			req := request(t, intentKind, object)
			if response := f.h.Handle(context.Background(), req); response.Allowed {
				t.Fatal("mismatched binding admitted")
			}
		})
	}
}

func TestMissingStaleOrOwnedResourcesFailDark(t *testing.T) {
	tests := []struct {
		name   string
		change func(*testing.T, *fixture)
	}{
		{"backend unavailable", func(_ *testing.T, f *fixture) { f.backend.err = errors.New("down") }},
		{"fence unavailable", func(_ *testing.T, f *fixture) { f.fence.err = errors.New("down") }},
		{"stale lease", func(t *testing.T, f *fixture) {
			lease, _ := f.clients.CoordinationV1().Leases("release").Get(context.Background(), f.fence.state.Lease.Name, meta.GetOptions{})
			lease.ResourceVersion = "changed"
			if _, err := f.clients.CoordinationV1().Leases("release").Update(context.Background(), lease, meta.UpdateOptions{}); err != nil {
				t.Fatal(err)
			}
		}},
		{"owner pod appeared", func(t *testing.T, f *fixture) {
			controller := true
			pod := &core.Pod{ObjectMeta: meta.ObjectMeta{
				Namespace: "workload", Name: "owned", UID: "pod-uid", ResourceVersion: "1",
				OwnerReferences: []meta.OwnerReference{{APIVersion: "worker.gpustack.ai/v1alpha1", Kind: "Instance", Name: "raw-instance", UID: "instance-uid", Controller: &controller}},
			}}
			if _, err := f.clients.CoreV1().Pods("workload").Create(context.Background(), pod, meta.CreateOptions{}); err != nil {
				t.Fatal(err)
			}
		}},
		{"node removed", func(t *testing.T, f *fixture) {
			if err := f.clients.CoreV1().Nodes().Delete(context.Background(), "node-a", meta.DeleteOptions{}); err != nil {
				t.Fatal(err)
			}
		}},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			f := newFixture(t)
			test.change(t, f)
			req := request(t, intentKind, objectMap(intentKind, "release", f.name, f.binding))
			if response := f.h.Handle(context.Background(), req); response.Allowed {
				t.Fatal("unavailable current authority admitted")
			}
		})
	}
}

func replaceJSON(t *testing.T, raw []byte, old, next string) []byte {
	t.Helper()
	var object map[string]any
	if err := json.Unmarshal(raw, &object); err != nil {
		t.Fatal(err)
	}
	object["spec"].(map[string]any)["intentUID"] = next
	result, err := json.Marshal(object)
	if err != nil {
		t.Fatal(err)
	}
	_ = old
	return result
}
