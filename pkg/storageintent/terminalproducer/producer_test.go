package terminalproducer

import (
	"context"
	"errors"
	"testing"
	"time"

	coordination "k8s.io/api/coordination/v1"
	core "k8s.io/api/core/v1"
	meta "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	clienttesting "k8s.io/client-go/testing"
	"k8s.io/utils/ptr"

	storage "gpustack.ai/gpustack/api/storageintent/v1alpha1"
	kubefake "gpustack.ai/gpustack/pkg/kubeclients/kubernetes/fake"
	"gpustack.ai/gpustack/pkg/storageintent/placementadmission"
	"gpustack.ai/gpustack/pkg/storageintent/placementlease"
	"gpustack.ai/gpustack/pkg/storageintent/placementname"
)

type hostFixture struct {
	attempts []Attempt
	forgot   []string
	err      error
	after    func(Attempt)
}

func (h *hostFixture) Ensure(_ context.Context, attempt Attempt) error {
	h.attempts = append(h.attempts, attempt)
	if h.after != nil {
		h.after(attempt)
	}
	return h.err
}
func (h *hostFixture) Forget(uid string) error { h.forgot = append(h.forgot, uid); return nil }

type producerFixture struct {
	producer *Producer
	client   *kubefake.Clientset
	host     *hostFixture
	intent   *storage.NFSDetachIntent
	lease    *coordination.Lease
	fence    *fenceFixture
}

type fenceFixture struct {
	client *kubefake.Clientset
	fresh  bool
}

func (f *fenceFixture) Observe(context.Context, string) error { return nil }

func (f *fenceFixture) ReadPublisherFence(ctx context.Context, id string) (placementadmission.PublisherFenceReadback, error) {
	if !f.fresh {
		return placementadmission.PublisherFenceReadback{}, errUnavailable
	}
	name, _ := placementname.CanonicalName(id)
	lease, err := f.client.CoordinationV1().Leases("release").Get(ctx, name, meta.GetOptions{})
	if err != nil {
		return placementadmission.PublisherFenceReadback{}, err
	}
	request := placementadmission.DrainTuple{
		LeaseUID: string(lease.UID), RequestResourceVersion: "request-rv", BackendHolderIdentity: *lease.Spec.HolderIdentity,
		FenceEpoch: 2, TargetGeneration: 4, RequestID: "request-id",
	}
	ack := request
	ack.OperatorPodUID = "operator-uid"
	return placementadmission.PublisherFenceReadback{
		Lease: lease, Request: request, Acknowledgement: ack,
		LeaderPod: &core.Pod{ObjectMeta: meta.ObjectMeta{UID: "operator-uid"}}, CurrentLeaderPodUID: "operator-uid", Now: "2026-09-07T00:00:00Z",
	}, nil
}

func newProducerFixture(t *testing.T) *producerFixture {
	t.Helper()
	name, err := placementname.CanonicalName("instance-1")
	if err != nil {
		t.Fatal(err)
	}
	binding := storage.NFSTerminalBinding{
		ContractVersion: 1, PublicationGeneration: 4, LeaseUID: "lease-uid", LeaseResourceVersion: "lease-rv",
		FenceEpoch: 2, HolderIdentity: "backend-publisher/instance-1", InstancePublicID: "instance-1",
		InstanceUID: "instance-uid", RelationshipPublicID: "relationship-1", PVUID: "pv-uid",
		OwnerPodUIDs: []string{"pod-uid"}, NodePublicID: "node-public", NodeUID: "node-uid",
	}
	intent := &storage.NFSDetachIntent{
		TypeMeta:   meta.TypeMeta{APIVersion: storage.GroupVersion.String(), Kind: "NFSDetachIntent"},
		ObjectMeta: meta.ObjectMeta{Name: "detach-instance-1-2", Namespace: "release", UID: "intent-uid", ResourceVersion: "intent-rv"}, Spec: binding,
	}
	lease := &coordination.Lease{ObjectMeta: meta.ObjectMeta{
		Name: name, Namespace: "release", UID: "lease-uid", ResourceVersion: "lease-rv",
		Annotations: map[string]string{placementlease.EpochKey: "2"},
	}, Spec: coordination.LeaseSpec{HolderIdentity: ptr.To("backend-publisher/instance-1")}}
	node := &core.Node{ObjectMeta: meta.ObjectMeta{Name: "node-a", UID: "node-uid", ResourceVersion: "node-rv", Labels: map[string]string{identityLabel: "node-public"}}}
	pv := &core.PersistentVolume{
		ObjectMeta: meta.ObjectMeta{Name: "pvc-volume", UID: "pv-uid", ResourceVersion: "pv-rv"},
		Spec: core.PersistentVolumeSpec{
			PersistentVolumeSource: core.PersistentVolumeSource{CSI: &core.CSIPersistentVolumeSource{Driver: nfsCSIDriver}},
			ClaimRef:               &core.ObjectReference{Namespace: "workload", Name: "claim", UID: "claim-uid"},
		},
		Status: core.PersistentVolumeStatus{Phase: core.VolumeBound},
	}
	client := kubefake.NewSimpleClientset(intent, lease, node, pv)
	client.PrependReactor("create", "nfsunmountreceipts", func(action clienttesting.Action) (bool, runtime.Object, error) {
		obj := action.(clienttesting.CreateAction).GetObject().(*storage.NFSUnmountReceipt)
		obj.UID, obj.ResourceVersion = "receipt-uid", "receipt-rv"
		return false, nil, nil
	})
	host := new(hostFixture)
	fence := &fenceFixture{client: client, fresh: true}
	producer, err := New(Config{Namespace: "release", NodeName: "node-a", Timeout: 10 * time.Second}, client, host, fence)
	if err != nil {
		t.Fatal(err)
	}
	return &producerFixture{producer: producer, client: client, host: host, intent: intent, lease: lease, fence: fence}
}

func TestReconcileUnmountsBeforeImmutableReceipt(t *testing.T) {
	f := newProducerFixture(t)
	if err := f.producer.Reconcile(context.Background(), f.intent.DeepCopy()); err != nil {
		t.Fatal(err)
	}
	if len(f.host.attempts) != 1 || f.host.attempts[0].PersistentVolumeName != "pvc-volume" || len(f.host.forgot) != 1 {
		t.Fatalf("host calls: %#v %#v", f.host.attempts, f.host.forgot)
	}
	receipt, err := f.client.StorageIntentV1alpha1().NFSUnmountReceipts("release").Get(context.Background(), f.intent.Name, meta.GetOptions{})
	if err != nil || receipt.Spec.IntentUID != "intent-uid" || receipt.Spec.LeaseResourceVersion != "lease-rv" {
		t.Fatalf("receipt: %#v, %v", receipt, err)
	}
}

func TestReconcileStaleLeaseRemainsPending(t *testing.T) {
	f := newProducerFixture(t)
	f.lease.ResourceVersion = "renewed-rv"
	if _, err := f.client.CoordinationV1().Leases("release").Update(context.Background(), f.lease, meta.UpdateOptions{}); err != nil {
		t.Fatal(err)
	}
	if err := f.producer.Reconcile(context.Background(), f.intent.DeepCopy()); !errors.Is(err, errUnavailable) {
		t.Fatalf("err=%v", err)
	}
	if len(f.host.attempts) != 0 {
		t.Fatal("stale Lease reached unmount")
	}
}

func TestReconcileCurrentLookingButUnprovenFreshLeaseRemainsPending(t *testing.T) {
	f := newProducerFixture(t)
	f.fence.fresh = false
	if err := f.producer.Reconcile(context.Background(), f.intent.DeepCopy()); !errors.Is(err, errUnavailable) {
		t.Fatalf("err=%v", err)
	}
	if len(f.host.attempts) != 0 {
		t.Fatal("unproven Lease reached irreversible unmount")
	}
}

func TestReconcileUnmountFailureNeverCreatesReceipt(t *testing.T) {
	f := newProducerFixture(t)
	f.host.err = errors.New("host unavailable")
	if err := f.producer.Reconcile(context.Background(), f.intent.DeepCopy()); err == nil {
		t.Fatal("expected failure")
	}
	if _, err := f.client.StorageIntentV1alpha1().NFSUnmountReceipts("release").Get(context.Background(), f.intent.Name, meta.GetOptions{}); err == nil {
		t.Fatal("receipt exists")
	}
}

func TestReconcileWaitsForExactOwnerPodToDisappear(t *testing.T) {
	f := newProducerFixture(t)
	pod := &core.Pod{ObjectMeta: meta.ObjectMeta{Name: "owner", Namespace: "workload", UID: "pod-uid", ResourceVersion: "pod-rv"}}
	if _, err := f.client.CoreV1().Pods("workload").Create(context.Background(), pod, meta.CreateOptions{}); err != nil {
		t.Fatal(err)
	}
	if err := f.producer.Reconcile(context.Background(), f.intent.DeepCopy()); !errors.Is(err, errUnavailable) {
		t.Fatalf("err=%v", err)
	}
	if len(f.host.attempts) != 0 {
		t.Fatal("live owner Pod reached unmount")
	}
}

func TestReconcileUsesOnlyPVClaimNamespaceAndApprovedUIDs(t *testing.T) {
	f := newProducerFixture(t)
	foreign := &core.Pod{ObjectMeta: meta.ObjectMeta{Name: "foreign", Namespace: "workload", UID: "foreign-uid", ResourceVersion: "foreign-rv"}}
	wrongNamespace := &core.Pod{ObjectMeta: meta.ObjectMeta{Name: "old-owner-name-reused", Namespace: "release", UID: "pod-uid", ResourceVersion: "other-rv"}}
	if _, err := f.client.CoreV1().Pods("workload").Create(context.Background(), foreign, meta.CreateOptions{}); err != nil {
		t.Fatal(err)
	}
	if _, err := f.client.CoreV1().Pods("release").Create(context.Background(), wrongNamespace, meta.CreateOptions{}); err != nil {
		t.Fatal(err)
	}
	if err := f.producer.Reconcile(context.Background(), f.intent.DeepCopy()); err != nil {
		t.Fatal(err)
	}
	if len(f.host.attempts) != 1 {
		t.Fatalf("attempts=%#v", f.host.attempts)
	}
}

func TestReconcileLeaseRenewalAfterUnmountNeverCreatesReceipt(t *testing.T) {
	f := newProducerFixture(t)
	f.host.after = func(Attempt) {
		lease, err := f.client.CoordinationV1().Leases("release").Get(context.Background(), f.lease.Name, meta.GetOptions{})
		if err != nil {
			t.Fatal(err)
		}
		lease.ResourceVersion = "renewed-after-unmount"
		if _, err = f.client.CoordinationV1().Leases("release").Update(context.Background(), lease, meta.UpdateOptions{}); err != nil {
			t.Fatal(err)
		}
	}
	if err := f.producer.Reconcile(context.Background(), f.intent.DeepCopy()); !errors.Is(err, errUnavailable) {
		t.Fatalf("err=%v", err)
	}
	if _, err := f.client.StorageIntentV1alpha1().NFSUnmountReceipts("release").Get(context.Background(), f.intent.Name, meta.GetOptions{}); err == nil {
		t.Fatal("stale-fence receipt exists")
	}
}

func TestReconcileRestartResolvesExistingReceiptWithoutUnmount(t *testing.T) {
	f := newProducerFixture(t)
	receipt := &storage.NFSUnmountReceipt{
		ObjectMeta: meta.ObjectMeta{Name: f.intent.Name, Namespace: "release", UID: "receipt-uid", ResourceVersion: "receipt-rv"},
		Spec:       storage.NFSUnmountReceiptSpec{NFSTerminalBinding: f.intent.Spec, IntentUID: string(f.intent.UID)},
	}
	if _, err := f.client.StorageIntentV1alpha1().NFSUnmountReceipts("release").Create(context.Background(), receipt, meta.CreateOptions{}); err != nil {
		t.Fatal(err)
	}
	if err := f.producer.Reconcile(context.Background(), f.intent.DeepCopy()); err != nil {
		t.Fatal(err)
	}
	if len(f.host.attempts) != 0 || len(f.host.forgot) != 1 {
		t.Fatalf("host calls: %#v %#v", f.host.attempts, f.host.forgot)
	}
}
