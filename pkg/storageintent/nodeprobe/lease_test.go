package nodeprobe

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"testing"
	"time"

	coordination "k8s.io/api/coordination/v1"
	core "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	meta "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	clienttesting "k8s.io/client-go/testing"

	kubefake "gpustack.ai/gpustack/pkg/kubeclients/kubernetes/fake"
	"gpustack.ai/gpustack/pkg/storageintent/probefence"
)

var leaseGVR = schema.GroupVersionResource{Group: "coordination.k8s.io", Version: "v1", Resource: "leases"}

func guardIdentity(uid string) Identity {
	return Identity{
		ReleaseNamespace: "release-a", PodName: "probe-pod", PodUID: uid,
		NodeName: "node-a", NodeUID: "node-uid-a", ServiceAccountName: "probe-sa",
	}
}

func fencedClient(objects ...runtime.Object) *kubefake.Clientset {
	client := kubefake.NewSimpleClientset(objects...)
	client.PrependReactor("create", "leases", func(action clienttesting.Action) (bool, runtime.Object, error) {
		lease := action.(clienttesting.CreateAction).GetObject().(*coordination.Lease)
		lease.UID, lease.ResourceVersion = "lease-uid", "lease-rv"
		return false, nil, nil
	})
	client.PrependReactor("list", "leases", func(action clienttesting.Action) (bool, runtime.Object, error) {
		list, err := client.Tracker().List(
			leaseGVR, coordination.SchemeGroupVersion.WithKind("Lease"), action.GetNamespace(),
		)
		if err != nil {
			return true, nil, err
		}
		list.(*coordination.LeaseList).ResourceVersion = "list-rv"
		return true, list, nil
	})
	return client
}

func completeTargetKey() TargetKey {
	return TargetKey{
		ProbeName: "probe-a", ProbeUID: "probe-uid-a", ProbeGeneration: 2,
		PolicyPublicID: "policy-a", PolicyRevision: 3, ClusterPublicID: "cluster-a",
		PersistentVolumeTypeRef: "pvt-a", EndpointFingerprint: "sha256:endpoint",
		NodePublicID: "node-public-a", NodeName: "node-a", NodeUID: "node-uid-a",
		IntervalStartedAt: "2026-09-07T12:00:00Z",
	}
}

func fenceOwner(identity Identity) probefence.Owner {
	return probefence.Owner{
		Namespace: identity.ReleaseNamespace, PodName: identity.PodName, PodUID: identity.PodUID,
		NodeName: identity.NodeName, NodeUID: identity.NodeUID, ServiceAccountName: identity.ServiceAccountName,
	}
}

func storedFence(t *testing.T, key TargetKey, owner probefence.Owner) *coordination.Lease {
	t.Helper()
	lease, err := probefence.NewLease(fenceKey(key), owner, meta.NewMicroTime(time.Date(2026, 9, 7, 12, 0, 1, 0, time.UTC)))
	if err != nil {
		t.Fatal(err)
	}
	lease.UID, lease.ResourceVersion = "old-lease-uid", "old-lease-rv"
	return lease
}

func liveOwnerObjects(owner probefence.Owner, nodePublicID string) (*core.Pod, *core.Node) {
	return &core.Pod{
			ObjectMeta: meta.ObjectMeta{Name: owner.PodName, Namespace: owner.Namespace, UID: types.UID(owner.PodUID)},
			Spec:       core.PodSpec{NodeName: owner.NodeName, ServiceAccountName: owner.ServiceAccountName},
		}, &core.Node{ObjectMeta: meta.ObjectMeta{
			Name: owner.NodeName, UID: types.UID(owner.NodeUID), Labels: map[string]string{identityLabel: nodePublicID},
		}}
}

func TestLeaseGuardReconcilesBeforeEveryCallbackAndReleasesExactFence(t *testing.T) {
	client := fencedClient()
	identity := guardIdentity("pod-uid-a")
	guard := &LeaseGuard{Clients: client, Identity: identity}
	key := completeTargetKey()
	name, err := FenceName(key)
	if err != nil || len(name) != 61 || !strings.HasPrefix(name, "nfsprobe-") {
		t.Fatalf("name=%q err=%v", name, err)
	}
	called := 0
	for range 2 {
		result := guard.WithTarget(context.Background(), key, func(context.Context) Result {
			if called == 0 {
				firstLeaseAction := ""
				for _, action := range client.Actions() {
					if action.GetResource().Resource == "leases" {
						firstLeaseAction = action.GetVerb()
						break
					}
				}
				if firstLeaseAction != "list" {
					t.Fatalf("first Lease action before callback=%q, want list", firstLeaseAction)
				}
			}
			called++
			return Result{Published}
		})
		requireCondition(t, result, Published)
	}
	if _, err := client.CoordinationV1().Leases("release-a").Get(context.Background(), name, meta.GetOptions{}); !apierrors.IsNotFound(err) {
		t.Fatalf("released Lease remained: %v", err)
	}
	creates, deletes, lists, updates := 0, 0, 0, 0
	for _, action := range client.Actions() {
		if action.GetResource().Resource != "leases" {
			continue
		}
		switch action.GetVerb() {
		case "list":
			lists++
			options := action.(clienttesting.ListActionImpl).GetListOptions()
			if options.Limit != probeFencePageSize {
				t.Fatalf("startup list limit=%d, want %d", options.Limit, probeFencePageSize)
			}
		case "create":
			creates++
		case "delete":
			deletes++
			options := action.(clienttesting.DeleteAction).GetDeleteOptions()
			if options.Preconditions == nil || options.Preconditions.UID == nil ||
				*options.Preconditions.UID != "lease-uid" || options.Preconditions.ResourceVersion == nil ||
				*options.Preconditions.ResourceVersion != "lease-rv" {
				t.Fatalf("delete omitted exact UID/RV preconditions: %#v", options)
			}
		case "get":
		case "update":
			updates++
		default:
			t.Fatalf("unexpected Lease action %s", action.GetVerb())
		}
	}
	if creates != 2 || deletes != 2 || lists != 1 || updates != 0 || called != 2 {
		t.Fatalf("lists=%d creates=%d deletes=%d updates=%d called=%d", lists, creates, deletes, updates, called)
	}
}

func TestLeaseGuardColdRestartCleansCurrentOwnerFence(t *testing.T) {
	key, identity := completeTargetKey(), guardIdentity("pod-uid-a")
	owner := fenceOwner(identity)
	pod, node := liveOwnerObjects(owner, key.NodePublicID)
	client := fencedClient(pod, node)
	deletes := 0
	client.PrependReactor("delete", "leases", func(clienttesting.Action) (bool, runtime.Object, error) {
		deletes++
		if deletes == 1 {
			return true, nil, errors.New("connection lost")
		}
		return false, nil, nil
	})

	first := &LeaseGuard{Clients: client, Identity: identity}
	requireCondition(t, first.WithTarget(context.Background(), key, func(context.Context) Result {
		return Result{Published}
	}), FenceLifecycleBlocked)

	called := false
	restarted := &LeaseGuard{Clients: client, Identity: identity}
	requireCondition(t, restarted.WithTarget(context.Background(), key, func(context.Context) Result {
		called = true
		return Result{Published}
	}), Published)
	if !called || deletes != 3 {
		t.Fatalf("called=%v delete attempts=%d", called, deletes)
	}
}

func TestLeaseGuardReplacementPodCleansUIDMismatchBeforeCallback(t *testing.T) {
	key := completeTargetKey()
	oldIdentity, replacementIdentity := guardIdentity("pod-uid-a"), guardIdentity("pod-uid-b")
	old := storedFence(t, key, fenceOwner(oldIdentity))
	replacementPod, node := liveOwnerObjects(fenceOwner(replacementIdentity), key.NodePublicID)
	client := fencedClient(old, replacementPod, node)
	called := false
	guard := &LeaseGuard{Clients: client, Identity: replacementIdentity}
	requireCondition(t, guard.WithTarget(context.Background(), key, func(context.Context) Result {
		called = true
		return Result{Published}
	}), Published)
	if !called {
		t.Fatal("replacement Pod did not run after cleaning an orphan fence")
	}
}

func TestLeaseGuardPreservesLiveOtherOwnerAndSameKeyFailsClosed(t *testing.T) {
	key := completeTargetKey()
	other := fenceOwner(guardIdentity("pod-uid-other"))
	other.PodName = "other-probe-pod"
	old := storedFence(t, key, other)
	pod, node := liveOwnerObjects(other, key.NodePublicID)
	client := fencedClient(old, pod, node)
	called := false
	guard := &LeaseGuard{Clients: client, Identity: guardIdentity("pod-uid-current")}
	requireCondition(t, guard.WithTarget(context.Background(), key, func(context.Context) Result {
		called = true
		return Result{Published}
	}), Unavailable)
	if called {
		t.Fatal("callback ran while a live other Pod owned the same fence")
	}
	for _, action := range client.Actions() {
		if action.GetResource().Resource == "leases" && action.GetVerb() == "delete" {
			t.Fatal("startup reconciliation deleted a live other owner's fence")
		}
	}
}

func TestLeaseGuardReconciliationFailuresBlockAllCallbacks(t *testing.T) {
	key := completeTargetKey()
	for _, test := range []struct {
		name  string
		setup func() *kubefake.Clientset
	}{
		{"list error", func() *kubefake.Clientset {
			client := fencedClient()
			client.PrependReactor("list", "leases", func(clienttesting.Action) (bool, runtime.Object, error) {
				return true, nil, errors.New("list failed")
			})
			return client
		}},
		{"malformed carrier", func() *kubefake.Clientset {
			return fencedClient(&coordination.Lease{ObjectMeta: meta.ObjectMeta{
				Name: "nfsprobe-malformed", Namespace: "release-a", UID: "uid", ResourceVersion: "rv",
			}})
		}},
		{"direct read error", func() *kubefake.Clientset {
			old := storedFence(t, key, fenceOwner(guardIdentity("pod-uid-old")))
			client := fencedClient(old)
			client.PrependReactor("get", "leases", func(clienttesting.Action) (bool, runtime.Object, error) {
				return true, nil, errors.New("direct Lease read failed")
			})
			return client
		}},
		{"unstable pagination", func() *kubefake.Clientset {
			client, page := fencedClient(), 0
			client.PrependReactor("list", "leases", func(clienttesting.Action) (bool, runtime.Object, error) {
				page++
				list := &coordination.LeaseList{ListMeta: meta.ListMeta{ResourceVersion: fmt.Sprintf("rv-%d", page)}}
				if page == 1 {
					list.Items = []coordination.Lease{{ObjectMeta: meta.ObjectMeta{Name: "other", Namespace: "release-a"}}}
					list.Continue = "next"
				}
				return true, list, nil
			})
			return client
		}},
		{"object limit", func() *kubefake.Clientset {
			client, page := fencedClient(), 0
			client.PrependReactor("list", "leases", func(clienttesting.Action) (bool, runtime.Object, error) {
				page++
				list := &coordination.LeaseList{ListMeta: meta.ListMeta{ResourceVersion: "rv", Continue: fmt.Sprintf("page-%d", page+1)}}
				for index := 0; index < int(probeFencePageSize); index++ {
					list.Items = append(list.Items, coordination.Lease{ObjectMeta: meta.ObjectMeta{
						Name: fmt.Sprintf("other-%02d-%03d", page, index), Namespace: "release-a",
					}})
				}
				return true, list, nil
			})
			return client
		}},
	} {
		t.Run(test.name, func(t *testing.T) {
			client := test.setup()
			called := false
			guard := &LeaseGuard{Clients: client, Identity: guardIdentity("pod-uid-current")}
			requireCondition(t, guard.WithTarget(context.Background(), key, func(context.Context) Result {
				called = true
				return Result{Published}
			}), FenceLifecycleBlocked)
			if called {
				t.Fatal("callback ran after uncertain process-start reconciliation")
			}
		})
	}
}

func TestLeaseGuardDeleteReadbackRaceBlocksAllCallbacks(t *testing.T) {
	key := completeTargetKey()
	oldIdentity, replacementIdentity := guardIdentity("pod-uid-a"), guardIdentity("pod-uid-b")
	old := storedFence(t, key, fenceOwner(oldIdentity))
	replacementPod, node := liveOwnerObjects(fenceOwner(replacementIdentity), key.NodePublicID)
	client := fencedClient(old, replacementPod, node)
	client.PrependReactor("delete", "leases", func(action clienttesting.Action) (bool, runtime.Object, error) {
		name := action.(clienttesting.DeleteAction).GetName()
		if err := client.Tracker().Delete(leaseGVR, "release-a", name); err != nil {
			return true, nil, err
		}
		replacement := old.DeepCopy()
		replacement.UID, replacement.ResourceVersion = "replacement-uid", "replacement-rv"
		if err := client.Tracker().Create(leaseGVR, replacement, "release-a"); err != nil {
			return true, nil, err
		}
		return true, nil, nil
	})
	called := false
	guard := &LeaseGuard{Clients: client, Identity: replacementIdentity}
	requireCondition(t, guard.WithTarget(context.Background(), key, func(context.Context) Result {
		called = true
		return Result{Published}
	}), FenceLifecycleBlocked)
	if called {
		t.Fatal("callback ran after delete/readback replacement race")
	}
}

func TestLeaseGuardMarksPostCallbackFenceUncertaintyFatal(t *testing.T) {
	client := fencedClient()
	guard := &LeaseGuard{Clients: client, Identity: guardIdentity("pod-uid-a")}
	key := completeTargetKey()
	name, _ := FenceName(key)
	result := guard.WithTarget(context.Background(), key, func(context.Context) Result {
		lease, err := client.CoordinationV1().Leases("release-a").Get(context.Background(), name, meta.GetOptions{})
		if err != nil {
			t.Fatal(err)
		}
		lease.ResourceVersion = "changed-rv"
		if err = client.Tracker().Update(leaseGVR, lease, "release-a"); err != nil {
			t.Fatal(err)
		}
		return Result{Published}
	})
	requireCondition(t, result, FenceLifecycleBlocked)
}

func TestLeaseGuardPreservesFatalMountNamespaceCondition(t *testing.T) {
	client := fencedClient()
	client.PrependReactor("delete", "leases", func(clienttesting.Action) (bool, runtime.Object, error) {
		return true, nil, errors.New("delete failed")
	})
	guard := &LeaseGuard{Clients: client, Identity: guardIdentity("pod-uid-a")}
	requireCondition(t, guard.WithTarget(context.Background(), completeTargetKey(), func(context.Context) Result {
		return Result{NamespaceTainted}
	}), NamespaceTainted)
}

func TestFenceNameBindsCompleteTargetKey(t *testing.T) {
	base := completeTargetKey()
	name, err := FenceName(base)
	if err != nil {
		t.Fatal(err)
	}
	mutations := []func(*TargetKey){
		func(k *TargetKey) { k.ProbeName = "probe-b" }, func(k *TargetKey) { k.ProbeUID = "probe-uid-b" }, func(k *TargetKey) { k.ProbeGeneration++ },
		func(k *TargetKey) { k.PolicyPublicID = "policy-b" }, func(k *TargetKey) { k.PolicyRevision++ },
		func(k *TargetKey) { k.ClusterPublicID = "cluster-b" }, func(k *TargetKey) { k.PersistentVolumeTypeRef = "pvt-b" },
		func(k *TargetKey) { k.EndpointFingerprint = "sha256:other" }, func(k *TargetKey) { k.NodePublicID = "node-public-b" },
		func(k *TargetKey) { k.NodeName = "node-b" }, func(k *TargetKey) { k.NodeUID = "node-uid-b" },
		func(k *TargetKey) { k.IntervalStartedAt = "2026-09-07T12:01:00Z" },
	}
	for _, mutate := range mutations {
		other := base
		mutate(&other)
		got, otherErr := FenceName(other)
		if otherErr != nil || got == name {
			t.Fatalf("key %#v name=%q err=%v", other, got, otherErr)
		}
	}
}
