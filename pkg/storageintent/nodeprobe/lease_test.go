package nodeprobe

import (
	"context"
	"errors"
	"strings"
	"testing"

	coordination "k8s.io/api/coordination/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	meta "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	clienttesting "k8s.io/client-go/testing"

	kubefake "gpustack.ai/gpustack/pkg/kubeclients/kubernetes/fake"
)

func guardIdentity(uid string) Identity {
	return Identity{
		ReleaseNamespace: "release-a", PodName: "probe-pod", PodUID: uid,
		NodeName: "node-a", NodeUID: "node-uid-a", ServiceAccountName: "probe-sa",
	}
}

func fencedClient() *kubefake.Clientset {
	client := kubefake.NewSimpleClientset()
	client.PrependReactor("create", "leases", func(action clienttesting.Action) (bool, runtime.Object, error) {
		lease := action.(clienttesting.CreateAction).GetObject().(*coordination.Lease)
		lease.UID, lease.ResourceVersion = "lease-uid", "lease-rv"
		return false, nil, nil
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

func TestLeaseGuardOwnsDeterministicImmutableFenceThroughCallback(t *testing.T) {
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
			called++
			return Result{Published}
		})
		requireCondition(t, result, Published)
	}
	if _, err := client.CoordinationV1().Leases("release-a").Get(context.Background(), name, meta.GetOptions{}); !apierrors.IsNotFound(err) {
		t.Fatalf("released Lease remained: %v", err)
	}
	creates, deletes, updates := 0, 0, 0
	for _, action := range client.Actions() {
		if action.GetVerb() == "create" {
			creates++
		}
		if action.GetVerb() == "delete" {
			deletes++
			options := action.(clienttesting.DeleteAction).GetDeleteOptions()
			if options.Preconditions == nil || options.Preconditions.UID == nil ||
				*options.Preconditions.UID != "lease-uid" || options.Preconditions.ResourceVersion == nil ||
				*options.Preconditions.ResourceVersion != "lease-rv" {
				t.Fatalf("delete omitted exact UID/RV preconditions: %#v", options)
			}
		}
		if action.GetVerb() == "update" {
			updates++
		}
		if action.GetVerb() != "create" && action.GetVerb() != "get" && action.GetVerb() != "delete" {
			t.Fatalf("unexpected Lease action %s", action.GetVerb())
		}
	}
	if creates != 2 || deletes != 2 || updates != 0 || called != 2 {
		t.Fatalf("create attempts=%d deletes=%d updates=%d called=%d", creates, deletes, updates, called)
	}
}

func TestLeaseGuardRejectsReplacementPodAndChangedFence(t *testing.T) {
	client := fencedClient()
	key := completeTargetKey()
	owner := &LeaseGuard{Clients: client, Identity: guardIdentity("pod-uid-a")}
	name, err := FenceName(key)
	if err != nil {
		t.Fatal(err)
	}
	if _, err = owner.acquire(context.Background(), name, key); err != nil {
		t.Fatal(err)
	}

	called := false
	replacement := &LeaseGuard{Clients: client, Identity: guardIdentity("pod-uid-b")}
	requireCondition(t, replacement.WithTarget(context.Background(), key, func(context.Context) Result {
		called = true
		return Result{Published}
	}), Unavailable)
	if called {
		t.Fatal("replacement Pod entered an old Pod's fence")
	}

	secondClient := fencedClient()
	secondOwner := &LeaseGuard{Clients: secondClient, Identity: guardIdentity("pod-uid-a")}
	result := secondOwner.WithTarget(context.Background(), key, func(context.Context) Result {
		lease, err := secondClient.CoordinationV1().Leases("release-a").Get(context.Background(), name, meta.GetOptions{})
		if err != nil {
			t.Fatal(err)
		}
		lease.ResourceVersion = "changed-rv"
		gvr := schema.GroupVersionResource{Group: "coordination.k8s.io", Version: "v1", Resource: "leases"}
		if err = secondClient.Tracker().Update(gvr, lease, "release-a"); err != nil {
			t.Fatal(err)
		}
		return Result{Published}
	})
	requireCondition(t, result, Unavailable)
}

func TestLeaseGuardRetriesExactCleanupBeforeAnotherInterval(t *testing.T) {
	client := fencedClient()
	deletes := 0
	client.PrependReactor("delete", "leases", func(clienttesting.Action) (bool, runtime.Object, error) {
		deletes++
		if deletes <= 2 {
			return true, nil, errors.New("temporary delete failure")
		}
		return false, nil, nil
	})
	guard := &LeaseGuard{Clients: client, Identity: guardIdentity("pod-uid-a")}
	first := completeTargetKey()
	requireCondition(t, guard.WithTarget(context.Background(), first, func(context.Context) Result {
		return Result{Published}
	}), Unavailable)

	second := first
	second.IntervalStartedAt = "2026-09-07T12:01:00Z"
	called := false
	requireCondition(t, guard.WithTarget(context.Background(), second, func(context.Context) Result {
		called = true
		return Result{Published}
	}), Unavailable)
	if called {
		t.Fatal("new interval ran while exact Lease cleanup remained unproved")
	}
	requireCondition(t, guard.WithTarget(context.Background(), second, func(context.Context) Result {
		called = true
		return Result{Published}
	}), Published)
	if !called || deletes != 4 {
		t.Fatalf("called=%v delete attempts=%d", called, deletes)
	}
	for _, key := range []TargetKey{first, second} {
		name, _ := FenceName(key)
		if _, err := client.CoordinationV1().Leases("release-a").Get(context.Background(), name, meta.GetOptions{}); !apierrors.IsNotFound(err) {
			t.Fatalf("released Lease %s remained: %v", name, err)
		}
	}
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
