package nodeprobe

import (
	"context"
	"errors"
	"testing"
	"time"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	meta "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	clienttesting "k8s.io/client-go/testing"

	storage "gpustack.ai/gpustack/api/storageintent/v1alpha1"
	"gpustack.ai/gpustack/pkg/kubeclients/kubernetes/fake"
)

func supervisorFixture(t *testing.T) (*Supervisor, *fake.Clientset, *testClock, *int) {
	t.Helper()
	runner, clients, clock, _, calls := testRunner(t, 0)
	clients.PrependReactor("list", "nfsreachabilityprobes", func(action clienttesting.Action) (bool, runtime.Object, error) {
		opts := action.(clienttesting.ListActionImpl).GetListOptions()
		if action.GetNamespace() != "" || opts.Limit != 200 || opts.ResourceVersion != "" {
			t.Fatal("probe inventory was not current, bounded and cluster-scoped")
		}
		gvr := schema.GroupVersion(storage.GroupVersion).WithResource("nfsreachabilityprobes")
		obj, err := clients.Tracker().Get(gvr, "", "probe-a")
		if apierrors.IsNotFound(err) {
			return true, &storage.NFSReachabilityProbeList{ListMeta: meta.ListMeta{ResourceVersion: "1"}}, nil
		}
		if err != nil {
			return true, nil, err
		}
		return true, &storage.NFSReachabilityProbeList{
			ListMeta: meta.ListMeta{ResourceVersion: "1"}, Items: []storage.NFSReachabilityProbe{*obj.(*storage.NFSReachabilityProbe)},
		}, nil
	})
	identity := runner.config.Identity
	identity.ClusterPublicID = ""
	supervisor, err := NewSupervisor(identity, runner.deps)
	if err != nil {
		t.Fatal(err)
	}
	return supervisor, clients, clock, calls
}

func TestSupervisorMaintainsOneRunnerPerCurrentLocalProbe(t *testing.T) {
	supervisor, clients, _, calls := supervisorFixture(t)
	var names []string
	requireCondition(t, supervisor.step(context.Background(), func(name string, _ Result) { names = append(names, name) }), Published)
	if len(supervisor.runners) != 1 || len(names) != 1 || names[0] != "probe-a" || *calls != 1 {
		t.Fatalf("runners=%d names=%v calls=%d", len(supervisor.runners), names, *calls)
	}
	requireCondition(t, supervisor.step(context.Background(), nil), AlreadyObserved)
	if *calls != 1 {
		t.Fatal("same interval re-executed")
	}

	gvr := schema.GroupVersion(storage.GroupVersion).WithResource("nfsreachabilityprobes")
	obj, err := clients.Tracker().Get(gvr, "", "probe-a")
	if err != nil {
		t.Fatal(err)
	}
	probe := obj.(*storage.NFSReachabilityProbe)
	probe.Generation++
	probe.Spec.Targets[0].NodeUID = "replacement-node"
	if err = clients.Tracker().Update(gvr, probe, ""); err != nil {
		t.Fatal(err)
	}
	requireCondition(t, supervisor.step(context.Background(), nil), NotTargeted)
	if len(supervisor.runners) != 0 || *calls != 1 {
		t.Fatalf("stale local runner remained: %d calls=%d", len(supervisor.runners), *calls)
	}
}

func TestSupervisorPreservesExactSixtySecondAlignment(t *testing.T) {
	supervisor, _, clock, calls := supervisorFixture(t)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	clock.stop = cancel
	err := supervisor.Run(ctx, nil)
	if !errors.Is(err, context.Canceled) || len(clock.waits) != 3 || clock.waits[0] != time.Minute ||
		clock.waits[1] != 58*time.Second || *calls != 2 {
		t.Fatalf("waits=%v calls=%d err=%v", clock.waits, *calls, err)
	}
}

func TestSupervisorExitsWhenPrivateMountNamespaceCannotBeProvedClean(t *testing.T) {
	supervisor, _, _, _ := supervisorFixture(t)
	supervisor.deps.Executor = checkFunc(func(context.Context, Endpoint) (Outcome, error) {
		return "", ErrMountNamespaceTainted
	})
	err := supervisor.Run(context.Background(), nil)
	if !errors.Is(err, ErrMountNamespaceTainted) {
		t.Fatalf("tainted namespace did not terminate supervisor: %v", err)
	}
}

func TestSupervisorExitsWhenProbeFenceLifecycleCannotBeReconciled(t *testing.T) {
	supervisor, _, _, _ := supervisorFixture(t)
	supervisor.deps.Guard = guardFunc(func(context.Context, TargetKey, func(context.Context) Result) Result {
		return Result{FenceLifecycleBlocked}
	})
	err := supervisor.Run(context.Background(), nil)
	if !errors.Is(err, ErrFenceLifecycleBlocked) {
		t.Fatalf("blocked probe fence lifecycle did not terminate supervisor: %v", err)
	}
}
