package nodeprobe

import (
	"context"
	"fmt"
	"sync"
	"testing"
	"time"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	meta "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	clienttesting "k8s.io/client-go/testing"

	storage "gpustack.ai/gpustack/api/storageintent/v1alpha1"
)

func TestBoundedPaginationAndReadbackFailures(t *testing.T) {
	for _, scenario := range []string{"two-pages", "ten-on-second-page", "changed-rv", "repeated-token", "empty-continuation", "too-many-items", "foreign-namespace", "list-error", "global-full"} {
		t.Run(scenario, func(t *testing.T) {
			r, clients, _, _, _ := testRunner(t, 0)
			pages := 0
			clients.PrependReactor("list", "nfsreachabilityobservations", func(action clienttesting.Action) (bool, runtime.Object, error) {
				opts := action.(clienttesting.ListActionImpl).GetListOptions()
				if opts.Limit != 100 || opts.ResourceVersion != "" || action.GetNamespace() != "release-a" {
					t.Fatal("unbounded/stale/wrong-namespace list")
				}
				pages++
				list := &storage.NFSReachabilityObservationList{ListMeta: meta.ListMeta{ResourceVersion: "1"}, Items: []storage.NFSReachabilityObservation{{ObjectMeta: meta.ObjectMeta{Namespace: "release-a"}}}}
				if pages == 1 {
					list.Continue = "next"
				} else if opts.Continue == "" {
					t.Fatal("missing continuation")
				}
				switch scenario {
				case "ten-on-second-page":
					if pages == 2 {
						list.Items = make([]storage.NFSReachabilityObservation, 10)
						for i := range list.Items {
							list.Items[i].Namespace = "release-a"
							list.Items[i].Spec.PolicyRef.PublicID = "policy-a"
							list.Items[i].Spec.ClusterPublicID = "cluster-a"
							list.Items[i].Spec.Node.PublicID = "node-public-a"
						}
					}
				case "changed-rv":
					if pages == 2 {
						list.ResourceVersion = "2"
					}
				case "repeated-token":
					list.Continue = "next"
				case "empty-continuation":
					list.Items = nil
				case "too-many-items":
					list.Items = make([]storage.NFSReachabilityObservation, 101)
				case "foreign-namespace":
					list.Items[0].Namespace = "foreign"
				case "list-error":
					return true, nil, fmt.Errorf("private API failure")
				case "global-full":
					list.Continue = fmt.Sprint(pages)
					list.Items = make([]storage.NFSReachabilityObservation, 100)
					for i := range list.Items {
						list.Items[i].Namespace = "release-a"
					}
				}
				return true, list, nil
			})
			want := Unavailable
			switch scenario {
			case "two-pages":
				want = ""
			case "ten-on-second-page":
				want = BacklogFull
			case "global-full":
				want = QuotaFull
			}
			if got := r.capacity(context.Background(), TargetKey{PolicyPublicID: "policy-a", ClusterPublicID: "cluster-a", NodePublicID: "node-public-a"}); got != want {
				t.Fatalf("got %s want %s", got, want)
			}
			if pages > 100 {
				t.Fatal("pagination exceeded global bound")
			}
		})
	}
}

func TestTrustedLocalIdentityAndTargetReadback(t *testing.T) {
	for _, scenario := range []string{"pod-uid", "node-uid", "node-label", "pod-sa", "pod-node", "empty-targets", "foreign-cluster", "fingerprint", "guard-denied"} {
		t.Run(scenario, func(t *testing.T) {
			r, clients, _, pvt, calls := testRunner(t, 0)
			want := Unavailable
			switch scenario {
			case "pod-uid":
				r.config.Identity.PodUID = "stale"
			case "node-uid":
				r.config.Identity.NodeUID = "stale"
				want = NotTargeted
			case "node-label":
				node, _ := clients.CoreV1().Nodes().Get(context.Background(), "node-a", meta.GetOptions{})
				node.Labels[identityLabel] = "changed"
				if err := clients.Tracker().Update(schema.GroupVersionResource{Version: "v1", Resource: "nodes"}, node, ""); err != nil {
					t.Fatal(err)
				}
			case "pod-sa":
				r.config.Identity.ServiceAccountName = "wrong"
			case "pod-node":
				pod, _ := clients.CoreV1().Pods("release-a").Get(context.Background(), "probe-pod", meta.GetOptions{})
				pod.Spec.NodeName = "other"
				if err := clients.Tracker().Update(schema.GroupVersionResource{Version: "v1", Resource: "pods"}, pod, "release-a"); err != nil {
					t.Fatal(err)
				}
			case "empty-targets":
				probe, _ := clients.StorageIntentV1alpha1().NFSReachabilityProbes().Get(context.Background(), "probe-a", meta.GetOptions{})
				probe.Spec.Targets = nil
				gvr := schema.GroupVersion(storage.GroupVersion).WithResource("nfsreachabilityprobes")
				if err := clients.Tracker().Update(gvr, probe, ""); err != nil {
					t.Fatal(err)
				}
				want = NotTargeted
			case "foreign-cluster":
				r.config.Identity.ClusterPublicID = "foreign"
			case "fingerprint":
				pvt.value.Fingerprint = "changed"
			case "guard-denied":
				r.deps.Guard = guardFunc(func(context.Context, TargetKey, func(context.Context) Result) Result { return Result{Unavailable} })
			}
			requireCondition(t, r.Step(context.Background()), want)
			if *calls != 0 {
				t.Fatal("untrusted identity executed checker")
			}
		})
	}
}

func TestAlreadyExistsCreateRaceNeverOverwrites(t *testing.T) {
	r, clients, clock, _, calls := testRunner(t, 0)
	clients.PrependReactor("create", "nfsreachabilityobservations", func(action clienttesting.Action) (bool, runtime.Object, error) {
		obj := action.(clienttesting.CreateAction).GetObject().(*storage.NFSReachabilityObservation).DeepCopy()
		obj.UID = "winner-uid"
		obj.CreationTimestamp = meta.NewTime(clock.Now())
		if err := clients.Tracker().Create(action.GetResource(), obj, "release-a"); err != nil {
			t.Fatal(err)
		}
		return true, nil, apierrors.NewAlreadyExists(action.GetResource().GroupResource(), obj.Name)
	})
	requireCondition(t, r.Step(context.Background()), AlreadyObserved)
	if *calls != 1 || r.pending != nil {
		t.Fatal("did not resolve same-evidence create race")
	}
}

func TestTwoRunnersRequireSharedGuardProtocol(t *testing.T) {
	r, clients, _, _, calls := testRunner(t, 9)
	// Test-only serialized adapter. This is NOT a distributed guard or evidence
	// that a mutex can enforce the contract across independent processes.
	var lock sync.Mutex
	keys := make([]TargetKey, 0, 2)
	r.deps.Guard = guardFunc(func(ctx context.Context, key TargetKey, fn func(context.Context) Result) Result {
		deadline, ok := ctx.Deadline()
		if !ok || time.Until(deadline) > time.Minute || time.Until(deadline) < 50*time.Second {
			t.Error("transport attempt lacks bounded context")
			return Result{Unavailable}
		}
		lock.Lock()
		defer lock.Unlock()
		keys = append(keys, key)
		return fn(ctx)
	})
	other, err := New(testConfig(), "probe-a", r.deps)
	if err != nil {
		t.Fatal(err)
	}
	results := make(chan Result, 2)
	go func() { results <- r.Step(context.Background()) }()
	go func() { results <- other.Step(context.Background()) }()
	a, b := <-results, <-results
	validPair := (a.Condition == Published && b.Condition == AlreadyObserved) || (b.Condition == Published && a.Condition == AlreadyObserved)
	if !validPair {
		t.Fatalf("bad serialized result %v %v", a, b)
	}
	if *calls != 1 || len(keys) != 2 || keys[0] != keys[1] {
		t.Fatal("guard protocol did not share target identity")
	}
	objects, err := clients.StorageIntentV1alpha1().NFSReachabilityObservations("release-a").List(context.Background(), meta.ListOptions{})
	if err != nil || len(objects.Items) != 10 {
		t.Fatal("serialized protocol exceeded target backlog")
	}
}

func TestAPILatencyIsNotNFSLatency(t *testing.T) {
	for _, delay := range []time.Duration{15 * time.Second, 55 * time.Second, 65 * time.Second} {
		t.Run(delay.String(), func(t *testing.T) {
			r, clients, clock, _, calls := testRunner(t, 0)
			first := true
			clients.PrependReactor("list", "resourcequotas", func(clienttesting.Action) (bool, runtime.Object, error) {
				if first {
					first = false
					clock.advance(delay)
				}
				return false, nil, nil
			})
			if delay >= 50*time.Second {
				requireCondition(t, r.Step(context.Background()), IntervalClosed)
				if *calls != 0 {
					t.Fatal("late capacity read allowed a new execution")
				}
				return
			}
			requireCondition(t, r.Step(context.Background()), Published)
			objects, _ := clients.StorageIntentV1alpha1().NFSReachabilityObservations("release-a").List(context.Background(), meta.ListOptions{})
			if len(objects.Items) != 1 || objects.Items[0].Spec.Outcome != "success" {
				t.Fatal("API latency incorrectly became NFS timeout")
			}
		})
	}
}
