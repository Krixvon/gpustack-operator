package nodeprobe

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/resource"
	meta "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	clienttesting "k8s.io/client-go/testing"

	storage "gpustack.ai/gpustack/api/storageintent/v1alpha1"
	"gpustack.ai/gpustack/pkg/kubeclients/kubernetes/fake"
)

type testClock struct {
	mu    sync.Mutex
	now   time.Time
	waits []time.Duration
	stop  context.CancelFunc
}

func (c *testClock) Now() time.Time          { c.mu.Lock(); defer c.mu.Unlock(); return c.now }
func (c *testClock) advance(d time.Duration) { c.mu.Lock(); defer c.mu.Unlock(); c.now = c.now.Add(d) }
func (c *testClock) Wait(ctx context.Context, d time.Duration) error {
	if ctx.Err() != nil {
		return ctx.Err()
	}
	c.waits = append(c.waits, d)
	c.advance(d)
	if len(c.waits) == 3 && c.stop != nil {
		c.stop()
		return ctx.Err()
	}
	return nil
}

type testPVT struct {
	value PVTReadback
	err   error
}

func (p *testPVT) Read(context.Context, string) (PVTReadback, error) { return p.value, p.err }

type checkFunc func(context.Context, Endpoint) (Outcome, error)

func (f checkFunc) Check(ctx context.Context, endpoint Endpoint) (Outcome, error) {
	return f(ctx, endpoint)
}

type guardFunc func(context.Context, TargetKey, func(context.Context) Result) Result

func (f guardFunc) WithTarget(ctx context.Context, key TargetKey, fn func(context.Context) Result) Result {
	return f(ctx, key, fn)
}

func testConfig() Config {
	return Config{Enabled: true, Identity: Identity{
		ReleaseNamespace: "release-a", ClusterPublicID: "cluster-a", PodName: "probe-pod",
		PodUID: "pod-uid-a", NodeName: "node-a", NodeUID: "node-uid-a", ServiceAccountName: "probe-sa",
	}}
}

func testRunner(t *testing.T, count int) (*Runner, *fake.Clientset, *testClock, *testPVT, *int) {
	t.Helper()
	endpoint, fingerprint, err := decodeEndpoint([]byte(`{"server":"nfs.example","share":"/exports"}`))
	if err != nil {
		t.Fatal(err)
	}
	clock := &testClock{now: time.Date(2026, 9, 6, 12, 0, 0, 0, time.UTC)}
	pvt := &testPVT{value: PVTReadback{Name: "pvt-a", UID: "pvt-uid-a", ResourceVersion: "1", Fingerprint: fingerprint, Endpoint: endpoint}}
	probe := &storage.NFSReachabilityProbe{
		ObjectMeta: meta.ObjectMeta{Name: "probe-a", UID: "probe-uid-a", Generation: 2},
		Spec: storage.NFSReachabilityProbeSpec{
			ContractVersion: 1, PolicyRef: storage.NFSPolicyReference{PublicID: "policy-a", Revision: 3},
			ClusterPublicID: "cluster-a", PersistentVolumeTypeRef: storage.NFSVolumeTypeReference{Name: "pvt-a"}, EndpointFingerprint: fingerprint,
			Targets:         []storage.NFSProbeTarget{{NodePublicID: "node-public-a", NodeName: "node-a", NodeUID: "node-uid-a", IdentityLabelValue: "node-public-a"}},
			IntervalSeconds: 60, TimeoutSeconds: 10, MaxOutstandingIntervals: 10,
		},
	}
	objects := []runtime.Object{
		probe,
		&corev1.Node{ObjectMeta: meta.ObjectMeta{Name: "node-a", UID: "node-uid-a", Labels: map[string]string{identityLabel: "node-public-a"}}},
		&corev1.Pod{
			ObjectMeta: meta.ObjectMeta{Name: "probe-pod", Namespace: "release-a", UID: "pod-uid-a"},
			Spec:       corev1.PodSpec{NodeName: "node-a", ServiceAccountName: "probe-sa"},
		},
		&corev1.ResourceQuota{
			ObjectMeta: meta.ObjectMeta{Name: "observations", Namespace: "release-a"},
			Spec:       corev1.ResourceQuotaSpec{Hard: corev1.ResourceList{quotaResource: resource.MustParse("10000")}},
			Status: corev1.ResourceQuotaStatus{
				Hard: corev1.ResourceList{quotaResource: resource.MustParse("10000")},
				Used: corev1.ResourceList{quotaResource: resource.MustParse("0")},
			},
		},
	}
	for i := 0; i < count; i++ {
		objects = append(objects, &storage.NFSReachabilityObservation{
			ObjectMeta: meta.ObjectMeta{Name: fmt.Sprintf("old-%d", i), Namespace: "release-a", UID: "old-uid"},
			Spec: storage.NFSReachabilityObservationSpec{
				PolicyRef:       storage.NFSPolicyReference{PublicID: "policy-a", Revision: 1},
				ClusterPublicID: "cluster-a", ProbeRef: storage.NFSProbeReference{UID: "old-probe", Generation: 1}, Node: storage.NFSObservedNode{PublicID: "node-public-a"},
			},
		})
	}
	// This transport does not use SSA; the generated field-managed fake lacks
	// CRD SMD schemas. A simple tracker is deliberately not API-server proof.
	clients := fake.NewSimpleClientset(objects...)
	clients.PrependReactor("create", "nfsreachabilityobservations", func(action clienttesting.Action) (bool, runtime.Object, error) {
		obj := action.(clienttesting.CreateAction).GetObject().(*storage.NFSReachabilityObservation)
		obj.UID, obj.ResourceVersion = "created-observation-uid", "2"
		obj.CreationTimestamp = meta.NewTime(clock.Now())
		return false, nil, nil
	})
	calls := new(int)
	deps := Dependencies{
		Clients: clients, PVT: pvt, Clock: clock,
		Guard: guardFunc(func(ctx context.Context, _ TargetKey, fn func(context.Context) Result) Result { return fn(ctx) }),
		Executor: checkFunc(func(ctx context.Context, _ Endpoint) (Outcome, error) {
			*calls++
			deadline, ok := ctx.Deadline()
			if !ok || time.Until(deadline) > 10*time.Second || time.Until(deadline) < 9*time.Second {
				t.Fatal("missing exact ten-second deadline")
			}
			clock.advance(2 * time.Second)
			return Success, nil
		}),
	}
	runner, err := New(testConfig(), "probe-a", deps)
	if err != nil {
		t.Fatal(err)
	}
	return runner, clients, clock, pvt, calls
}

func requireCondition(t *testing.T, got Result, want Condition) {
	t.Helper()
	if got.Condition != want {
		t.Fatalf("got %s want %s", got.Condition, want)
	}
}

func TestTransportPublishesCanonicalThenRecoversAfterRestart(t *testing.T) {
	r, clients, _, _, calls := testRunner(t, 0)
	requireCondition(t, r.Step(context.Background()), Published)
	name := "nfsobs-kp4z5qof2u7jze4nygs25dhhccfljez263bw6ygnb7ni4qmvvu5a"
	stored, err := clients.StorageIntentV1alpha1().NFSReachabilityObservations("release-a").Get(context.Background(), name, meta.GetOptions{})
	if err != nil {
		t.Fatal(err)
	}
	if stored.Spec.Outcome != "success" || stored.Spec.ObservedAt != "2026-09-06T12:00:02Z" || len(stored.OwnerReferences) != 0 || len(stored.Finalizers) != 0 {
		t.Fatal("bad evidence")
	}
	restarted, err := New(testConfig(), "probe-a", r.deps)
	if err != nil {
		t.Fatal(err)
	}
	requireCondition(t, restarted.Step(context.Background()), AlreadyObserved)
	if *calls != 1 {
		t.Fatal("restart reprobed an already-published interval")
	}
	for _, action := range clients.Actions() {
		if action.GetVerb() != "get" && action.GetVerb() != "list" && action.GetVerb() != "create" {
			t.Fatalf("unexpected mutation %s", action.GetVerb())
		}
		if action.GetVerb() == "create" && action.GetResource().Resource != "nfsreachabilityobservations" {
			t.Fatal("mutated non-observation")
		}
		if get, ok := action.(clienttesting.GetActionImpl); ok && get.GetGetOptions().ResourceVersion != "" {
			t.Fatal("stale read RV requested")
		}
	}
}

func TestUnavailablePrerequisitesDoNotExecuteOrPublish(t *testing.T) {
	for _, missing := range []string{"checker", "guard", "PVT", "clock", "clients"} {
		t.Run(missing, func(t *testing.T) {
			r, clients, _, _, calls := testRunner(t, 0)
			switch missing {
			case "checker":
				r.deps.Executor = nil
			case "guard":
				r.deps.Guard = nil
			case "PVT":
				r.deps.PVT = nil
			case "clock":
				r.deps.Clock = nil
			case "clients":
				r.deps.Clients = nil
			}
			requireCondition(t, r.Step(context.Background()), Unavailable)
			if *calls != 0 || len(clients.Actions()) != 0 {
				t.Fatal("missing capability caused work")
			}
		})
	}
	disabled, err := New(Config{}, "", Dependencies{})
	if err != nil {
		t.Fatal(err)
	}
	requireCondition(t, disabled.Step(context.Background()), Disabled)
}

func TestBacklogIncludesOldGenerationsAndQuotaReadback(t *testing.T) {
	r, _, _, _, calls := testRunner(t, 10)
	requireCondition(t, r.Step(context.Background()), BacklogFull)
	if *calls != 0 {
		t.Fatal("full target executed")
	}
	for _, fault := range []string{"missing", "full", "unobserved"} {
		t.Run(fault, func(t *testing.T) {
			r, clients, _, _, calls := testRunner(t, 0)
			gvr := schema.GroupVersionResource{Version: "v1", Resource: "resourcequotas"}
			obj, err := clients.Tracker().Get(gvr, "release-a", "observations")
			if err != nil {
				t.Fatal(err)
			}
			q := obj.(*corev1.ResourceQuota)
			want := Unavailable
			switch fault {
			case "missing":
				if err := clients.Tracker().Delete(gvr, "release-a", "observations"); err != nil {
					t.Fatal(err)
				}
			case "full":
				q.Status.Used[quotaResource] = resource.MustParse("10000")
				want = QuotaFull
			case "unobserved":
				q.Status.Hard = nil
			}
			if fault != "missing" {
				if err := clients.Tracker().Update(gvr, q, "release-a"); err != nil {
					t.Fatal(err)
				}
			}
			requireCondition(t, r.Step(context.Background()), want)
			if *calls != 0 {
				t.Fatal("quota failure executed")
			}
		})
	}
}

func TestCheckerOutcomesDeadlineAndAuthorityChanges(t *testing.T) {
	for _, mode := range []string{"failure", "timeout", "late success", "capability error", "bucket crossed", "PVT changed", "probe generation", "node replaced", "guard canceled"} {
		t.Run(mode, func(t *testing.T) {
			r, clients, clock, pvt, _ := testRunner(t, 0)
			want := Published
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			r.deps.Executor = checkFunc(func(_ context.Context, _ Endpoint) (Outcome, error) {
				switch mode {
				case "failure":
					return Failure, nil
				case "timeout":
					return "", context.DeadlineExceeded
				case "late success":
					clock.advance(11 * time.Second)
				case "capability error":
					want = Unavailable
					return "", errors.New("private endpoint configuration")
				case "bucket crossed":
					want = IntervalClosed
					clock.advance(time.Minute)
				case "PVT changed":
					want = AuthorityChanged
					pvt.value.ResourceVersion = "2"
				case "probe generation":
					want = AuthorityChanged
					gvr := schema.GroupVersion(storage.GroupVersion).WithResource("nfsreachabilityprobes")
					obj, err := clients.Tracker().Get(gvr, "", "probe-a")
					if err != nil {
						t.Fatal(err)
					}
					p := obj.(*storage.NFSReachabilityProbe)
					p.Generation++
					if err := clients.Tracker().Update(gvr, p, ""); err != nil {
						t.Fatal(err)
					}
				case "node replaced":
					want = AuthorityChanged
					gvr := schema.GroupVersionResource{Version: "v1", Resource: "nodes"}
					obj, err := clients.Tracker().Get(gvr, "", "node-a")
					if err != nil {
						t.Fatal(err)
					}
					n := obj.(*corev1.Node)
					n.UID = "replacement"
					if err := clients.Tracker().Update(gvr, n, ""); err != nil {
						t.Fatal(err)
					}
				case "guard canceled":
					want = Unavailable
					cancel()
				}
				return Success, nil
			})
			got := r.Step(ctx)
			requireCondition(t, got, want)
			for _, action := range clients.Actions() {
				if action.GetVerb() == "create" {
					if want != Published {
						t.Fatal("failed execution published")
					}
					expected := "success"
					if mode == "failure" {
						expected = "failure"
					}
					if mode == "timeout" || mode == "late success" {
						expected = "timeout"
					}
					if action.(clienttesting.CreateAction).GetObject().(*storage.NFSReachabilityObservation).Spec.Outcome != expected {
						t.Fatal("wrong safe outcome")
					}
				}
			}
		})
	}
}

func TestAmbiguousCreateRetriesSameEvidenceAndConflictNeverOverwrites(t *testing.T) {
	for _, conflicting := range []bool{false, true} {
		t.Run(fmt.Sprint(conflicting), func(t *testing.T) {
			r, clients, clock, _, calls := testRunner(t, 0)
			first := true
			clients.PrependReactor("create", "nfsreachabilityobservations", func(action clienttesting.Action) (bool, runtime.Object, error) {
				if !first {
					return false, nil, nil
				}
				first = false
				obj := action.(clienttesting.CreateAction).GetObject().(*storage.NFSReachabilityObservation).DeepCopy()
				obj.UID = "created-ambiguous"
				if conflicting {
					obj.Spec.Outcome = "failure"
				}
				gvr := schema.GroupVersion(storage.GroupVersion).WithResource("nfsreachabilityobservations")
				if err := clients.Tracker().Create(gvr, obj, "release-a"); err != nil {
					t.Fatal(err)
				}
				return true, nil, errors.New("connection lost after server commit")
			})
			requireCondition(t, r.Step(context.Background()), PublishFailed)
			clock.advance(5 * time.Second)
			want := AlreadyObserved
			if conflicting {
				want = Conflict
			}
			requireCondition(t, r.Step(context.Background()), want)
			if *calls != 1 {
				t.Fatal("ambiguous CREATE reran checker")
			}
		})
	}
}

func TestTypedAPIFailureAndCreateQuotaDenialStayClosed(t *testing.T) {
	for _, resourceName := range []string{"nfsreachabilityprobes", "nodes", "pods", "nfsreachabilityobservations"} {
		t.Run(resourceName, func(t *testing.T) {
			r, clients, _, _, calls := testRunner(t, 0)
			clients.PrependReactor("get", resourceName, func(clienttesting.Action) (bool, runtime.Object, error) {
				return true, nil, errors.New("private error")
			})
			requireCondition(t, r.Step(context.Background()), Unavailable)
			if *calls != 0 {
				t.Fatal("API outage executed")
			}
		})
	}
	r, clients, _, _, _ := testRunner(t, 0)
	clients.PrependReactor("create", "nfsreachabilityobservations", func(clienttesting.Action) (bool, runtime.Object, error) {
		return true, nil, apierrors.NewForbidden(schema.GroupResource{Group: storage.GroupName, Resource: "nfsreachabilityobservations"}, "hidden", errors.New("quota exceeded"))
	})
	requireCondition(t, r.Step(context.Background()), PublishFailed)
}

func TestMinuteAlignmentNoCatchupBursts(t *testing.T) {
	r, _, clock, _, calls := testRunner(t, 0)
	clock.advance(17 * time.Second)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	clock.stop = cancel
	var conditions []Condition
	err := r.Run(ctx, func(result Result) { conditions = append(conditions, result.Condition) })
	if !errors.Is(err, context.Canceled) || len(clock.waits) != 3 || clock.waits[0] != 43*time.Second || clock.waits[1] != 58*time.Second || *calls != 2 {
		t.Fatalf("bad aligned schedule waits=%v calls=%d result=%v error=%v", clock.waits, *calls, conditions, err)
	}
}
