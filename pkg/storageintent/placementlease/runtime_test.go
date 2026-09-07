package placementlease

import (
	"context"
	"encoding/json"
	"errors"
	"strconv"
	"testing"
	"time"

	admissionv1 "k8s.io/api/admission/v1"
	auth "k8s.io/api/authentication/v1"
	coordination "k8s.io/api/coordination/v1"
	core "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	meta "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apiserver/pkg/authentication/serviceaccount"
	clienttesting "k8s.io/client-go/testing"
	"k8s.io/utils/ptr"
	"sigs.k8s.io/controller-runtime/pkg/webhook/admission"

	storage "gpustack.ai/gpustack/api/storageintent/v1alpha1"
	"gpustack.ai/gpustack/pkg/kubeclients/kubernetes/fake"
	"gpustack.ai/gpustack/pkg/storageintent/placementadmission"
	"gpustack.ai/gpustack/pkg/storageintent/placementname"
)

type publicationFunc func(context.Context, string) (placementadmission.PublicationReadback, error)

func (f publicationFunc) ReadPublication(c context.Context, id string) (placementadmission.PublicationReadback, error) {
	return f(c, id)
}

type rig struct {
	clients     *fake.Clientset
	observer    *LeaderObserver
	publisher   *Publisher
	handler     *Handler
	clock       time.Time
	leader      *coordination.Lease
	publication placementadmission.PublicationReadback
}

func newRig(t *testing.T) *rig {
	t.Helper()
	r := &rig{clock: time.Date(2026, 9, 7, 0, 0, 0, 0, time.UTC)}
	r.leader = &coordination.Lease{ObjectMeta: meta.ObjectMeta{Namespace: "release", Name: "leader.gpustack.ai", UID: "election-uid", ResourceVersion: "1"}, Spec: coordination.LeaseSpec{
		HolderIdentity: ptr.To("pod-uid"), LeaseDurationSeconds: ptr.To(int32(12)), AcquireTime: &meta.MicroTime{Time: r.clock}, RenewTime: &meta.MicroTime{Time: r.clock}, LeaseTransitions: ptr.To(int32(0)),
	}}
	pod := &core.Pod{ObjectMeta: meta.ObjectMeta{Namespace: "release", Name: "operator-0", UID: "pod-uid", ResourceVersion: "pod-rv"}, Spec: core.PodSpec{ServiceAccountName: "operator"}}
	other := pod.DeepCopy()
	other.Name = "operator-1"
	other.UID = "other-pod-uid"
	r.clients = fake.NewSimpleClientset(r.leader, pod, other)
	var sequence int
	r.clients.PrependReactor("create", "leases", func(action clienttesting.Action) (bool, runtime.Object, error) {
		l := action.(clienttesting.CreateAction).GetObject().(*coordination.Lease)
		sequence++
		l.UID = "placement-uid"
		l.ResourceVersion = "rv/" + strconv.Itoa(sequence)
		return false, nil, nil
	})
	r.clients.PrependReactor("update", "leases", func(action clienttesting.Action) (bool, runtime.Object, error) {
		l := action.(clienttesting.UpdateAction).GetObject().(*coordination.Lease)
		old, err := r.clients.Tracker().Get(action.GetResource(), l.Namespace, l.Name)
		if err != nil {
			return true, nil, err
		}
		if old.(*coordination.Lease).ResourceVersion != l.ResourceVersion {
			return true, nil, apierrors.NewConflict(schema.GroupResource{Group: "coordination.k8s.io", Resource: "leases"}, l.Name, errors.New("stale CAS"))
		}
		sequence++
		l.ResourceVersion = "rv/" + strconv.Itoa(sequence)
		return false, nil, nil
	})
	var err error
	r.observer, err = NewLeaderObserver(LeaderConfig{
		Namespace: "release", Name: "leader.gpustack.ai", OperatorNamespace: "release",
		OperatorServiceAccount: "operator", Duration: 12 * time.Second,
	}, r.clients)
	if err != nil {
		t.Fatal(err)
	}
	r.observer.now = func() time.Time { return r.clock }
	r.publisher, err = NewPublisher(r.clients, r.observer)
	if err != nil {
		t.Fatal(err)
	}
	r.publisher.now = func() time.Time { return r.clock }
	r.publication = placementadmission.PublicationReadback{InstancePublicID: "instance", PublicationGeneration: 1, ReservationState: "reserved"}
	r.handler, err = NewHandler(Config{true, "release", "system:serviceaccount:backend:publisher"}, Dependencies{r.clients, r.observer, publicationFunc(func(_ context.Context, id string) (placementadmission.PublicationReadback, error) {
		return r.publication, nil
	}), r.publisher, nil, nil})
	if err != nil {
		t.Fatal(err)
	}
	return r
}

func (r *rig) fresh(t *testing.T) {
	t.Helper()
	if err := r.observer.Observe(context.Background()); err != nil {
		t.Fatal(err)
	}
	r.clock = r.clock.Add(time.Second)
	r.leader.Spec.RenewTime = &meta.MicroTime{Time: r.clock}
	l, err := r.clients.CoordinationV1().Leases("release").Update(context.Background(), r.leader, meta.UpdateOptions{})
	if err != nil {
		t.Fatal(err)
	}
	r.leader = l
	if err := r.observer.Observe(context.Background()); err != nil {
		t.Fatal(err)
	}
}

func user(name, uid string) auth.UserInfo {
	return auth.UserInfo{Username: "system:serviceaccount:release:operator", Extra: map[string]auth.ExtraValue{serviceaccount.PodNameKey: {name}, serviceaccount.PodUIDKey: {uid}}}
}

func marshal(t *testing.T, v any) []byte {
	t.Helper()
	b, err := json.Marshal(v)
	if err != nil {
		t.Fatal(err)
	}
	return b
}

func request(t *testing.T, op admissionv1.Operation, old, next *coordination.Lease, u auth.UserInfo) admission.Request {
	t.Helper()
	obj := next
	if obj == nil {
		obj = old
	}
	r := admission.Request{AdmissionRequest: admissionv1.AdmissionRequest{
		Namespace: obj.Namespace, Name: obj.Name, Operation: op, UserInfo: u,
		Kind: meta.GroupVersionKind{Group: "coordination.k8s.io", Version: "v1", Kind: "Lease"}, Resource: meta.GroupVersionResource{Group: "coordination.k8s.io", Version: "v1", Resource: "leases"},
	}}
	if next != nil {
		r.Object.Raw = marshal(t, next)
	}
	if old != nil {
		r.OldObject.Raw = marshal(t, old)
	}
	return r
}

func (r *rig) placement(t *testing.T) *coordination.Lease {
	t.Helper()
	name, _ := placementname.CanonicalName("instance")
	l, err := r.clients.CoordinationV1().Leases("release").Get(context.Background(), name, meta.GetOptions{})
	if err != nil {
		t.Fatal(err)
	}
	return l
}

func (r *rig) ack(t *testing.T) {
	t.Helper()
	old := r.placement(t)
	q, err := selectedRequest(old.Annotations)
	if err != nil {
		t.Fatal(err)
	}
	a := Acknowledgement{holder(old), q.FenceEpoch, string(old.UID), "pod-uid", q.RequestID, old.ResourceVersion, q.TargetPublicationGeneration}
	next := old.DeepCopy()
	next.Annotations[AckKey], err = EncodeAcknowledgement(a)
	if err != nil {
		t.Fatal(err)
	}
	response := r.handler.Handle(context.Background(), request(t, admissionv1.Update, old, next, user("operator-0", "pod-uid")))
	if !response.Allowed {
		t.Fatal(response.Result)
	}
	if _, err := r.clients.CoordinationV1().Leases("release").Update(context.Background(), next, meta.UpdateOptions{}); err != nil {
		t.Fatal(err)
	}
}

func TestLeaderObserverColdFreshAndContinuity(t *testing.T) {
	r := newRig(t)
	if _, _, err := r.observer.Current(context.Background()); err == nil {
		t.Fatal("cold record treated as fresh")
	}
	r.fresh(t)
	if _, p, err := r.observer.Current(context.Background()); err != nil || p.UID != "pod-uid" {
		t.Fatal("renewal was not verified", err)
	}
	r.clock = r.clock.Add(5 * time.Second)
	if _, _, err := r.observer.Current(context.Background()); err == nil {
		t.Fatal("gap retained freshness")
	}
	r.fresh(t)
	r.clients.PrependReactor("get", "leases", func(clienttesting.Action) (bool, runtime.Object, error) {
		return true, nil, errors.New("API unavailable")
	})
	if err := r.observer.Observe(context.Background()); err == nil || r.observer.lease != nil {
		t.Fatal("API failure retained receipt")
	}
}

func TestLeaderNativeLifecycleAndPodBinding(t *testing.T) {
	for _, tc := range []struct {
		name   string
		modify func(*coordination.Lease)
		who    auth.UserInfo
		allow  bool
	}{
		{"renew", func(l *coordination.Lease) {
			l.Spec.RenewTime = &meta.MicroTime{Time: l.Spec.RenewTime.Add(time.Second)}
		}, user("operator-0", "pod-uid"), true},
		{"release", func(l *coordination.Lease) {
			l.Spec.HolderIdentity = ptr.To("")
			l.Spec.LeaseDurationSeconds = ptr.To(int32(1))
			l.Spec.AcquireTime = &meta.MicroTime{Time: l.Spec.AcquireTime.Add(time.Second)}
		}, user("operator-0", "pod-uid"), true},
		{"forged UID", func(*coordination.Lease) {}, user("operator-0", "other-pod-uid"), false},
		{"missing bound extra", func(*coordination.Lease) {}, auth.UserInfo{Username: "system:serviceaccount:release:operator"}, false},
		{"other replica renew", func(*coordination.Lease) {}, user("operator-1", "other-pod-uid"), false},
		{"wrong configured duration", func(l *coordination.Lease) { l.Spec.LeaseDurationSeconds = ptr.To(int32(15)) }, user("operator-0", "pod-uid"), false},
		{"unexpected annotation", func(l *coordination.Lease) { l.Annotations = map[string]string{"extra": "x"} }, user("operator-0", "pod-uid"), false},
		{"transition churn", func(l *coordination.Lease) { l.Spec.LeaseTransitions = ptr.To(int32(1)) }, user("operator-0", "pod-uid"), false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			r := newRig(t)
			next := r.leader.DeepCopy()
			tc.modify(next)
			got := r.handler.Handle(context.Background(), request(t, admissionv1.Update, r.leader, next, tc.who))
			if got.Allowed != tc.allow {
				t.Fatal(got.Result)
			}
		})
	}
	// A forged ancient renewTime cannot shorten the monotonic takeover window.
	r := newRig(t)
	r.leader.Spec.RenewTime = &meta.MicroTime{Time: r.clock.Add(-time.Hour)}
	if err := r.clients.Tracker().Update(coordination.SchemeGroupVersion.WithResource("leases"), r.leader, "release"); err != nil {
		t.Fatal(err)
	}
	if err := r.observer.Observe(context.Background()); err != nil {
		t.Fatal(err)
	}
	next := r.leader.DeepCopy()
	next.Spec.HolderIdentity = ptr.To("other-pod-uid")
	next.Spec.LeaseTransitions = ptr.To(int32(1))
	req := request(t, admissionv1.Update, r.leader, next, user("operator-1", "other-pod-uid"))
	if r.handler.Handle(context.Background(), req).Allowed {
		t.Fatal("cold takeover")
	}
	for range 4 {
		r.clock = r.clock.Add(3 * time.Second)
		if err := r.observer.Observe(context.Background()); err != nil {
			t.Fatal(err)
		}
	}
	if !r.handler.Handle(context.Background(), req).Allowed {
		t.Fatal("continuous full-window takeover denied")
	}
	r.clock = r.clock.Add(5 * time.Second)
	if r.handler.Handle(context.Background(), req).Allowed {
		t.Fatal("interrupted observation allowed takeover")
	}
}

func TestPublisherActualCASAckRenewAndRestart(t *testing.T) {
	r := newRig(t)
	r.fresh(t)
	if err := r.publisher.Begin(context.Background(), "instance", 1); err != nil {
		t.Fatal(err)
	}
	first := r.placement(t)
	r.ack(t)
	f, err := r.publisher.ReadPublisherFence(context.Background(), "instance")
	if err != nil {
		t.Fatal(err)
	}
	if f.Request.RequestResourceVersion != first.ResourceVersion || f.Acknowledgement.OperatorPodUID != "pod-uid" || f.Lease.ResourceVersion == first.ResourceVersion {
		t.Fatal("lost CAS lineage")
	}
	r.clock = r.clock.Add(2 * time.Second)
	if err := r.publisher.Renew(context.Background(), "instance"); err != nil {
		t.Fatal(err)
	}
	if _, err := r.publisher.ReadPublisherFence(context.Background(), "instance"); err != nil {
		t.Fatal(err)
	}
	second, _ := NewPublisher(r.clients, r.observer)
	second.now = func() time.Time { return r.clock }
	if _, err := second.ReadPublisherFence(context.Background(), "instance"); err == nil {
		t.Fatal("restart reused existing ack")
	}
	if err := second.Begin(context.Background(), "instance", 1); err != nil {
		t.Fatal(err)
	}
	l := r.placement(t)
	if l.Annotations[EpochKey] != "2" || l.Annotations[AckKey] != "" || l.Annotations[RequestIDKey] == first.Annotations[RequestIDKey] {
		t.Fatal("restart did not invalidate epoch")
	}
	if _, err := r.publisher.ReadPublisherFence(context.Background(), "instance"); err == nil {
		t.Fatal("prior session accepted new epoch")
	}
}

func TestAckDeadlineAndMutationRejections(t *testing.T) {
	for _, tc := range []struct {
		name   string
		modify func(*rig, *coordination.Lease, *Acknowledgement)
	}{
		{"late", func(r *rig, _ *coordination.Lease, _ *Acknowledgement) {
			r.clock = r.clock.Add(8*time.Second + time.Nanosecond)
		}},
		{"wrong request RV", func(_ *rig, _ *coordination.Lease, a *Acknowledgement) { a.RequestResourceVersion = "fake" }},
		{"wrong epoch", func(_ *rig, _ *coordination.Lease, a *Acknowledgement) { a.FenceEpoch++ }},
		{"wrong leader", func(_ *rig, _ *coordination.Lease, a *Acknowledgement) { a.OperatorPodUID = "other-pod-uid" }},
		{"spec mutation", func(_ *rig, l *coordination.Lease, _ *Acknowledgement) {
			l.Spec.AcquireTime = &meta.MicroTime{Time: time.Now()}
		}},
		{"unknown annotation", func(_ *rig, l *coordination.Lease, _ *Acknowledgement) { l.Annotations["surprise"] = "x" }},
		{"missing private session", func(r *rig, _ *coordination.Lease, _ *Acknowledgement) { r.handler.deps.Publisher = nil }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			r := newRig(t)
			r.fresh(t)
			if err := r.publisher.Begin(context.Background(), "instance", 1); err != nil {
				t.Fatal(err)
			}
			old := r.placement(t)
			q, _ := selectedRequest(old.Annotations)
			a := Acknowledgement{holder(old), q.FenceEpoch, string(old.UID), "pod-uid", q.RequestID, old.ResourceVersion, q.TargetPublicationGeneration}
			next := old.DeepCopy()
			tc.modify(r, next, &a)
			var err error
			next.Annotations[AckKey], err = EncodeAcknowledgement(a)
			if err != nil {
				t.Fatal(err)
			}
			if r.handler.Handle(context.Background(), request(t, admissionv1.Update, old, next, user("operator-0", "pod-uid"))).Allowed {
				t.Fatal("accepted invalid ack")
			}
		})
	}
}

func TestTerminalDeleteRequiresExactPreconditionsAndAbsence(t *testing.T) {
	r := newRig(t)
	r.fresh(t)
	if err := r.publisher.Begin(context.Background(), "instance", 1); err != nil {
		t.Fatal(err)
	}
	r.ack(t)
	if _, err := r.publisher.ReadPublisherFence(context.Background(), "instance"); err != nil {
		t.Fatal(err)
	}
	old := r.placement(t)
	req := request(t, admissionv1.Delete, old, nil, auth.UserInfo{Username: r.handler.config.BackendUsername})
	r.publication.ReservationState = "terminal"
	r.publication.Committed = &placementadmission.CommittedRecord{Spec: storage.NFSPlacementSnapshotSpec{Phase: "Terminal"}}
	if r.handler.Handle(context.Background(), req).Allowed {
		t.Fatal("DELETE lacks CAS")
	}
	req.Options.Raw = marshal(t, meta.DeleteOptions{Preconditions: &meta.Preconditions{UID: ptr.To(old.UID), ResourceVersion: ptr.To(old.ResourceVersion)}})
	if !r.handler.Handle(context.Background(), req).Allowed {
		t.Fatal("terminal delete denied")
	}
	s := &storage.NFSPlacementSnapshot{ObjectMeta: meta.ObjectMeta{Name: old.Name, Namespace: old.Namespace}}
	if _, err := r.clients.StorageIntentV1alpha1().NFSPlacementSnapshots("release").Create(context.Background(), s, meta.CreateOptions{}); err != nil {
		t.Fatal(err)
	}
	if r.handler.Handle(context.Background(), req).Allowed {
		t.Fatal("delete while Snapshot remains")
	}
}

func TestDisabledAndMissingAuthority(t *testing.T) {
	h, err := NewHandler(Config{}, Dependencies{})
	if err != nil || h != nil || h.HTTPWebhook() != nil {
		t.Fatal("default enabled")
	}
	r := newRig(t)
	name, _ := placementname.CanonicalName("instance")
	a, _ := RequestAnnotations(Request{1, 1, "random"})
	l := &coordination.Lease{ObjectMeta: meta.ObjectMeta{Name: name, Namespace: "release", Annotations: a}, Spec: coordination.LeaseSpec{HolderIdentity: ptr.To("backend-publisher/instance"), LeaseDurationSeconds: ptr.To(int32(30)), RenewTime: &meta.MicroTime{Time: r.clock}}}
	req := request(t, admissionv1.Create, nil, l, auth.UserInfo{Username: r.handler.config.BackendUsername})
	if !r.handler.Handle(context.Background(), req).Allowed {
		t.Fatal("valid initial request denied")
	}
	r.handler.deps.Backend = nil
	if r.handler.Handle(context.Background(), req).Allowed {
		t.Fatal("missing durable Backend authority allowed")
	}
}
