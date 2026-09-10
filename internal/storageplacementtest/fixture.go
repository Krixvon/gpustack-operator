// Package storageplacementtest supplies explicit test-only Backend facts and a
// fake Kubernetes API with real typed clients and opaque-RV CAS. No runtime
// imports it and it is not an authenticated production Backend adapter.
package storageplacementtest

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
	worker "gpustack.ai/gpustack/api/worker/v1"
	workercore "gpustack.ai/gpustack/api/worker/v1alpha1"
	"gpustack.ai/gpustack/pkg/kubeclients/kubernetes/fake"
	"gpustack.ai/gpustack/pkg/storageintent/placementadmission"
	"gpustack.ai/gpustack/pkg/storageintent/placementlease"
	"gpustack.ai/gpustack/pkg/storageintent/placementname"
	"gpustack.ai/gpustack/pkg/storageintent/placementread"
	"gpustack.ai/gpustack/pkg/system"
	"gpustack.ai/gpustack/pkg/systemmeta"
)

type Fixture struct {
	Clients      *fake.Clientset
	Raw          *workercore.Instance
	Snapshot     *storage.NFSPlacementSnapshot
	Binding      *placementread.CurrentInstanceBinding
	Publication  placementadmission.PublicationReadback
	Reader       *placementread.Reader
	Leader       *placementlease.LeaderObserver
	Fence        *placementlease.DirectFenceObserver
	Publisher    *placementlease.Publisher
	LeaseHandler *placementlease.Handler
}

func (f *Fixture) ReadPublication(context.Context, string) (placementadmission.PublicationReadback, error) {
	p := f.Publication
	if p.Effective != nil {
		e := *p.Effective
		e.Now = time.Now().UTC().Format(time.RFC3339Nano)
		p.Effective = &e
	}
	return p, nil
}

func (f *Fixture) ReadInstance(_ context.Context, id string) (*placementread.CurrentInstanceBinding, error) {
	if f.Binding == nil || f.Binding.InstancePublicID != id {
		return nil, nil
	}
	b := *f.Binding
	return &b, nil
}

func (f *Fixture) ResolveInstance(ctx context.Context, ns, name, uid string) (*placementread.CurrentInstanceBinding, error) {
	if f.Binding == nil || f.Binding.Namespace != ns || f.Binding.Name != name || f.Binding.UID != uid {
		return nil, nil
	}
	return f.ReadInstance(ctx, f.Binding.InstancePublicID)
}

func New(t *testing.T) *Fixture {
	t.Helper()
	now := time.Now().UTC().Truncate(time.Second)
	f := &Fixture{}
	f.Raw = &workercore.Instance{
		ObjectMeta: meta.ObjectMeta{Namespace: "workload", Name: "instance-name", UID: "instance-uid", ResourceVersion: "42"},
		Spec: workercore.InstanceSpec{
			Type: "type-a",
			InstanceTemplate: workercore.InstanceTemplate{
				Image:       "test-image",
				VolumeMount: "/workspace",
			},
			Volume: workercore.InstanceVolume{Persistent: &core.LocalObjectReference{Name: "pv-a"}},
		},
		Status: workercore.InstanceStatus{Phase: "Starting"},
	}
	systemmeta.Lock(f.Raw)
	f.Raw.Spec.Resources = &workercore.InstanceResources{}
	f.Binding = &placementread.CurrentInstanceBinding{
		InstancePublicID:      "instance",
		RelationshipPublicID:  "relationship",
		Namespace:             f.Raw.Namespace,
		Name:                  f.Raw.Name,
		UID:                   string(f.Raw.UID),
		ResourceVersion:       f.Raw.ResourceVersion,
		ReservationState:      "current",
		PublicationGeneration: 1,
	}
	name, _ := placementname.CanonicalName("instance")
	s := storage.NFSPlacementSnapshotSpec{
		ContractVersion:       1,
		InstancePublicID:      "instance",
		RelationshipPublicID:  "relationship",
		PublicationGeneration: 1,
		PlacementRevision:     1,
		Phase:                 "Active",

		PodBinding: &storage.NFSPodBinding{
			Namespace:            "workload",
			ServiceAccountName:   "workload-sa",
			SchedulerName:        "default-scheduler",
			StorageBindingDigest: "sha256:test-storage",
		},

		PolicyRef: &storage.NFSPolicyReference{
			PublicID: "policy",
			Revision: 1,
		},
		ProbeRef: &storage.NFSProbeReference{
			Name:       "probe",
			UID:        "probe-uid",
			Generation: 1,
		},
		EndpointFingerprint: ptr.To("sha256:endpoint"),

		EligibleNodes: []storage.NFSEligibleNode{{
			PublicID:           "node-public",
			Name:               "node",
			UID:                "node-uid",
			IdentityLabelValue: "node-public",
			ProofObservedAt:    now.Add(-time.Second).Format(time.RFC3339),
			ProofExpiresAt:     now.Add(299 * time.Second).Format(time.RFC3339),
		}},
	}
	f.Snapshot = &storage.NFSPlacementSnapshot{
		ObjectMeta: meta.ObjectMeta{
			Namespace:       "release",
			Name:            name,
			UID:             "snapshot-uid",
			ResourceVersion: "snapshot/0042",
		},
		Spec: s,
	}
	f.Publication = placementadmission.PublicationReadback{
		InstancePublicID:      "instance",
		RelationshipPublicID:  "relationship",
		ReservationState:      "current",
		PublicationGeneration: 1,

		Committed: &placementadmission.CommittedRecord{
			Spec:            s,
			CandidateDigest: "candidate-digest",
		},
		Effective: &placementadmission.EffectiveReadback{
			ClusterPublicID:     "cluster",
			PodBinding:          *s.PodBinding,
			PolicyRef:           *s.PolicyRef,
			ProbeRef:            *s.ProbeRef,
			EndpointFingerprint: *s.EndpointFingerprint,
			EligibleNodes:       s.EligibleNodes,
		},
	}
	leader := &coordination.Lease{
		ObjectMeta: meta.ObjectMeta{
			Namespace:       "release",
			Name:            "leader.gpustack.ai",
			UID:             "leader-uid",
			ResourceVersion: "leader/1",
		},
		Spec: coordination.LeaseSpec{
			HolderIdentity:       ptr.To("operator-uid"),
			LeaseDurationSeconds: ptr.To(int32(15)),
			AcquireTime:          &meta.MicroTime{Time: now},
			RenewTime:            &meta.MicroTime{Time: now},
			LeaseTransitions:     ptr.To(int32(0)),
		},
	}
	aggregated := &worker.Instance{}
	if err := worker.Convert_v1alpha1_Instance_To_v1_Instance(f.Raw, aggregated, nil); err != nil {
		t.Fatal(err)
	}
	aggregated.Spec.StoragePlacement = placementread.Projection(s)
	f.Clients = fake.NewSimpleClientset(f.Raw, aggregated, f.Snapshot, leader,
		&core.Pod{
			ObjectMeta: meta.ObjectMeta{
				Namespace:       "release",
				Name:            "operator",
				UID:             "operator-uid",
				ResourceVersion: "operator/1",
			},
			Spec: core.PodSpec{ServiceAccountName: "operator"},
		},

		&core.Node{ObjectMeta: meta.ObjectMeta{
			Name:   "node",
			UID:    "node-uid",
			Labels: map[string]string{"storage.gpustack.ai/node-public-id": "node-public"},
		}},

		&storage.NFSReachabilityProbe{
			ObjectMeta: meta.ObjectMeta{
				Name:       "probe",
				UID:        "probe-uid",
				Generation: 1,
			},
			Spec: storage.NFSReachabilityProbeSpec{
				ContractVersion:         1,
				ClusterPublicID:         "cluster",
				PolicyRef:               *s.PolicyRef,
				EndpointFingerprint:     *s.EndpointFingerprint,
				IntervalSeconds:         60,
				TimeoutSeconds:          10,
				MaxOutstandingIntervals: 10,
				Targets: []storage.NFSProbeTarget{{
					NodePublicID:       "node-public",
					NodeName:           "node",
					NodeUID:            "node-uid",
					IdentityLabelValue: "node-public",
				}},
			},
		},

		&worker.InstancePersistentVolume{
			ObjectMeta: meta.ObjectMeta{
				Namespace:       "workload",
				Name:            "pv-a",
				UID:             "pv-uid",
				ResourceVersion: "pv/1",
			},
			Spec: worker.InstancePersistentVolumeSpec{Type: ptr.To("pvt")},
		},

		&worker.InstancePersistentVolumeType{
			ObjectMeta: meta.ObjectMeta{
				Name:            "pvt",
				UID:             "pvt-uid",
				ResourceVersion: "pvt/1",
			},
			Spec: worker.InstancePersistentVolumeTypeSpec{InstancePersistentVolumeSource: worker.InstancePersistentVolumeSource{
				NFS: &worker.NFSInstancePersistentVolumeSource{
					Server: "server",
					Share:  "/share",
				},
			}},
		},
	)
	// Upstream decoration reads settings through this once-only global. Supply
	// a settings-only empty fake so tests never touch a real cluster.
	system.LoopbackKubeClient.Configure(fake.NewSimpleClientset())
	sequence := 100
	f.Clients.PrependReactor("create", "leases", func(a clienttesting.Action) (bool, runtime.Object, error) {
		l := a.(clienttesting.CreateAction).GetObject().(*coordination.Lease)
		sequence++
		l.UID = "placement-uid"
		l.ResourceVersion = "opaque/" + strconv.Itoa(sequence)
		return false, nil, nil
	})
	f.Clients.PrependReactor("update", "leases", func(a clienttesting.Action) (bool, runtime.Object, error) {
		l := a.(clienttesting.UpdateAction).GetObject().(*coordination.Lease)
		old, err := f.Clients.Tracker().Get(a.GetResource(), l.Namespace, l.Name)
		if err != nil {
			return true, nil, err
		}
		if old.(*coordination.Lease).ResourceVersion != l.ResourceVersion {
			return true, nil, apierrors.NewConflict(schema.GroupResource{Group: "coordination.k8s.io", Resource: "leases"}, l.Name, errors.New("CAS"))
		}
		sequence++
		l.ResourceVersion = "opaque/" + strconv.Itoa(sequence)
		return false, nil, nil
	})
	var err error
	f.Reader, err = placementread.NewReader(f.Clients, f, "release")
	if err != nil {
		t.Fatal(err)
	}
	f.Leader,
		err = placementlease.NewLeaderObserver(placementlease.LeaderConfig{
		Namespace:              "release",
		Name:                   leader.Name,
		OperatorNamespace:      "release",
		OperatorServiceAccount: "operator",
		Duration:               15 * time.Second,
	},
		f.Clients)
	if err != nil {
		t.Fatal(err)
	}
	ctx := context.Background()
	if err = f.Leader.Observe(ctx); err != nil {
		t.Fatal(err)
	}
	leader.Spec.RenewTime = &meta.MicroTime{Time: now.Add(time.Microsecond)}
	if _, err = f.Clients.CoordinationV1().Leases("release").Update(ctx, leader, meta.UpdateOptions{}); err != nil {
		t.Fatal(err)
	}
	if err = f.Leader.Observe(ctx); err != nil {
		t.Fatal(err)
	}
	f.Fence, err = placementlease.NewDirectFenceObserver(f.Clients, f.Leader)
	if err != nil {
		t.Fatal(err)
	}
	f.Publisher, err = placementlease.NewPublisher(f.Clients, f.Leader)
	if err != nil {
		t.Fatal(err)
	}
	f.LeaseHandler,
		err = placementlease.NewHandler(placementlease.Config{
		Enabled:         true,
		Namespace:       "release",
		BackendUsername: "system:serviceaccount:backend:publisher",
	},
		placementlease.Dependencies{
			Clients:   f.Clients,
			Leader:    f.Leader,
			Backend:   f,
			Publisher: f.Fence,
			Instances: f.Reader,
			Operator:  f.Fence,
		})
	if err != nil {
		t.Fatal(err)
	}
	return f
}

func (f *Fixture) Begin(t *testing.T) {
	t.Helper()
	ctx := context.Background()
	if err := f.Fence.Observe(ctx, "instance"); err != nil {
		t.Fatal(err)
	}
	if err := f.Publisher.Begin(ctx, "instance", f.Publication.PublicationGeneration); err != nil {
		t.Fatal(err)
	}
	if err := f.Fence.Observe(ctx, "instance"); err != nil {
		t.Fatal(err)
	}
}

func (f *Fixture) Acknowledge(t *testing.T, d placementlease.PodRequestDrainer) {
	t.Helper()
	a, err := placementlease.NewOperatorAcknowledger(f.Clients, f.Leader, f.Fence, "operator", "operator-uid", d)
	if err != nil {
		t.Fatal(err)
	}
	if err = a.Acknowledge(context.Background(), "instance"); err != nil {
		t.Fatal(err)
	}
	if _, err = f.Fence.ReadPublisherFence(context.Background(), "instance"); err != nil {
		t.Fatal(err)
	}
}

func (f *Fixture) Handoff(t *testing.T) {
	t.Helper()
	ctx := context.Background()
	old, err := f.Clients.CoordinationV1().Leases("release").Get(ctx, f.Snapshot.Name, meta.GetOptions{})
	if err != nil {
		t.Fatal(err)
	}
	e, _ := strconv.ParseInt(old.Annotations[placementlease.EpochKey], 10, 64)
	next := old.DeepCopy()
	next.Annotations = map[string]string{placementlease.EpochKey: strconv.FormatInt(e+1, 10)}
	next.Spec.HolderIdentity = ptr.To("operator/operator-uid")
	next.Spec.RenewTime = &meta.MicroTime{Time: time.Now().UTC().Truncate(time.Microsecond)}
	req := Request(t, admissionv1.Update, old, next, auth.UserInfo{Username: "system:serviceaccount:backend:publisher"})
	if result := f.LeaseHandler.Handle(ctx, req); !result.Allowed {
		t.Fatal("handoff admission rejected", result.Result)
	}
	if _, err = f.Clients.CoordinationV1().Leases("release").Update(ctx, next, meta.UpdateOptions{}); err != nil {
		t.Fatal(err)
	}
	if _, err = f.Fence.ReadOperatorFence(ctx, "instance"); err != nil {
		t.Fatal(err)
	}
}

func User() auth.UserInfo {
	return auth.UserInfo{
		Username: "system:serviceaccount:release:operator",
		Extra: map[string]auth.ExtraValue{
			serviceaccount.PodNameKey: {"operator"},
			serviceaccount.PodUIDKey:  {"operator-uid"},
		},
	}
}

func Request(t *testing.T, op admissionv1.Operation, old, next *coordination.Lease, u auth.UserInfo) admission.Request {
	t.Helper()
	r := admission.Request{AdmissionRequest: admissionv1.AdmissionRequest{
		Namespace: next.Namespace,
		Name:      next.Name,
		Operation: op,
		UserInfo:  u,
		Kind: meta.GroupVersionKind{
			Group:   "coordination.k8s.io",
			Version: "v1",
			Kind:    "Lease",
		},
		Resource: meta.GroupVersionResource{
			Group:    "coordination.k8s.io",
			Version:  "v1",
			Resource: "leases",
		},
	}}
	r.Object.Raw, _ = json.Marshal(next)
	r.OldObject.Raw, _ = json.Marshal(old)
	return r
}
