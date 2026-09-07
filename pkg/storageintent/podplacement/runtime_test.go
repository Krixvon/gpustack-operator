package podplacement

import (
	"context"
	"encoding/json"
	"errors"
	"testing"
	"time"

	workercore "gpustack.ai/gpustack/api/worker/v1alpha1"
	fixture "gpustack.ai/gpustack/internal/storageplacementtest"
	"gpustack.ai/gpustack/pkg/kubeclients/kubernetes/fake"
	"gpustack.ai/gpustack/pkg/storageintent/placementlease"
	admissionv1 "k8s.io/api/admission/v1"
	core "k8s.io/api/core/v1"
	meta "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	clienttesting "k8s.io/client-go/testing"
	"k8s.io/utils/ptr"
	"sigs.k8s.io/controller-runtime/pkg/webhook/admission"
)

func rig(t *testing.T) (*fixture.Fixture, *Runtime) {
	t.Helper()
	f := fixture.New(t)
	r, err := NewRuntime(true, f.Clients, f.Reader, f.Fence, "operator-uid")
	if err != nil {
		t.Fatal(err)
	}
	return f, r
}

func basePod(f *fixture.Fixture) *core.Pod {
	return &core.Pod{
		ObjectMeta: meta.ObjectMeta{
			Namespace: f.Raw.Namespace,
			Name:      f.Raw.Name,
			OwnerReferences: []meta.OwnerReference{{
				APIVersion: workercore.SchemeGroupVersion.String(),
				Kind:       "Instance",
				Name:       f.Raw.Name,
				UID:        f.Raw.UID,
				Controller: ptr.To(true),
			}},
		},
		Spec: core.PodSpec{
			Volumes: []core.Volume{{
				Name:         "workspace",
				VolumeSource: core.VolumeSource{PersistentVolumeClaim: &core.PersistentVolumeClaimVolumeSource{ClaimName: "pv-a"}},
			}},
			Containers: []core.Container{{
				Name:  "main",
				Image: "test-image",
				VolumeMounts: []core.VolumeMount{{
					Name:      "workspace",
					MountPath: "/workspace",
				}},
			}},
		},
	}
}

func podRequest(t *testing.T, op admissionv1.Operation, old, next *core.Pod) admission.Request {
	t.Helper()
	r := admission.Request{AdmissionRequest: admissionv1.AdmissionRequest{
		Namespace: next.Namespace,
		Name:      next.Name,
		Operation: op,
		UserInfo:  fixture.User(),
		Kind: meta.GroupVersionKind{
			Version: "v1",
			Kind:    "Pod",
		},
		Resource: meta.GroupVersionResource{
			Version:  "v1",
			Resource: "pods",
		},
	}}
	r.Object.Raw, _ = json.Marshal(next)
	if old != nil {
		r.OldObject.Raw, _ = json.Marshal(old)
	}
	return r
}

func TestRealDrainHandoffCreateAdmissionAndImmutability(t *testing.T) {
	f, r := rig(t)
	ctx := context.Background()
	h, _ := NewHandler(true, r)
	if _, err := NewRuntime(false, nil, nil, nil, ""); err != nil {
		t.Fatal(err)
	}
	if err := r.Create(ctx, f.Raw, basePod(f), func(context.Context, *core.Pod) error { t.Fatal("created without handoff"); return nil }); err == nil {
		t.Fatal("missing lease accepted")
	}
	f.Begin(t)
	f.Acknowledge(t, r)
	f.Handoff(t)
	var created *core.Pod
	if err := r.Create(ctx, f.Raw, basePod(f), func(ctx context.Context, p *core.Pod) error {
		response := h.Handle(ctx, podRequest(t, admissionv1.Create, nil, p))
		if !response.Allowed {
			t.Fatalf("real admission denied %v", response.Result)
		}
		var err error
		created, err = f.Clients.CoreV1().Pods(p.Namespace).Create(ctx, p, meta.CreateOptions{})
		return err
	}); err != nil {
		t.Fatal(err)
	}
	if created == nil || created.Annotations[GenerationKey] != "1" {
		t.Fatal("missing real CREATE")
	}
	narrowed := created.DeepCopy()
	narrowed.Spec.NodeSelector = map[string]string{"kueue-flavor": "a"}
	if !h.Handle(ctx, podRequest(t, admissionv1.Update, created, narrowed)).Allowed {
		t.Fatal("Kueue additional narrow selector denied")
	}
	widened := narrowed.DeepCopy()
	widened.Spec.NodeSelector = nil
	if h.Handle(ctx, podRequest(t, admissionv1.Update, narrowed, widened)).Allowed {
		t.Fatal("removed constraint widened eligibility")
	}
	for _, tc := range []struct {
		name   string
		mutate func(*core.Pod)
	}{
		{"owner UID", func(p *core.Pod) { p.OwnerReferences[0].UID = "new-uid" }},
		{"PVC", func(p *core.Pod) { p.Spec.Volumes[0].PersistentVolumeClaim.ClaimName = "other" }},
		{"mount", func(p *core.Pod) { p.Spec.Containers[0].VolumeMounts[0].MountPath = "/other" }},
		{"subpath", func(p *core.Pod) { p.Spec.Containers[0].VolumeMounts[0].SubPath = "escape" }},
		{"service account", func(p *core.Pod) { p.Spec.ServiceAccountName = "other" }},
		{"scheduler", func(p *core.Pod) { p.Spec.SchedulerName = "other" }},
		{"direct node", func(p *core.Pod) { p.Spec.NodeName = "node" }},
		{"OR widening", func(p *core.Pod) {
			p.Spec.Affinity.NodeAffinity.RequiredDuringSchedulingIgnoredDuringExecution.NodeSelectorTerms = append(p.Spec.Affinity.NodeAffinity.RequiredDuringSchedulingIgnoredDuringExecution.NodeSelectorTerms,
				core.NodeSelectorTerm{})
		}},
		{"forged fence", func(p *core.Pod) { p.Annotations[LeaseRVKey] = "forged" }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			p := created.DeepCopy()
			tc.mutate(p)
			if h.Handle(ctx, podRequest(t, admissionv1.Create, nil, p)).Allowed {
				t.Fatal("CREATE accepted")
			}
			if h.Handle(ctx, podRequest(t, admissionv1.Update, created, p)).Allowed {
				t.Fatal("UPDATE accepted")
			}
		})
	}
	status := created.DeepCopy()
	status.Status.Phase = core.PodRunning
	req := podRequest(t, admissionv1.Update, created, status)
	req.SubResource = "status"
	req.RequestSubResource = "status"
	f.Publication.Effective = nil // Already-running Pods are not evicted on expiry.
	if !h.Handle(ctx, req).Allowed {
		t.Fatal("unchanged running Pod status denied on proof loss")
	}
	if err := r.Create(ctx,
		f.Raw,
		basePod(f),
		func(context.Context,
			*core.Pod,
		) error {
			t.Fatal("recreated after proof loss")
			return nil
		}); err == nil {
		t.Fatal("proof loss not closed")
	}
}

func TestPendingBackendDrainRejectsNewPodCreate(t *testing.T) {
	f, r := rig(t)
	f.Begin(t)
	f.Acknowledge(t, r)
	called := false
	err := r.Create(context.Background(), f.Raw, basePod(f), func(context.Context, *core.Pod) error {
		called = true
		return nil
	})
	if err == nil || called {
		t.Fatal("Pending backend-held drain admitted a new owner Pod")
	}
}

func TestStopAndDrainWaitsForActualPodAPIReturnAndBlocksDequeue(t *testing.T) {
	f, r := rig(t)
	ctx := context.Background()
	f.Begin(t)
	f.Acknowledge(t, r)
	f.Handoff(t)
	podAPI := fake.NewSimpleClientset()
	entered := make(chan struct{})
	release := make(chan struct{})
	podAPI.PrependReactor("create", "pods", func(clienttesting.Action) (bool, runtime.Object, error) {
		close(entered)
		<-release
		return true, nil, errors.New("API completed with error")
	})
	created := make(chan error, 1)
	go func() {
		created <- r.Create(ctx, f.Raw, basePod(f), func(ctx context.Context, p *core.Pod) error {
			_, err := podAPI.CoreV1().Pods(p.Namespace).Create(ctx, p, meta.CreateOptions{})
			return err
		})
	}()
	select {
	case <-entered:
	case <-time.After(3 * time.Second):
		t.Fatal("never reached actual Pod client")
	}
	f.Begin(t)
	a, err := placementlease.NewOperatorAcknowledger(f.Clients, f.Leader, f.Fence, "operator", "operator-uid", r)
	if err != nil {
		t.Fatal(err)
	}
	acked := make(chan error, 1)
	go func() { acked <- a.Acknowledge(ctx, "instance") }()
	select {
	case err := <-acked:
		t.Fatalf("ack returned before Pod API: %v", err)
	case <-time.After(30 * time.Millisecond):
	}
	if err = r.Create(ctx,
		f.Raw,
		basePod(f),
		func(context.Context,
			*core.Pod,
		) error {
			t.Error("new queued CREATE escaped stopped gate")
			return nil
		}); err == nil {
		t.Fatal("dequeue not blocked")
	}
	close(release)
	if err = <-created; err == nil {
		t.Fatal("API error lost")
	}
	select {
	case err = <-acked:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("drain did not finish")
	}
	if _, err = f.Fence.ReadPublisherFence(ctx, "instance"); err != nil {
		t.Fatal(err)
	}
	// Only a new verified handoff epoch permits recreation after drain.
	f.Handoff(t)
	if err = r.Create(ctx, f.Raw, basePod(f), func(context.Context, *core.Pod) error { return nil }); err != nil {
		t.Fatal("fresh handoff failed resume", err)
	}
}

func TestDrainTimeoutKeepsGateClosed(t *testing.T) {
	f, r := rig(t)
	f.Begin(t)
	done, err := r.begin("instance", 1)
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if err = r.StopAndDrain(ctx, "instance"); err == nil {
		t.Fatal("cancelled drain succeeded")
	}
	done()
	if _, err = r.begin("instance", 2); err == nil {
		t.Fatal("timeout opened new requests")
	}
}
