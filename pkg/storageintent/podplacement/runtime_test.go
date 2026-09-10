package podplacement

import (
	"context"
	"encoding/json"
	"errors"
	"testing"
	"time"

	admissionv1 "k8s.io/api/admission/v1"
	core "k8s.io/api/core/v1"
	meta "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	clienttesting "k8s.io/client-go/testing"
	"k8s.io/utils/ptr"
	"sigs.k8s.io/controller-runtime/pkg/webhook/admission"

	storage "gpustack.ai/gpustack/api/storageintent/v1alpha1"
	workercore "gpustack.ai/gpustack/api/worker/v1alpha1"
	fixture "gpustack.ai/gpustack/internal/storageplacementtest"
	"gpustack.ai/gpustack/pkg/kubeclients/kubernetes/fake"
	"gpustack.ai/gpustack/pkg/storageintent/placementadmission"
	"gpustack.ai/gpustack/pkg/storageintent/placementlease"
	"gpustack.ai/gpustack/pkg/storageintent/placementread"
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

func TestCurrentPlacementDegradesRecoversAndRejectsStaleCreate(t *testing.T) {
	f, r := rig(t)
	ctx := context.Background()
	h, err := NewHandler(true, r)
	if err != nil {
		t.Fatal(err)
	}
	f.Begin(t)
	f.Acknowledge(t, r)
	f.Handoff(t)

	var stale *core.Pod
	if err = r.Create(ctx, f.Raw, basePod(f), func(_ context.Context, p *core.Pod) error {
		stale = p.DeepCopy()
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	if stale == nil || stale.Annotations[GenerationKey] != "1" || stale.Annotations[RevisionKey] != "1" {
		t.Fatal("generation 1 Pod identity unavailable")
	}
	assertPodCount := func(want int) {
		t.Helper()
		pods, listErr := f.Clients.CoreV1().Pods("workload").List(ctx, meta.ListOptions{})
		if listErr != nil || len(pods.Items) != want {
			t.Fatalf("workload Pod count = %d, err = %v; want %d", len(pods.Items), listErr, want)
		}
	}
	assertPodCount(0)

	f.Publication.Effective = nil
	called := 0
	if err = r.Create(ctx, f.Raw, basePod(f), func(context.Context, *core.Pod) error {
		called++
		return nil
	}); err == nil || called != 0 {
		t.Fatal("degraded current placement admitted a new Pod")
	}
	if h.Handle(ctx, podRequest(t, admissionv1.Create, nil, stale)).Allowed {
		t.Fatal("generation 1 Pod admitted after proof loss")
	}
	assertPodCount(0)

	priorSpec := f.Snapshot.Spec
	pending := f.Snapshot.DeepCopy()
	pending.ResourceVersion = "snapshot/0043"
	pending.Spec.PublicationGeneration = 2
	pending.Spec.Phase = "Pending"
	pending.Spec.PlacementRevision = 1
	pending.Spec.CandidatePlacementRevision = ptr.To(int64(2))
	pending.Spec.CandidateDigest = ptr.To("candidate-digest-2")
	pending.Spec.PodBinding = nil
	pending.Spec.PolicyRef = nil
	pending.Spec.ProbeRef = nil
	pending.Spec.EndpointFingerprint = nil
	pending.Spec.EligibleNodes = nil
	f.Snapshot, err = f.Clients.StorageIntentV1alpha1().NFSPlacementSnapshots("release").Update(ctx, pending, meta.UpdateOptions{})
	if err != nil {
		t.Fatal(err)
	}
	f.Publication.PublicationGeneration = 2
	f.Publication.Pending = &placementadmission.PendingRecord{
		PriorRevision:     1,
		PriorDigest:       "candidate-digest",
		CandidateRevision: 2,
		CandidateDigest:   "candidate-digest-2",
	}
	f.Binding.PublicationGeneration = 2
	called = 0
	if err = r.Create(ctx, f.Raw, basePod(f), func(context.Context, *core.Pod) error {
		called++
		return nil
	}); err == nil || called != 0 {
		t.Fatal("Pending generation 2 admitted a new Pod")
	}

	f.Begin(t)
	f.Acknowledge(t, r)
	probe, err := f.Clients.StorageIntentV1alpha1().NFSReachabilityProbes().Get(ctx, "probe", meta.GetOptions{})
	if err != nil {
		t.Fatal(err)
	}
	probe.Generation = 2
	probe.ResourceVersion = "probe/2"
	probe, err = f.Clients.StorageIntentV1alpha1().NFSReachabilityProbes().Update(ctx, probe, meta.UpdateOptions{})
	if err != nil {
		t.Fatal(err)
	}
	active := f.Snapshot.DeepCopy()
	active.ResourceVersion = "snapshot/0044"
	active.Spec = priorSpec
	active.Spec.PublicationGeneration = 2
	active.Spec.PlacementRevision = 2
	active.Spec.Phase = "Active"
	active.Spec.CandidatePlacementRevision = nil
	active.Spec.CandidateDigest = nil
	active.Spec.ProbeRef = &storage.NFSProbeReference{
		Name:       probe.Name,
		UID:        string(probe.UID),
		Generation: probe.Generation,
	}
	oldSnapshotUID := f.Snapshot.UID
	f.Snapshot, err = f.Clients.StorageIntentV1alpha1().NFSPlacementSnapshots("release").Update(ctx, active, meta.UpdateOptions{})
	if err != nil || f.Snapshot.UID != oldSnapshotUID {
		t.Fatalf("generation 2 snapshot replacement failed: %v", err)
	}
	f.Publication.Pending = nil
	f.Publication.Committed = &placementadmission.CommittedRecord{
		Spec:            f.Snapshot.Spec,
		CandidateDigest: "candidate-digest-2",
	}
	f.Publication.Effective = &placementadmission.EffectiveReadback{
		ClusterPublicID:     "cluster",
		PodBinding:          *f.Snapshot.Spec.PodBinding,
		PolicyRef:           *f.Snapshot.Spec.PolicyRef,
		ProbeRef:            *f.Snapshot.Spec.ProbeRef,
		EndpointFingerprint: *f.Snapshot.Spec.EndpointFingerprint,
		EligibleNodes:       f.Snapshot.Spec.EligibleNodes,
	}
	joined, err := f.Clients.WorkerV1().Instances(f.Raw.Namespace).Get(ctx, f.Raw.Name, meta.GetOptions{})
	if err != nil {
		t.Fatal(err)
	}
	joined.Spec.StoragePlacement = placementread.Projection(f.Snapshot.Spec)
	if _, err = f.Clients.WorkerV1().Instances(f.Raw.Namespace).Update(ctx, joined, meta.UpdateOptions{}); err != nil {
		t.Fatal(err)
	}
	f.Handoff(t)

	var created *core.Pod
	if err = r.Create(ctx, f.Raw, basePod(f), func(ctx context.Context, p *core.Pod) error {
		response := h.Handle(ctx, podRequest(t, admissionv1.Create, nil, p))
		if !response.Allowed {
			t.Fatalf("generation 2 admission denied: %v", response.Result)
		}
		created, err = f.Clients.CoreV1().Pods(p.Namespace).Create(ctx, p, meta.CreateOptions{})
		return err
	}); err != nil {
		t.Fatal(err)
	}
	if created == nil || created.Annotations[GenerationKey] != "2" || created.Annotations[RevisionKey] != "2" {
		t.Fatal("generation 2 Pod identity unavailable")
	}
	assertPodCount(1)
	if h.Handle(ctx, podRequest(t, admissionv1.Create, nil, stale)).Allowed {
		t.Fatal("stale generation 1 Pod revived after generation 2 recovery")
	}
	assertPodCount(1)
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

func TestNodePinKeepsNFSPlacementFence(t *testing.T) {
	f, r := rig(t)
	f.Begin(t)
	f.Acknowledge(t, r)
	f.Handoff(t)
	ctx := context.Background()
	h, err := NewHandler(true, r)
	if err != nil {
		t.Fatal(err)
	}
	pod := basePod(f)
	// The Instance renderer uses a hostname selector, never Pod.spec.nodeName.
	pod.Spec.NodeSelector = map[string]string{core.LabelHostname: "pinned-node"}
	if err := r.Create(ctx, f.Raw, pod, func(ctx context.Context, p *core.Pod) error {
		if p.Spec.NodeSelector[core.LabelHostname] != "pinned-node" || p.Spec.NodeName != "" {
			t.Fatal("scheduler-mediated pin was lost")
		}
		if !h.Handle(ctx, podRequest(t, admissionv1.Create, nil, p)).Allowed {
			t.Fatal("pin plus authoritative identity fence rejected")
		}
		mutations := []struct {
			name   string
			change func(*core.Pod)
		}{
			{"remove fence", func(p *core.Pod) { p.Spec.Affinity = nil }},
			{"direct bind", func(p *core.Pod) { p.Spec.NodeName = "pinned-node" }},
			{"foreign identity", func(p *core.Pod) { p.Spec.NodeSelector[IdentityLabel] = "unauthorized" }},
		}
		for _, tc := range mutations {
			t.Run(tc.name, func(t *testing.T) {
				changed := p.DeepCopy()
				tc.change(changed)
				if h.Handle(ctx, podRequest(t, admissionv1.Create, nil, changed)).Allowed {
					t.Fatal("node pin bypassed authority fence")
				}
			})
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
}
