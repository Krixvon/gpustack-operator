package placementread_test

import (
	"context"
	"testing"

	core "k8s.io/api/core/v1"
	meta "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	clienttesting "k8s.io/client-go/testing"

	workercore "gpustack.ai/gpustack/api/worker/v1alpha1"
	fixture "gpustack.ai/gpustack/internal/storageplacementtest"
)

func TestDurableBindingRawJoinAndFailClosed(t *testing.T) {
	for _, tc := range []struct {
		name   string
		mutate func(*fixture.Fixture)
	}{
		{"missing binding", func(f *fixture.Fixture) { f.Binding = nil }},
		{"new raw UID", func(f *fixture.Fixture) {
			n := f.Raw.DeepCopy()
			n.UID = "new"
			_ = f.Clients.Tracker().Update(workercore.SchemeGroupVersion.WithResource("instances"), n, n.Namespace)
		}},
		{"raw RV changed", func(f *fixture.Fixture) {
			n := f.Raw.DeepCopy()
			n.ResourceVersion = "next"
			_ = f.Clients.Tracker().Update(workercore.SchemeGroupVersion.WithResource("instances"), n, n.Namespace)
		}},
		{"proof unavailable", func(f *fixture.Fixture) { f.Publication.Effective = nil }},
		{"DB Pending", func(f *fixture.Fixture) { f.Publication.ReservationState = "reserved" }},
		{"node UID changed", func(f *fixture.Fixture) {
			_ = f.Clients.Tracker().Update(core.SchemeGroupVersion.WithResource("nodes"),
				&core.Node{ObjectMeta: meta.ObjectMeta{
					Name:   "node",
					UID:    "other",
					Labels: map[string]string{"storage.gpustack.ai/node-public-id": "node-public"},
				}},
				"")
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := fixture.New(t)
			if _, err := f.Reader.Read(context.Background(), "instance"); err != nil {
				t.Fatal("baseline", err)
			}
			tc.mutate(f)
			if _, err := f.Reader.Read(context.Background(), "instance"); err == nil {
				t.Fatal("invalid read accepted")
			}
		})
	}
	f := fixture.New(t)
	f.Clients.PrependReactor("get", "instances", func(a clienttesting.Action) (bool, runtime.Object, error) {
		if a.GetResource().Version != "v1alpha1" {
			t.Fatal("join recursed through aggregated API")
		}
		if a.(clienttesting.GetActionImpl).GetGetOptions().ResourceVersion != "" {
			t.Fatal("non-most-current read")
		}
		return false, nil, nil
	})
	got, err := f.Reader.Resolve(context.Background(), f.Raw.Namespace, f.Raw.Name, string(f.Raw.UID))
	if err != nil || got.Placement.BackendKind != "nfs" {
		t.Fatal(err)
	}
	if _, err = f.Reader.Resolve(context.Background(), f.Raw.Namespace, f.Raw.Name, "old-uid"); err == nil {
		t.Fatal("unbound owner accepted")
	}
}
