package worker

import (
	"testing"
	"time"

	fixture "gpustack.ai/gpustack/internal/storageplacementtest"
	"gpustack.ai/gpustack/pkg/manager"
	"gpustack.ai/gpustack/pkg/storageintent/placementadmission"
)

func TestStoragePlacementDefaultOffAndRequiredComposition(t *testing.T) {
	if s, err := newStoragePlacementRuntime(nil, nil); err != nil || s != nil {
		t.Fatal("nil enables runtime")
	}
	if s, err := newStoragePlacementRuntime(&StoragePlacementConfig{}, nil); err != nil || s != nil {
		t.Fatal("zero config enables runtime")
	}
	if _, err := newStoragePlacementRuntime(&StoragePlacementConfig{Enabled: true}, nil); err == nil {
		t.Fatal("missing runtime authority accepted")
	}
	f := fixture.New(t)
	c := &StoragePlacementConfig{
		Enabled: true,
		Backend: f,
		BackendServiceAccount: placementadmission.ServiceAccount{
			Namespace: "backend",
			Name:      "publisher",
		},
		Instances: func() []string { return []string{"instance"} },
	}
	m := &manager.Config{
		LoopbackKubeClient:   f.Clients,
		KubeLeaderElection:   true,
		KubeLeaderElectionID: "leader.gpustack.ai",
		KubeLeaderLease:      15 * time.Second,

		PodUIDLeaderIdentity: &manager.PodUIDLeaderIdentity{
			Namespace:          "release",
			PodName:            "operator",
			PodUID:             "operator-uid",
			ServiceAccountName: "operator",
		},
	}
	s, err := newStoragePlacementRuntime(c, m)
	if err != nil || s == nil || s.gate == nil || s.ack == nil || s.leases == nil || s.pods == nil || s.snapshots == nil {
		t.Fatal("incomplete composition", err)
	}
	m.PodUIDLeaderIdentity = nil
	if _, err = newStoragePlacementRuntime(c, m); err == nil {
		t.Fatal("default hostname leader admitted")
	}
}
