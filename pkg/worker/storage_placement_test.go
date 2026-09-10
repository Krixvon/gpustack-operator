package worker

import (
	"testing"
	"time"

	"k8s.io/apimachinery/pkg/runtime"
	dynamicfake "k8s.io/client-go/dynamic/fake"

	fixture "gpustack.ai/gpustack/internal/storageplacementtest"
	"gpustack.ai/gpustack/pkg/manager"
	"gpustack.ai/gpustack/pkg/storageintent/observation"
	"gpustack.ai/gpustack/pkg/storageintent/placementadmission"
	"gpustack.ai/gpustack/pkg/storageintent/terminaladmission"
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
		Enabled:          true,
		ReleaseNamespace: "release",
		Backend:          f,
		BackendServiceAccount: placementadmission.ServiceAccount{
			Namespace: "backend",
			Name:      "publisher",
		},
		ProbeServiceAccount:    observation.ServiceAccount{Namespace: "release", Name: "probe"},
		ReceiptServiceAccount:  terminaladmission.ServiceAccount{Namespace: "release", Name: "unmounter"},
		OperatorServiceAccount: placementadmission.ServiceAccount{Namespace: "operator-system", Name: "operator"},
		TerminalClient:         dynamicfake.NewSimpleDynamicClient(runtime.NewScheme()),
		Instances:              func() []string { return []string{"instance"} },
	}
	m := &manager.Config{
		LoopbackKubeClient:   f.Clients,
		KubeLeaderElection:   true,
		KubeLeaderNamespace:  "release",
		KubeLeaderElectionID: "leader.gpustack.ai",
		KubeLeaderLease:      15 * time.Second,

		PodUIDLeaderIdentity: &manager.PodUIDLeaderIdentity{
			Namespace:          "operator-system",
			PodName:            "operator",
			PodUID:             "operator-uid",
			ServiceAccountName: "operator",
		},
	}
	s, err := newStoragePlacementRuntime(c, m)
	if err != nil || s == nil || s.gate == nil || s.ack == nil || s.leases == nil || s.pods == nil || s.snapshots == nil || s.observations == nil || s.probeLeases == nil || s.terminals == nil {
		t.Fatal("incomplete composition", err)
	}
	m.PodUIDLeaderIdentity = nil
	if _, err = newStoragePlacementRuntime(c, m); err == nil {
		t.Fatal("default hostname leader admitted")
	}
}
