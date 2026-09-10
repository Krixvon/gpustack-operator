package apis

import (
	"context"
	"testing"

	apireg "k8s.io/kube-aggregator/pkg/apis/apiregistration/v1"

	"gpustack.ai/gpustack/pkg/kubeclients/kubernetes/fake"
)

func TestInstallServicesCedesWorkerAPIServiceToExternalBundle(t *testing.T) {
	service := apireg.ServiceReference{Namespace: "operator-system", Name: "worker"}
	client := fake.NewSimpleClientset()
	if err := InstallServices(context.Background(), client, service, []byte("test-ca"), true); err != nil {
		t.Fatal(err)
	}
	if actions := client.Actions(); len(actions) != 0 {
		t.Fatalf("runtime touched externally owned APIService: %#v", actions)
	}
}

func TestEnsureServicesCedesExternalOwnership(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	client := fake.NewSimpleClientset()
	if err := EnsureServices(ctx, client, apireg.ServiceReference{}, nil, true); err != nil {
		t.Fatal(err)
	}
	if len(client.Actions()) != 0 {
		t.Fatalf("ensurer touched externally owned APIService: %#v", client.Actions())
	}
}
