package worker

import (
	"context"
	"sync/atomic"
	"testing"
	"time"

	core "k8s.io/api/core/v1"
	meta "k8s.io/apimachinery/pkg/apis/meta/v1"
	ctrl "sigs.k8s.io/controller-runtime"
	ctrlcli "sigs.k8s.io/controller-runtime/pkg/client"

	worker "gpustack.ai/gpustack/api/worker/v1"
	workercore "gpustack.ai/gpustack/api/worker/v1alpha1"
	fixture "gpustack.ai/gpustack/internal/storageplacementtest"
	"gpustack.ai/gpustack/pkg/storageintent/placementlease"
	"gpustack.ai/gpustack/pkg/storageintent/podplacement"
	"gpustack.ai/gpustack/pkg/system"
)

// replyBlockedClient performs the actual backing Pod create and delays only
// its response. Drain must still wait even if the server has already created it.
type replyBlockedClient struct {
	ctrlcli.Client
	entered, reply chan struct{}
	creates        atomic.Int32
}

func (c *replyBlockedClient) Create(ctx context.Context, o ctrlcli.Object, opts ...ctrlcli.CreateOption) error {
	err := c.Client.Create(ctx, o, opts...)
	if _, ok := o.(*core.Pod); ok {
		c.creates.Add(1)
		close(c.entered)
		select {
		case <-c.reply:
		case <-ctx.Done():
			return ctx.Err()
		}
	}
	return err
}

func TestReconcilerActualCreateRecreateAndDrain(t *testing.T) {
	system.LoopbackCtrlClient.Configure(buildInstanceClient())
	f := fixture.New(t)
	gate, err := podplacement.NewRuntime(true, f.Clients, f.Reader, f.Fence, "operator-uid")
	if err != nil {
		t.Fatal(err)
	}
	f.Begin(t)
	f.Acknowledge(t, gate)
	f.Handoff(t)
	cli := &replyBlockedClient{
		Client: buildInstanceClient(f.Raw,
			&worker.InstanceType{ObjectMeta: meta.ObjectMeta{Name: f.Raw.Spec.Type}, Status: workercore.InstanceTypeStatus{Entrance: "fixture-queue"}}),
		entered: make(chan struct{}),
		reply:   make(chan struct{}),
	}
	r := &InstanceReconciler{Client: cli, APIReader: cli, StoragePlacement: gate}
	req := ctrl.Request{NamespacedName: ctrlcli.ObjectKeyFromObject(f.Raw)}
	ctx := context.Background()
	reconciled := make(chan error, 1)
	go func() { _, err := r.Reconcile(ctx, req); reconciled <- err }()
	select {
	case <-cli.entered:
	case err = <-reconciled:
		t.Fatalf("reconcile stopped before actual Pod create: %v", err)
	case <-time.After(3 * time.Second):
		t.Fatal("no actual create")
	}
	f.Begin(t)
	a, err := placementlease.NewOperatorAcknowledger(f.Clients, f.Leader, f.Fence, "operator", "operator-uid", gate)
	if err != nil {
		t.Fatal(err)
	}
	drained := make(chan error, 1)
	go func() { drained <- a.Acknowledge(ctx, "instance") }()
	select {
	case err = <-drained:
		t.Fatalf("ack returned while reconciler request still active: %v", err)
	case <-time.After(30 * time.Millisecond):
	}
	close(cli.reply)
	if err = <-reconciled; err != nil {
		t.Fatal(err)
	}
	select {
	case err = <-drained:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("drain stuck")
	}
	pod := &core.Pod{}
	if err = cli.Get(ctx, req.NamespacedName, pod); err != nil {
		t.Fatal(err)
	}
	if pod.Annotations[podplacement.SnapshotUIDKey] != "snapshot-uid" || pod.Spec.Affinity == nil {
		t.Fatal("real builder bypassed binding")
	}
	if err = cli.Delete(ctx, pod); err != nil {
		t.Fatal(err)
	}
	if _, err = r.Reconcile(ctx, req); err == nil {
		t.Fatal("recreation should fail under Backend holder")
	}
	if cli.creates.Load() != 1 {
		t.Fatal("queued/recreated Pod reached client without handoff")
	}
}
