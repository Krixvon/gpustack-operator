package placementlease

import (
	"context"
	"strconv"
	"testing"
	"time"

	admissionv1 "k8s.io/api/admission/v1"
	meta "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/utils/ptr"

	storage "gpustack.ai/gpustack/api/storageintent/v1alpha1"
)

func operatorRig(t *testing.T) (*rig, *DirectFenceObserver) {
	t.Helper()
	r, o := observerRig(t)
	r.ack(t)
	if _, err := o.ReadPublisherFence(context.Background(), "instance"); err != nil {
		t.Fatal(err)
	}
	old := r.placement(t)
	next := old.DeepCopy()
	e, _ := epoch(old.Annotations[EpochKey])
	next.Annotations = map[string]string{EpochKey: strconv.FormatInt(e+1, 10)}
	next.Spec.HolderIdentity = ptr.To("operator/pod-uid")
	r.clock = r.clock.Add(time.Second)
	next.Spec.RenewTime = &meta.MicroTime{Time: r.clock}
	if _, err := r.clients.CoordinationV1().Leases("release").Update(context.Background(), next, meta.UpdateOptions{}); err != nil {
		t.Fatal(err)
	}
	if _, err := o.ReadOperatorFence(context.Background(), "instance"); err != nil {
		t.Fatal(err)
	}
	r.handler.deps.Operator = o
	if _, err := r.clients.StorageIntentV1alpha1().NFSPlacementSnapshots("release").Create(context.Background(),
		&storage.NFSPlacementSnapshot{
			ObjectMeta: meta.ObjectMeta{
				Namespace: "release",
				Name:      next.Name,
			},
			Spec: storage.NFSPlacementSnapshotSpec{InstancePublicID: "instance"},
		},
		meta.CreateOptions{}); err != nil {
		t.Fatal(err)
	}
	return r, o
}

func TestOperatorObservedHandoffRenewAndColdStartDeny(t *testing.T) {
	r, o := operatorRig(t)
	ctx := context.Background()
	cold, _ := NewDirectFenceObserver(r.clients, r.observer)
	cold.now = o.now
	if _, err := cold.ReadOperatorFence(ctx, "instance"); err == nil {
		t.Fatal("cold-start operator adopted handoff")
	}
	old := r.placement(t)
	next := old.DeepCopy()
	next.Spec.RenewTime = &meta.MicroTime{Time: r.clock.Add(time.Second)}
	if !r.handler.Handle(ctx, request(t, admissionv1.Update, old, next, user("operator-0", "pod-uid"))).Allowed {
		t.Fatal("valid observed operator renew denied")
	}
	if r.handler.Handle(ctx, request(t, admissionv1.Update, old, next, user("operator-1", "other-pod-uid"))).Allowed {
		t.Fatal("other replica renewed")
	}
	r.clock = r.clock.Add(time.Second)
	if err := o.RenewOperator(ctx, "instance", "pod-uid"); err != nil {
		t.Fatal(err)
	}
	if _, err := o.ReadPublisherFence(ctx, "instance"); err == nil {
		t.Fatal("operator lease reused as Backend fence")
	}
	// Missing the mandatory renewal start window stops Pod authority early,
	// before the native 30-second Lease expiry; a stale request cannot revive it.
	r.clock = r.clock.Add(11 * time.Second)
	if _, err := o.ReadOperatorFence(ctx, "instance"); err == nil {
		t.Fatal("late renewal retained create authority")
	}
}
