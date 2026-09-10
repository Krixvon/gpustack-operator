package placementlease

import (
	"context"
	"errors"
	"testing"
	"time"

	coordination "k8s.io/api/coordination/v1"
	meta "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	clienttesting "k8s.io/client-go/testing"
)

func observerRig(t *testing.T) (*rig, *DirectFenceObserver) {
	t.Helper()
	r := newRig(t)
	r.fresh(t)
	o, err := NewDirectFenceObserver(r.clients, r.observer)
	if err != nil {
		t.Fatal(err)
	}
	o.now = func() time.Time { return r.clock }
	r.handler.deps.Publisher = o
	// Warm absence read is earlier than the publisher's actual CREATE send.
	if err := o.Observe(context.Background(), "instance"); err != nil {
		t.Fatal(err)
	}
	r.clock = r.clock.Add(time.Second)
	if err := r.publisher.Begin(context.Background(), "instance", 1); err != nil {
		t.Fatal(err)
	}
	if err := o.Observe(context.Background(), "instance"); err != nil {
		t.Fatal(err)
	}
	return r, o
}

func TestIndependentDirectObserverLifecycle(t *testing.T) {
	r, o := observerRig(t)
	r.ack(t)
	f, err := o.ReadPublisherFence(context.Background(), "instance")
	if err != nil {
		t.Fatal(err)
	}
	if f.Request.RequestResourceVersion != r.publisher.sessions["instance"].request.ResourceVersion {
		t.Fatal("observer invented request RV")
	}
	// Backend independently sees the actual CAS it sent, not observer timings.
	if _, err := r.publisher.ReadPublisherFence(context.Background(), "instance"); err != nil {
		t.Fatal(err)
	}
	r.clock = r.clock.Add(time.Second)
	if err := o.Observe(context.Background(), "instance"); err != nil {
		t.Fatal(err)
	}
	if err := r.publisher.Renew(context.Background(), "instance"); err != nil {
		t.Fatal(err)
	}
	if _, err := o.ReadPublisherFence(context.Background(), "instance"); err != nil {
		t.Fatal(err)
	}
	// Restarting the observer has no usable proof even with a live acknowledged
	// carrier. No timestamp or DTO can import the other process's session.
	cold, _ := NewDirectFenceObserver(r.clients, r.observer)
	cold.now = o.now
	if _, err := cold.ReadPublisherFence(context.Background(), "instance"); err == nil {
		t.Fatal("cold observer accepted existing ack")
	}
	if err := r.publisher.Begin(context.Background(), "instance", 1); err != nil {
		t.Fatal(err)
	}
	if err := cold.Observe(context.Background(), "instance"); err != nil {
		t.Fatal(err)
	}
	r.handler.deps.Publisher = cold
	r.ack(t)
	if _, err := cold.ReadPublisherFence(context.Background(), "instance"); err != nil {
		t.Fatal("new epoch failed recovery", err)
	}
}

func TestObserverMissedRequestAndFailureCannotImportAck(t *testing.T) {
	for _, mode := range []string{"skipped request", "failed read", "new UID", "same RV changed object", "late ack"} {
		t.Run(mode, func(t *testing.T) {
			r, o := observerRig(t)
			switch mode {
			case "skipped request":
				// Simulate a replica that read absence but missed the unacked RV.
				o.states["instance"].session = nil
				o.states["instance"].previous = nil
				o.states["instance"].absent = true
			case "failed read":
				r.clients.PrependReactor("get", "leases", func(clienttesting.Action) (bool, runtime.Object, error) { return true, nil, errors.New("lost read") })
				if err := o.Observe(context.Background(), "instance"); err == nil {
					t.Fatal("accepted read failure")
				}
				r.clients.ReactionChain = r.clients.ReactionChain[1:]
			case "new UID":
				l := r.placement(t)
				l.UID = "recreated-uid"
				if err := r.clients.Tracker().Update(coordination.SchemeGroupVersion.WithResource("leases"), l, "release"); err != nil {
					t.Fatal(err)
				}
			case "same RV changed object":
				l := r.placement(t)
				l.Annotations["unknown"] = "x"
				if err := r.clients.Tracker().Update(coordination.SchemeGroupVersion.WithResource("leases"), l, "release"); err != nil {
					t.Fatal(err)
				}
			case "late ack":
				r.clock = r.clock.Add(8*time.Second + time.Nanosecond)
			}
			// Bypass the handler only in the fixture to model committed data the
			// replica did not witness. Reader must reject, not trust its shape.
			l := r.placement(t)
			q, _ := selectedRequest(l.Annotations)
			a := Acknowledgement{holder(l), q.FenceEpoch, string(l.UID), "pod-uid", q.RequestID, l.ResourceVersion, q.TargetPublicationGeneration}
			l.Annotations[AckKey], _ = EncodeAcknowledgement(a)
			if _, err := r.clients.CoordinationV1().Leases("release").Update(context.Background(), l, meta.UpdateOptions{}); err != nil {
				t.Fatal(err)
			}
			if _, err := o.ReadPublisherFence(context.Background(), "instance"); err == nil {
				t.Fatal("unobserved lineage became authority")
			}
		})
	}
}

func TestObserverExpiredRenewalCannotRevive(t *testing.T) {
	r, o := observerRig(t)
	r.ack(t)
	if _, err := o.ReadPublisherFence(context.Background(), "instance"); err != nil {
		t.Fatal(err)
	}
	r.clock = r.clock.Add(30 * time.Second)
	l := r.placement(t)
	l.Spec.RenewTime = &meta.MicroTime{Time: r.clock}
	if _, err := r.clients.CoordinationV1().Leases("release").Update(context.Background(), l, meta.UpdateOptions{}); err != nil {
		t.Fatal(err)
	}
	if err := o.Observe(context.Background(), "instance"); err == nil {
		t.Fatal("late renewal revived expired prior epoch")
	}
}

func TestObserverReadsUseMostCurrentSemantics(t *testing.T) {
	r, o := observerRig(t)
	r.clients.PrependReactor("get", "leases", func(a clienttesting.Action) (bool, runtime.Object, error) {
		if a.(clienttesting.GetActionImpl).GetOptions.ResourceVersion != "" {
			t.Fatal("observer opted into stale/cache read")
		}
		return false, nil, nil
	})
	if err := o.Observe(context.Background(), "instance"); err != nil {
		t.Fatal(err)
	}
}
