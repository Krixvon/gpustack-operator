package placementlease

import (
	"context"
	"errors"
	"testing"
	"time"

	coordination "k8s.io/api/coordination/v1"
	"k8s.io/utils/ptr"
)

// This test-only drainer models completion/failure. It is deliberately not
// described as the real existing controller Pod-request drain implementation.
type testDrainer func(context.Context, string) error

func (d testDrainer) StopAndDrain(ctx context.Context, id string) error { return d(ctx, id) }

func TestAcknowledgerDrainsBeforeExactCAS(t *testing.T) {
	r, o := observerRig(t)
	var drained bool
	d := testDrainer(func(_ context.Context, id string) error {
		if id != "instance" || r.placement(t).Annotations[AckKey] != "" {
			t.Fatal("ack preceded drain")
		}
		drained = true
		return nil
	})
	a, err := NewOperatorAcknowledger(r.clients, r.observer, o, "operator-0", "pod-uid", d)
	if err != nil {
		t.Fatal(err)
	}
	if err := a.Acknowledge(context.Background(), "instance"); err != nil {
		t.Fatal(err)
	}
	if !drained {
		t.Fatal("no drain")
	}
	if _, err := o.ReadPublisherFence(context.Background(), "instance"); err != nil {
		t.Fatal(err)
	}
	if err := a.Acknowledge(context.Background(), "instance"); err == nil {
		t.Fatal("repeated ack")
	}
}

func TestAcknowledgerFailureRestartAndChangedAuthority(t *testing.T) {
	for _, mode := range []string{"drain failure", "leader change", "request change", "cold restart"} {
		t.Run(mode, func(t *testing.T) {
			r, o := observerRig(t)
			d := testDrainer(func(context.Context, string) error {
				switch mode {
				case "drain failure":
					return errors.New("Pod request still in flight")
				case "leader change":
					r.leader.Spec.HolderIdentity = ptr.To("other-pod-uid")
					return r.clients.Tracker().Update(coordination.SchemeGroupVersion.WithResource("leases"), r.leader, "release")
				case "request change":
					return r.publisher.Begin(context.Background(), "instance", 1)
				case "cold restart":
					t.Fatal("cold restart reached drainer")
				}
				return nil
			})
			if mode == "cold restart" {
				o, _ = NewDirectFenceObserver(r.clients, r.observer)
				o.now = func() time.Time { return r.clock }
			}
			a, err := NewOperatorAcknowledger(r.clients, r.observer, o, "operator-0", "pod-uid", d)
			if err != nil {
				t.Fatal(err)
			}
			if err := a.Acknowledge(context.Background(), "instance"); err == nil {
				t.Fatal("invalid drain acknowledged")
			}
			if r.placement(t).Annotations[AckKey] != "" {
				t.Fatal("failed operation wrote ack")
			}
		})
	}
	r, o := observerRig(t)
	if _, err := NewOperatorAcknowledger(r.clients, r.observer, o, "operator-0", "pod-uid", nil); err == nil {
		t.Fatal("missing drainer enabled")
	}
}
