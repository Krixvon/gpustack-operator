package nodeprobe

import (
	"context"
	"errors"
	"testing"

	coordination "k8s.io/api/coordination/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	meta "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	clienttesting "k8s.io/client-go/testing"

	kubefake "gpustack.ai/gpustack/pkg/kubeclients/kubernetes/fake"
)

type processSupervisorFunc func(context.Context, func(string, Result)) error

func (f processSupervisorFunc) Run(ctx context.Context, report func(string, Result)) error {
	return f(ctx, report)
}

func TestProcessStartupReconcilesZeroTargetFencesBeforeSupervisor(t *testing.T) {
	for _, scenario := range []string{"stale self", "orphan"} {
		t.Run(scenario, func(t *testing.T) {
			key, identity := completeTargetKey(), guardIdentity("pod-uid-current")
			owner := fenceOwner(identity)
			objects := []runtime.Object{}
			if scenario == "orphan" {
				owner.PodName, owner.PodUID = "old-probe-pod", "old-probe-uid"
			} else {
				pod, node := liveOwnerObjects(owner, key.NodePublicID)
				objects = append(objects, pod, node)
			}
			old := storedFence(t, key, owner)
			objects = append(objects, old)
			client := fencedClient(objects...)
			guard := &LeaseGuard{Clients: client, Identity: identity}
			built, ran := false, false

			err := startProbeProcess(context.Background(), guard, func() (processSupervisor, error) {
				built = true
				if _, getErr := client.CoordinationV1().Leases(identity.ReleaseNamespace).Get(
					context.Background(), old.Name, meta.GetOptions{},
				); !apierrors.IsNotFound(getErr) {
					t.Fatalf("Supervisor built before %s fence cleanup: %v", scenario, getErr)
				}
				return processSupervisorFunc(func(context.Context, func(string, Result)) error {
					ran = true
					return nil
				}), nil
			}, nil)
			if err != nil || !built || !ran {
				t.Fatalf("err=%v built=%v ran=%v", err, built, ran)
			}
		})
	}
}

func TestProcessStartupFenceUncertaintyIsFatalBeforeSupervisor(t *testing.T) {
	key, identity := completeTargetKey(), guardIdentity("pod-uid-current")
	for _, test := range []struct {
		name  string
		setup func(*testing.T) *kubefake.Clientset
	}{
		{"list error", func(_ *testing.T) *kubefake.Clientset {
			client := fencedClient()
			client.PrependReactor("list", "leases", func(clienttesting.Action) (bool, runtime.Object, error) {
				return true, nil, errors.New("list failed")
			})
			return client
		}},
		{"malformed carrier", func(_ *testing.T) *kubefake.Clientset {
			return fencedClient(&coordination.Lease{ObjectMeta: meta.ObjectMeta{
				Name: "nfsprobe-malformed", Namespace: identity.ReleaseNamespace, UID: "uid", ResourceVersion: "rv",
			}})
		}},
		{"delete readback race", func(t *testing.T) *kubefake.Clientset {
			oldOwner := fenceOwner(identity)
			oldOwner.PodName, oldOwner.PodUID = "old-probe-pod", "old-probe-uid"
			old := storedFence(t, key, oldOwner)
			client := fencedClient(old)
			client.PrependReactor("delete", "leases", func(action clienttesting.Action) (bool, runtime.Object, error) {
				name := action.(clienttesting.DeleteAction).GetName()
				if err := client.Tracker().Delete(leaseGVR, identity.ReleaseNamespace, name); err != nil {
					return true, nil, err
				}
				replacement := old.DeepCopy()
				replacement.UID, replacement.ResourceVersion = "replacement-uid", "replacement-rv"
				if err := client.Tracker().Create(leaseGVR, replacement, identity.ReleaseNamespace); err != nil {
					return true, nil, err
				}
				return true, nil, nil
			})
			return client
		}},
	} {
		t.Run(test.name, func(t *testing.T) {
			guard := &LeaseGuard{Clients: test.setup(t), Identity: identity}
			built, ran := false, false
			err := startProbeProcess(context.Background(), guard, func() (processSupervisor, error) {
				built = true
				return processSupervisorFunc(func(context.Context, func(string, Result)) error {
					ran = true
					return nil
				}), nil
			}, nil)
			if !errors.Is(err, ErrFenceLifecycleBlocked) || built || ran {
				t.Fatalf("err=%v built=%v ran=%v", err, built, ran)
			}
		})
	}
}
