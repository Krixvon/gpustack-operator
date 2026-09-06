package worker

import (
	"context"
	"fmt"
	"testing"

	workercore "gpustack.ai/gpustack/api/worker/v1alpha1"
	"gpustack.ai/gpustack/pkg/systemmeta"
	core "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	meta "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/utils/ptr"
	ctrl "sigs.k8s.io/controller-runtime"
	ctrlcli "sigs.k8s.io/controller-runtime/pkg/client"
)

// terminationAPI is the test API boundary, not a mocked lifecycle decision.
// It supplies opaque LIST RVs and enforces actual DELETE UID/RV preconditions.
type terminationAPI struct {
	ctrlcli.Client
	deletes, lists, rawGets int
	failure                 string
	pages                   bool
	deleteOptions           []*ctrlcli.DeleteOptions
}

func (a *terminationAPI) Get(ctx context.Context, key ctrlcli.ObjectKey, obj ctrlcli.Object, opts ...ctrlcli.GetOption) error {
	err := a.Client.Get(ctx, key, obj, opts...)
	if raw, ok := obj.(*workercore.Instance); ok && err == nil {
		a.rawGets++
		if a.rawGets > 1 {
			switch a.failure {
			case "raw-uid":
				raw.UID = "replacement-instance"
			case "raw-rv":
				raw.ResourceVersion = "changed"
			case "intent":
				raw.Spec.Stop = ptr.To(false)
			}
		}
	}
	return err
}

func (a *terminationAPI) List(ctx context.Context, list ctrlcli.ObjectList, opts ...ctrlcli.ListOption) error {
	a.lists++
	options := (&ctrlcli.ListOptions{}).ApplyOptions(opts)
	if options.Namespace != "workload" || options.LabelSelector != nil || options.FieldSelector != nil {
		return fmt.Errorf("inventory was not a complete exact-namespace LIST")
	}
	if a.failure == "list" || (a.failure == "second-page" && options.Continue != "") {
		return fmt.Errorf("API inventory unavailable")
	}
	if err := a.Client.List(ctx, list, ctrlcli.InNamespace(options.Namespace)); err != nil {
		return err
	}
	pods := list.(*core.PodList)
	pods.ResourceVersion = "inventory-opaque"
	if a.pages && options.Continue == "" {
		pods.Continue = "next-page"
		pods.Items = pods.Items[:1]
	} else if a.pages {
		pods.Items = pods.Items[1:]
		if a.failure == "continuation" {
			pods.Continue = "next-page"
		}
	}
	return nil
}

func (a *terminationAPI) Delete(ctx context.Context, obj ctrlcli.Object, opts ...ctrlcli.DeleteOption) error {
	a.deletes++
	o := (&ctrlcli.DeleteOptions{}).ApplyOptions(opts)
	a.deleteOptions = append(a.deleteOptions, o)
	if o.Preconditions == nil || o.Preconditions.UID == nil || o.Preconditions.ResourceVersion == nil || o.GracePeriodSeconds != nil {
		return fmt.Errorf("missing UID/RV or force deletion requested")
	}
	current := &core.Pod{}
	if err := a.Client.Get(ctx, ctrlcli.ObjectKeyFromObject(obj), current); err != nil {
		return err
	}
	if a.failure == "pod-race" {
		current.Labels = map[string]string{"raced": "true"}
		if err := a.Update(ctx, current); err != nil {
			return err
		}
	}
	if *o.Preconditions.UID != current.UID || *o.Preconditions.ResourceVersion != current.ResourceVersion {
		return apierrors.NewConflict(schema.GroupResource{Resource: "pods"}, obj.GetName(), fmt.Errorf("UID/RV changed"))
	}
	return a.Client.Delete(ctx, obj, opts...)
}

func terminationObjects(deleting bool) (*workercore.Instance, *core.Pod) {
	inst := &workercore.Instance{
		ObjectMeta: meta.ObjectMeta{Namespace: "workload", Name: "instance", UID: "instance-uid", ResourceVersion: "42"},
		Spec:       workercore.InstanceSpec{Stop: ptr.To(true)},
		Status:     workercore.InstanceStatus{Phase: InstancePhaseReady},
	}
	systemmeta.Lock(inst)
	if deleting {
		now := meta.Now()
		inst.DeletionTimestamp = &now
	}
	gvk := schema.GroupVersionKind{
		Group: workercore.GroupVersion.Group, Version: workercore.GroupVersion.Version, Kind: "Instance",
	}
	pod := &core.Pod{
		ObjectMeta: meta.ObjectMeta{
			Namespace: inst.Namespace, Name: inst.Name, UID: "pod-uid", ResourceVersion: "13",
			OwnerReferences: []meta.OwnerReference{*meta.NewControllerRef(inst, gvk)},
			Finalizers:      []string{"fixture/graceful-completion"},
		},
		Spec: core.PodSpec{TerminationGracePeriodSeconds: ptr.To[int64](30)},
	}
	return inst, pod
}

func reconcileTermination(a *terminationAPI, inst *workercore.Instance) (ctrl.Result, error) {
	// Placement is intentionally nil: disabling the gate cannot restore unsafe
	// foreign/name-only destructive behavior.
	r := &InstanceReconciler{Client: a, APIReader: a}
	return r.Reconcile(context.Background(), ctrl.Request{NamespacedName: ctrlcli.ObjectKeyFromObject(inst)})
}

func TestInstanceTerminationRejectsForeignPod(t *testing.T) {
	for _, deleting := range []bool{false, true} {
		for _, mismatch := range []string{"uid", "name", "kind", "version", "no-owner", "not-controller"} {
			t.Run(fmt.Sprintf("deleting=%t/%s", deleting, mismatch), func(t *testing.T) {
				inst, pod := terminationObjects(deleting)
				switch mismatch {
				case "uid":
					pod.OwnerReferences[0].UID = "foreign"
				case "name":
					pod.OwnerReferences[0].Name = "foreign"
				case "kind":
					pod.OwnerReferences[0].Kind = "Deployment"
				case "version":
					pod.OwnerReferences[0].APIVersion = "foreign/v1"
				case "no-owner":
					pod.OwnerReferences = nil
				case "not-controller":
					pod.OwnerReferences[0].Controller = ptr.To(false)
				}
				a := &terminationAPI{Client: buildInstanceClient(inst, pod)}
				if _, err := reconcileTermination(a, inst); err == nil || a.deletes != 0 {
					t.Fatalf("foreign Pod was accepted/deleted: err=%v deletes=%d", err, a.deletes)
				}
				if err := a.Client.Get(context.Background(), ctrlcli.ObjectKeyFromObject(pod), &core.Pod{}); err != nil {
					t.Fatal("foreign Pod disappeared", err)
				}
				fresh := &workercore.Instance{}
				if err := a.Client.Get(context.Background(), ctrlcli.ObjectKeyFromObject(inst), fresh); err != nil || !systemmeta.IsLocked(fresh) {
					t.Fatal("refusal lost the Instance finalizer", err)
				}
			})
		}
	}
}

func TestInstanceTerminationGracefulOwnedPods(t *testing.T) {
	for _, deleting := range []bool{false, true} {
		t.Run(fmt.Sprintf("deleting=%t", deleting), func(t *testing.T) {
			inst, pod := terminationObjects(deleting)
			// Same owner under a different Pod name must not escape enumeration.
			extra := pod.DeepCopy()
			extra.Name, extra.UID = "replacement-name", "second-pod"
			a := &terminationAPI{Client: buildInstanceClient(inst, pod, extra), pages: true}
			result, err := reconcileTermination(a, inst)
			if err != nil || result.RequeueAfter == 0 || a.deletes != 2 {
				t.Fatalf("owned Pods not gracefully reconciled: %v %+v deletes=%d", err, result, a.deletes)
			}
			for _, original := range []*core.Pod{pod, extra} {
				current := &core.Pod{}
				if err = a.Client.Get(context.Background(), ctrlcli.ObjectKeyFromObject(original), current); err != nil || current.DeletionTimestamp == nil {
					t.Fatal("Pod was force removed instead of remaining in graceful termination", err)
				}
				current.Finalizers = nil // Test API peer completes normal deletion.
				if err = a.Update(context.Background(), current); err != nil {
					t.Fatal(err)
				}
			}
			a.pages = false
			before := a.lists
			if _, err = reconcileTermination(a, inst); err != nil || a.lists-before != 2 {
				t.Fatal("completion lacked two complete inventories", err)
			}
			current := &workercore.Instance{}
			err = a.Client.Get(context.Background(), ctrlcli.ObjectKeyFromObject(inst), current)
			if deleting {
				if !apierrors.IsNotFound(err) {
					t.Fatal("Instance finalizer not completed", err)
				}
			} else if err != nil || current.Status.Phase != InstancePhaseStopped || !systemmeta.IsLocked(current) {
				t.Fatal("owned Instance was not stopped and retained", err)
			}
		})
	}
}

func TestInstanceTerminationFailClosedOnRaceOrIncompleteInventory(t *testing.T) {
	for _, failure := range []string{"raw-uid", "raw-rv", "intent", "list", "second-page", "continuation", "pod-race"} {
		t.Run(failure, func(t *testing.T) {
			inst, pod := terminationObjects(false)
			a := &terminationAPI{Client: buildInstanceClient(inst, pod), failure: failure, pages: failure == "second-page" || failure == "continuation"}
			if _, err := reconcileTermination(a, inst); err == nil {
				t.Fatal("failed precondition accepted")
			}
			if failure != "pod-race" && a.deletes != 0 {
				t.Fatal("delete happened before complete validated inventory")
			}
			fresh := &core.Pod{}
			if err := a.Client.Get(context.Background(), ctrlcli.ObjectKeyFromObject(pod), fresh); err != nil || fresh.DeletionTimestamp != nil {
				t.Fatal("Pod removed despite failed precondition", err)
			}
		})
	}
}
