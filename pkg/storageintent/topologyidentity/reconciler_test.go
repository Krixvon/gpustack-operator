package topologyidentity

import (
	"context"
	"testing"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	types "k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/kubernetes/fake"
	k8stesting "k8s.io/client-go/testing"
)

type recordingBackend struct {
	binds    []NodeTuple
	retires  []ExactNodeTuple
	bindings BindingInventory
	events   []string
}

func (b *recordingBackend) Bind(_ context.Context, value NodeTuple) (Binding, error) {
	b.binds = append(b.binds, value)
	b.events = append(b.events, "bind-readback")
	return Binding{SchemaVersion: 1, ExactNodeTuple: ExactNodeTuple{NodeTuple: value, NodePublicID: "public-" + value.NodeName}, Active: true, LedgerRevision: 3}, nil
}

func (b *recordingBackend) Retire(_ context.Context, value ExactNodeTuple) (Binding, error) {
	b.retires = append(b.retires, value)
	return Binding{SchemaVersion: 1, ExactNodeTuple: value, Active: false, LedgerRevision: 3, RemovedAt: "2026-09-08T15:00:00Z"}, nil
}

func (b *recordingBackend) Bindings(_ context.Context, _ string) (BindingInventory, error) {
	return b.bindings, nil
}

func TestReconcilerLabelsOnlyCommittedReadbackAndRecoversMissedDelete(t *testing.T) {
	node := &corev1.Node{ObjectMeta: metav1.ObjectMeta{Name: "node-a", UID: types.UID("uid-a"), ResourceVersion: "7"}}
	clients := fake.NewSimpleClientset(node)
	clients.PrependReactor("list", "nodes", func(action k8stesting.Action) (bool, runtime.Object, error) {
		result, err := clients.Tracker().List(corev1.SchemeGroupVersion.WithResource("nodes"), corev1.SchemeGroupVersion.WithKind("Node"), "")
		if list, ok := result.(*corev1.NodeList); ok {
			list.ResourceVersion = "8"
		}
		return true, result, err
	})
	backend := &recordingBackend{bindings: BindingInventory{SchemaVersion: 1, ClusterPublicID: "cluster", LedgerRevision: 3, Bindings: []Binding{
		{SchemaVersion: 1, ExactNodeTuple: ExactNodeTuple{NodeTuple: NodeTuple{ClusterPublicID: "cluster", NodeName: "node-a", NodeUID: "uid-a"}, NodePublicID: "public-node-a"}, Active: true, LedgerRevision: 2},
		{SchemaVersion: 1, ExactNodeTuple: ExactNodeTuple{NodeTuple: NodeTuple{ClusterPublicID: "cluster", NodeName: "deleted", NodeUID: "uid-old"}, NodePublicID: "public-deleted"}, Active: true, LedgerRevision: 3},
	}}}
	clients.PrependReactor("patch", "nodes", func(action k8stesting.Action) (bool, runtime.Object, error) {
		backend.events = append(backend.events, "label-patch")
		return false, nil, nil
	})
	reconciler, err := NewReconciler("cluster", clients, backend)
	if err != nil {
		t.Fatal(err)
	}
	if err := reconciler.Reconcile(context.Background()); err != nil {
		t.Fatal("reconcile failed", err)
	}
	updated, err := clients.CoreV1().Nodes().Get(context.Background(), "node-a", metav1.GetOptions{})
	if err != nil || updated.Labels[IdentityLabel] != "public-node-a" {
		t.Fatal("committed binding readback was not applied")
	}
	if len(backend.binds) != 1 || len(backend.retires) != 1 || backend.retires[0].NodeName != "deleted" {
		t.Fatalf("binds=%v retires=%v", backend.binds, backend.retires)
	}
	if len(backend.events) < 2 || backend.events[0] != "bind-readback" || backend.events[1] != "label-patch" {
		t.Fatalf("label was not ordered after committed binding readback: %v", backend.events)
	}
}

func TestReconcilerNeverReplacesProtectedIdentity(t *testing.T) {
	node := &corev1.Node{ObjectMeta: metav1.ObjectMeta{Name: "node-a", UID: types.UID("uid-a"), ResourceVersion: "7", Labels: map[string]string{IdentityLabel: "attacker-value"}}}
	clients := fake.NewSimpleClientset([]runtime.Object{node}...)
	clients.PrependReactor("list", "nodes", func(action k8stesting.Action) (bool, runtime.Object, error) {
		result, err := clients.Tracker().List(corev1.SchemeGroupVersion.WithResource("nodes"), corev1.SchemeGroupVersion.WithKind("Node"), "")
		if list, ok := result.(*corev1.NodeList); ok {
			list.ResourceVersion = "8"
		}
		return true, result, err
	})
	backend := &recordingBackend{bindings: BindingInventory{SchemaVersion: 1, ClusterPublicID: "cluster", LedgerRevision: 1}}
	reconciler, err := NewReconciler("cluster", clients, backend)
	if err != nil {
		t.Fatal(err)
	}
	if err := reconciler.Reconcile(context.Background()); err == nil {
		t.Fatal("reconciler replaced a protected identity label")
	}
	current, _ := clients.CoreV1().Nodes().Get(context.Background(), "node-a", metav1.GetOptions{})
	if current.Labels[IdentityLabel] != "attacker-value" {
		t.Fatal("protected identity label changed")
	}
}
