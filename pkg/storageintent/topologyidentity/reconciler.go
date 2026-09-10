package topologyidentity

import (
	"context"
	"encoding/json"
	"errors"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	types "k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/kubernetes"
)

type Reconciler struct {
	clusterPublicID string
	clients         kubernetes.Interface
	backend         ReconcileBackend
}

func NewReconciler(clusterPublicID string, clients kubernetes.Interface, backend ReconcileBackend) (*Reconciler, error) {
	if clusterPublicID == "" || clients == nil || backend == nil {
		return nil, errors.New("topology reconciler prerequisites unavailable")
	}
	return &Reconciler{clusterPublicID: clusterPublicID, clients: clients, backend: backend}, nil
}

// Reconcile performs a full inventory pass so restart repairs missed delete
// events. Backend independently re-reads each live Node before mutating its
// permanent identity state; this Kubernetes view is never sole authority.
func (r *Reconciler) Reconcile(ctx context.Context) error {
	nodes, err := r.clients.CoreV1().Nodes().List(ctx, metav1.ListOptions{})
	if err != nil || nodes == nil || nodes.ResourceVersion == "" {
		return errors.New("live Node inventory unavailable")
	}
	live := make(map[string]string, len(nodes.Items))
	for i := range nodes.Items {
		node := &nodes.Items[i]
		if node.Name == "" || node.UID == "" || node.DeletionTimestamp != nil {
			return errors.New("live Node identity unavailable")
		}
		live[node.Name] = string(node.UID)
		binding, bindErr := r.backend.Bind(ctx, NodeTuple{ClusterPublicID: r.clusterPublicID, NodeName: node.Name, NodeUID: string(node.UID)})
		if bindErr != nil {
			return bindErr
		}
		if binding.NodeName != node.Name || binding.NodeUID != string(node.UID) || binding.NodePublicID == "" || !binding.Active {
			return errors.New("committed topology binding readback mismatch")
		}
		if err := r.ensureLabel(ctx, node, binding.NodePublicID); err != nil {
			return err
		}
	}
	inventory, err := r.backend.Bindings(ctx, r.clusterPublicID)
	if err != nil {
		return err
	}
	for _, binding := range inventory.Bindings {
		if binding.ClusterPublicID != r.clusterPublicID || !binding.Active {
			return errors.New("topology binding inventory mismatch")
		}
		if uid, exists := live[binding.NodeName]; exists && uid == binding.NodeUID {
			continue
		}
		retired, retireErr := r.backend.Retire(ctx, binding.ExactNodeTuple)
		if retireErr != nil {
			return retireErr
		}
		if retired.Active || retired.ExactNodeTuple != binding.ExactNodeTuple {
			return errors.New("topology retirement readback mismatch")
		}
	}
	return nil
}

func (r *Reconciler) ensureLabel(ctx context.Context, node *corev1.Node, publicID string) error {
	current := node.Labels[IdentityLabel]
	if current == publicID {
		return nil
	}
	if current != "" {
		return errors.New("protected Node identity label mismatch")
	}
	patch, err := json.Marshal(map[string]any{
		"metadata": map[string]any{
			"resourceVersion": node.ResourceVersion,
			"labels":          map[string]string{IdentityLabel: publicID},
		},
	})
	if err != nil {
		return err
	}
	_, err = r.clients.CoreV1().Nodes().Patch(ctx, node.Name, types.MergePatchType, patch, metav1.PatchOptions{})
	if apierrors.IsConflict(err) || apierrors.IsInvalid(err) {
		return errors.New("protected Node identity label changed")
	}
	return err
}
