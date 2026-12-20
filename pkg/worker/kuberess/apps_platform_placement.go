package kuberess

import (
	"context"
	"fmt"
	"strings"

	core "k8s.io/api/core/v1"
	meta "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/labels"
	"k8s.io/apimachinery/pkg/selection"

	"gpustack.ai/gpustack/pkg/kubeclients/kubernetes"
	"gpustack.ai/gpustack/pkg/system"
)

// platformNodeRequirement is the required node affinity every application the worker installs
// carries, rendered into the chart's global.platformNodeAffinity.
type platformNodeRequirement struct {
	Enabled bool
	Key     string
	Values  []string
}

// newPlatformNodeRequirement turns a platform node label "<key>=<value>" into the requirement;
// an empty label disables it.
func newPlatformNodeRequirement(label string) (platformNodeRequirement, error) {
	key, value, err := system.ParsePlatformNodeLabel(label)
	if err != nil {
		return platformNodeRequirement{}, fmt.Errorf("platform node label: %w", err)
	}
	if key == "" {
		return platformNodeRequirement{}, nil
	}

	return platformNodeRequirement{Enabled: true, Key: key, Values: []string{value}}, nil
}

// String renders the requirement the way an administrator would label a node for it.
func (r platformNodeRequirement) String() string {
	if !r.Enabled {
		return "<disabled>"
	}

	return r.Key + " in (" + strings.Join(r.Values, ",") + ")"
}

// admitGPUStackOperatorInstall runs every check that has to pass before Helm touches the
// operator's release, and reports whether the install migrates the legacy per-application
// releases (and so has to take ownership of their objects).
func admitGPUStackOperatorInstall(
	ctx context.Context,
	cli kubernetes.Interface,
	namespace string,
	platform platformNodeRequirement,
) (takeOwnership bool, err error) {
	takeOwnership, err = hasLegacyApplicationRelease(ctx, cli, namespace)
	if err != nil {
		return false, fmt.Errorf("detect legacy application releases: %w", err)
	}
	if err = checkPlatformPlacement(ctx, cli, platform, takeOwnership); err != nil {
		return false, err
	}

	return takeOwnership, nil
}

// checkPlatformPlacement refuses an application install that would strand or unpin the
// applications, before Helm touches anything. A refusal leaves every release as it is; the
// worker logs it and keeps serving (see Worker.Prepare).
//
//   - With the requirement enabled, at least one node satisfying it has to be Ready and not
//     cordoned. Otherwise every workload of the release is unschedulable, and Kueue's admission
//     webhook, whose failurePolicy is Fail, then blocks Pod creation in every namespace it
//     manages. Taints are not checked: the release's workloads, its hook Jobs included, tolerate
//     the control-plane taints, and a node carrying any other NoSchedule taint is a mistake this
//     check does not try to catch.
//   - With the requirement disabled, a migration of the legacy per-application releases is
//     refused: it deletes and recreates their Kueue and NFD workloads from this chart, and it
//     must not drop a placement that an administrator may have patched onto those workloads by
//     hand. Such a cluster keeps its releases until it is migrated with the requirement on, or by
//     hand. To run without touching them at all, start the worker with --disable-applications=*.
func checkPlatformPlacement(
	ctx context.Context,
	cli kubernetes.Interface,
	requirement platformNodeRequirement,
	migrating bool,
) error {
	if !requirement.Enabled {
		if migrating {
			return fmt.Errorf("refusing to migrate the legacy releases %s without the platform "+
				"node requirement: the migration recreates their workloads with no node placement; "+
				"set --platform-node-label to migrate, or --disable-applications=* to leave them alone",
				strings.Join(legacyApplicationReleases, ", "))
		}
		return nil
	}

	req, err := labels.NewRequirement(requirement.Key, selection.In, requirement.Values)
	if err != nil {
		return fmt.Errorf("platform node requirement %s: %w", requirement, err)
	}
	nodes, err := cli.CoreV1().Nodes().List(ctx, meta.ListOptions{
		LabelSelector: labels.NewSelector().Add(*req).String(),
	})
	if err != nil {
		return fmt.Errorf("list the nodes satisfying the platform node requirement %s: %w", requirement, err)
	}
	for i := range nodes.Items {
		if isSchedulableReadyNode(&nodes.Items[i]) {
			return nil
		}
	}

	return fmt.Errorf("no Ready, schedulable node satisfies the platform node requirement %s "+
		"(%d labeled): label the platform nodes first, or every application this worker installs "+
		"is unschedulable", requirement, len(nodes.Items))
}

// isSchedulableReadyNode reports whether the node is Ready and not cordoned.
func isSchedulableReadyNode(node *core.Node) bool {
	if node.Spec.Unschedulable {
		return false
	}
	for _, cond := range node.Status.Conditions {
		if cond.Type == core.NodeReady {
			return cond.Status == core.ConditionTrue
		}
	}

	return false
}
