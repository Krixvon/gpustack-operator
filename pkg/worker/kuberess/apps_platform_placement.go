package kuberess

import (
	"context"
	"fmt"
	"strings"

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

// checkPlatformPlacement refuses an application install that would strand or unpin the
// applications, before Helm touches anything.
//
//   - With the requirement enabled, at least one node has to satisfy it. Otherwise every workload
//     of the release is unschedulable, and Kueue's admission webhook, whose failurePolicy is Fail,
//     then blocks Pod creation in every namespace it manages. Refusing here leaves the cluster as
//     it was and names the missing label.
//   - With the requirement disabled, a migration of the legacy per-application releases is
//     refused: it deletes and recreates their Kueue and NFD workloads from this chart, and it
//     must not drop a placement that an administrator may have patched onto those workloads by
//     hand. Such a cluster is migrated with the requirement on, or by hand.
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
				"set --platform-node-label, or migrate them by hand",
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
		Limit:         1,
	})
	if err != nil {
		return fmt.Errorf("list the nodes satisfying the platform node requirement %s: %w", requirement, err)
	}
	if len(nodes.Items) == 0 {
		return fmt.Errorf("no node satisfies the platform node requirement %s: label the platform "+
			"nodes first, or every application this worker installs is unschedulable "+
			"(set --platform-node-label= to disable the requirement)", requirement)
	}

	return nil
}
