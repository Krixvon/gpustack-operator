package podplacement

import (
	"reflect"
	"slices"

	workercore "gpustack.ai/gpustack/api/worker/v1alpha1"
	"gpustack.ai/gpustack/pkg/storageintent/placementlease"
	"gpustack.ai/gpustack/pkg/storageintent/placementread"
	core "k8s.io/api/core/v1"
	"k8s.io/utils/ptr"
)

func preparePod(p *core.Pod, c *placementread.Current, f placementlease.OperatorFence) error {
	a, err := (Fence{
		string(c.Snapshot.UID), c.Snapshot.ResourceVersion, c.Binding.PublicationGeneration, c.Snapshot.Spec.PlacementRevision,
		string(f.Lease.UID), f.Lease.ResourceVersion, *f.Lease.Spec.HolderIdentity,
	}).Annotations()
	if err != nil {
		return err
	}
	if p.Annotations == nil {
		p.Annotations = make(map[string]string)
	}
	for k, v := range a {
		p.Annotations[k] = v
	}
	p.Spec.ServiceAccountName = c.Placement.PodBinding.ServiceAccountName
	p.Spec.SchedulerName = c.Placement.PodBinding.SchedulerName
	if p.Spec.Affinity == nil {
		p.Spec.Affinity = &core.Affinity{}
	}
	if p.Spec.Affinity.NodeAffinity == nil {
		p.Spec.Affinity.NodeAffinity = &core.NodeAffinity{}
	}
	n := p.Spec.Affinity.NodeAffinity
	if n.RequiredDuringSchedulingIgnoredDuringExecution == nil {
		n.RequiredDuringSchedulingIgnoredDuringExecution = &core.NodeSelector{NodeSelectorTerms: []core.NodeSelectorTerm{{}}}
	}
	ids := make([]string, 0, len(c.Placement.EligibleNodes))
	for _, node := range c.Placement.EligibleNodes {
		ids = append(ids, node.PublicID)
	}
	for i := range n.RequiredDuringSchedulingIgnoredDuringExecution.NodeSelectorTerms {
		t := &n.RequiredDuringSchedulingIgnoredDuringExecution.NodeSelectorTerms[i]
		t.MatchExpressions = append(t.MatchExpressions,
			core.NodeSelectorRequirement{
				Key:      IdentityLabel,
				Operator: core.NodeSelectorOpIn,
				Values:   slices.Clone(ids),
			})
	}
	return validatePod(p, c)
}

func instanceOwner(p *core.Pod) (string, string, bool) {
	owner := p.GetOwnerReferences()
	if len(owner) != 1 || owner[0].Kind != "Instance" || owner[0].APIVersion != workercore.SchemeGroupVersion.String() ||
		!ptr.Deref(owner[0].Controller, false) || owner[0].Name == "" || owner[0].UID == "" {
		return "", "", false
	}
	return owner[0].Name, string(owner[0].UID), true
}

func validatePod(p *core.Pod, c *placementread.Current) error {
	name, uid, ok := instanceOwner(p)
	if !ok || p.Namespace != c.Binding.Namespace || p.Name != c.Binding.Name || name != c.Binding.Name || uid != c.Binding.UID ||
		ptr.Deref(c.Instance.Spec.Stop, false) ||
		p.GenerateName != "" || p.Spec.NodeName != "" || p.Spec.ServiceAccountName != c.Placement.PodBinding.ServiceAccountName ||
		p.Spec.SchedulerName != c.Placement.PodBinding.SchedulerName || !storageMatches(p, c.Instance) || !safeAffinity(p, c) {
		return errUnavailable
	}
	return nil
}

func storageMatches(p *core.Pod, inst *workercore.Instance) bool {
	if inst.Spec.Volume.Persistent == nil || inst.Spec.Volume.Persistent.Name == "" || inst.Spec.VolumeMount == "" ||
		len(p.Spec.InitContainers) != 0 || len(p.Spec.EphemeralContainers) != 0 || len(p.Spec.Containers) == 0 {
		return false
	}
	vols := []core.Volume{{
		Name:         "workspace",
		VolumeSource: core.VolumeSource{PersistentVolumeClaim: &core.PersistentVolumeClaimVolumeSource{ClaimName: inst.Spec.Volume.Persistent.Name}},
	}}
	ssh := inst.Spec.SSHPublicKey != nil && inst.Spec.SSHPublicKey.Name != ""
	if inst.Spec.SSHPublicKey != nil {
		vols = append(vols,
			core.Volume{
				Name: "sshd-authorized-keys",
				VolumeSource: core.VolumeSource{Secret: &core.SecretVolumeSource{
					SecretName:  inst.Spec.SSHPublicKey.Name,
					DefaultMode: ptr.To(int32(0o600)),
				}},
			})
	}
	if len(vols) != len(p.Spec.Volumes) {
		return false
	}
	for _, v := range vols {
		found := false
		for _, actual := range p.Spec.Volumes {
			if reflect.DeepEqual(v, actual) {
				found = true
				break
			}
		}
		if !found {
			return false
		}
	}
	wantContainers := 1
	if ssh {
		wantContainers++
	}
	if len(p.Spec.Containers) != wantContainers {
		return false
	}
	seen := make(map[string]bool)
	for _, container := range p.Spec.Containers {
		if seen[container.Name] || len(container.VolumeDevices) != 0 {
			return false
		}
		seen[container.Name] = true
		var mounts []core.VolumeMount
		switch container.Name {
		case "main":
			mounts = []core.VolumeMount{{Name: "workspace", MountPath: inst.Spec.VolumeMount}}
		case "sshd":
			if !ssh {
				return false
			}
			mounts = []core.VolumeMount{{Name: "sshd-authorized-keys", MountPath: "/var/run/sshd-authorized-keys", ReadOnly: true}}
		default:
			return false
		}
		if !reflect.DeepEqual(container.VolumeMounts, mounts) {
			return false
		}
	}
	return seen["main"]
}

func safeAffinity(p *core.Pod, c *placementread.Current) bool {
	allowed := make(map[string]bool)
	for _, n := range c.Placement.EligibleNodes {
		allowed[n.PublicID] = true
	}
	if len(allowed) == 0 || p.Spec.Affinity == nil || p.Spec.Affinity.NodeAffinity == nil {
		return false
	}
	n := p.Spec.Affinity.NodeAffinity.RequiredDuringSchedulingIgnoredDuringExecution
	if n == nil || len(n.NodeSelectorTerms) == 0 {
		return false
	}
	for _, term := range n.NodeSelectorTerms {
		fenced := false
		for _, expr := range term.MatchExpressions {
			if expr.Key != IdentityLabel || expr.Operator != core.NodeSelectorOpIn {
				continue
			}
			if len(expr.Values) == 0 {
				return false
			}
			seen := make(map[string]bool)
			for _, id := range expr.Values {
				if !allowed[id] || seen[id] {
					return false
				}
				seen[id] = true
			}
			fenced = true
		}
		if !fenced {
			return false
		}
	}
	if id, exists := p.Spec.NodeSelector[IdentityLabel]; exists && !allowed[id] {
		return false
	}
	return true
}

// Protected updates compare the admitted old object rather than demanding
// newly fresh proof for an already-running Pod. They never evict it on refresh.
func immutablePod(old, next *core.Pod) bool {
	a, err := DecodeFence(old.Annotations)
	if err != nil {
		return false
	}
	b, err := DecodeFence(next.Annotations)
	if err != nil || a != b {
		return false
	}
	if old.UID != next.UID || old.Namespace != next.Namespace || old.Name != next.Name ||
		!reflect.DeepEqual(old.OwnerReferences, next.OwnerReferences) || old.Spec.ServiceAccountName != next.Spec.ServiceAccountName ||
		old.Spec.SchedulerName != next.Spec.SchedulerName || !reflect.DeepEqual(old.Spec.Volumes, next.Spec.Volumes) ||
		!narrowerNodeSelection(old, next) {
		return false
	}
	if len(old.Spec.Containers) != len(next.Spec.Containers) || !reflect.DeepEqual(old.Spec.InitContainers, next.Spec.InitContainers) ||
		!reflect.DeepEqual(old.Spec.EphemeralContainers, next.Spec.EphemeralContainers) {
		return false
	}
	for i, c := range old.Spec.Containers {
		n := next.Spec.Containers[i]
		if c.Name != n.Name || !reflect.DeepEqual(c.VolumeMounts, n.VolumeMounts) || !reflect.DeepEqual(c.VolumeDevices, n.VolumeDevices) {
			return false
		}
	}
	return true
}

// Kueue may add flavor node selectors after CREATE. Preserve every old
// conjunct, and require each new OR term to imply an old term. This permits
// extra AND constraints or smaller In sets without allowing OR widening.
func narrowerNodeSelection(old, next *core.Pod) bool {
	for k, v := range old.Spec.NodeSelector {
		if next.Spec.NodeSelector[k] != v {
			return false
		}
	}
	if old.Spec.Affinity == nil || old.Spec.Affinity.NodeAffinity == nil || next.Spec.Affinity == nil || next.Spec.Affinity.NodeAffinity == nil {
		return false
	}
	a := old.Spec.Affinity.NodeAffinity.RequiredDuringSchedulingIgnoredDuringExecution
	b := next.Spec.Affinity.NodeAffinity.RequiredDuringSchedulingIgnoredDuringExecution
	if a == nil || b == nil || len(a.NodeSelectorTerms) == 0 || len(b.NodeSelectorTerms) == 0 {
		return false
	}
	for _, n := range b.NodeSelectorTerms {
		covered := false
		for _, o := range a.NodeSelectorTerms {
			if containsRequirements(n.MatchExpressions, o.MatchExpressions) && containsRequirements(n.MatchFields, o.MatchFields) {
				covered = true
				break
			}
		}
		if !covered {
			return false
		}
	}
	return true
}

func containsRequirements(next, old []core.NodeSelectorRequirement) bool {
	for _, o := range old {
		found := false
		for _, n := range next {
			if n.Key != o.Key || n.Operator != o.Operator {
				continue
			}
			if o.Operator == core.NodeSelectorOpIn && len(n.Values) > 0 {
				valid := true
				for _, v := range n.Values {
					if !slices.Contains(o.Values, v) {
						valid = false
					}
				}
				if valid {
					found = true
					break
				}
			}
			if reflect.DeepEqual(n, o) {
				found = true
				break
			}
		}
		if !found {
			return false
		}
	}
	return true
}
