package v1

import (
	"errors"

	"k8s.io/apimachinery/pkg/conversion"

	workercore "gpustack.ai/gpustack/api/worker/v1alpha1"
)

// ErrReadOnlyPlacement forbids silently dropping a client-supplied authority.
var ErrReadOnlyPlacement = errors.New("spec.storagePlacement is read-only")

// Convert_v1_InstanceSpec_To_v1alpha1_InstanceSpec is deliberately manual:
// the APIService-only field must not leak into the backing CRD or be ignored.
func Convert_v1_InstanceSpec_To_v1alpha1_InstanceSpec(in *InstanceSpec, out *workercore.InstanceSpec, _ conversion.Scope) error {
	if in.StoragePlacement != nil {
		return ErrReadOnlyPlacement
	}
	raw := workercore.InstanceSpec{
		DisplayName: in.DisplayName, Description: in.Description, Type: in.Type,
		InstanceTemplate: in.InstanceTemplate, Volume: in.Volume, SSHPublicKey: in.SSHPublicKey, Stop: in.Stop, NodeName: in.NodeName,
	}
	raw.DeepCopyInto(out)
	return nil
}

func Convert_v1alpha1_InstanceSpec_To_v1_InstanceSpec(in *workercore.InstanceSpec, out *InstanceSpec, _ conversion.Scope) error {
	raw := in.DeepCopy()
	*out = InstanceSpec{
		DisplayName: raw.DisplayName, Description: raw.Description, Type: raw.Type,
		InstanceTemplate: raw.InstanceTemplate, Volume: raw.Volume, SSHPublicKey: raw.SSHPublicKey, Stop: raw.Stop, NodeName: raw.NodeName,
	}
	return nil
}
