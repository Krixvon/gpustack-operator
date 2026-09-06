package v1

import (
	"errors"
	"math"
	"testing"

	storage "gpustack.ai/gpustack/api/storageintent/v1alpha1"
	workercore "gpustack.ai/gpustack/api/worker/v1alpha1"
)

func TestV1OnlyPlacementGeneratedProtobufDeepCopyAndConversion(t *testing.T) {
	in := &Instance{Spec: InstanceSpec{Type: "type", StoragePlacement: &InstanceStoragePlacement{
		ContractVersion: 1, BackendKind: "nfs", PlacementRevision: math.MaxInt64, RelationshipPublicID: "relationship",
		PodBinding: storage.NFSPodBinding{Namespace: "ns", ServiceAccountName: "sa", SchedulerName: "scheduler", StorageBindingDigest: "digest"},
		PolicyRef:  storage.NFSPolicyReference{PublicID: "policy", Revision: 1}, ProbeRef: storage.NFSProbeReference{Name: "probe", UID: "uid", Generation: 1},
		EndpointFingerprint: "fingerprint", EligibleNodes: []storage.NFSEligibleNode{{PublicID: "node"}},
	}}}
	b, err := in.Marshal()
	if err != nil {
		t.Fatal(err)
	}
	var out Instance
	if err = out.Unmarshal(b); err != nil {
		t.Fatal(err)
	}
	if out.Spec.Type != "type" || out.Spec.StoragePlacement == nil || out.Spec.StoragePlacement.PlacementRevision != math.MaxInt64 {
		t.Fatal("protobuf field 8/int64 lost")
	}
	clone := out.DeepCopy()
	clone.Spec.StoragePlacement.EligibleNodes[0].PublicID = "other"
	if out.Spec.StoragePlacement.EligibleNodes[0].PublicID != "node" {
		t.Fatal("generated deepcopy aliases placement")
	}
	var raw workercore.Instance
	if err = Convert_v1_Instance_To_v1alpha1_Instance(&out, &raw, nil); !errors.Is(err, ErrReadOnlyPlacement) {
		t.Fatal("backing conversion silently persisted/dropped readonly field", err)
	}
	out.Spec.StoragePlacement = nil
	if err = Convert_v1_Instance_To_v1alpha1_Instance(&out, &raw, nil); err != nil || raw.Spec.Type != "type" {
		t.Fatal("original seven-field conversion changed", err)
	}
}
