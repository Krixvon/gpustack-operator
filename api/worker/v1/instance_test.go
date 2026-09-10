package v1

import (
	"bytes"
	"errors"
	"math"
	"reflect"
	"testing"

	storage "gpustack.ai/gpustack/api/storageintent/v1alpha1"
	workercore "gpustack.ai/gpustack/api/worker/v1alpha1"
)

func TestV1OnlyPlacementGeneratedProtobufDeepCopyAndConversion(t *testing.T) {
	in := &Instance{Spec: InstanceSpec{Type: "type", NodeName: "node-a", StoragePlacement: &InstanceStoragePlacement{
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
		t.Fatal("protobuf field 9/int64 lost")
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
	if err = Convert_v1_Instance_To_v1alpha1_Instance(&out, &raw, nil); err != nil || raw.Spec.Type != "type" || raw.Spec.NodeName != "node-a" {
		t.Fatal("existing fields changed during conversion", err)
	}
}

// This payload was encoded by the pre-integration InstanceSpec: field 8 is
// the node name. It must never be interpreted as a placement message.
func TestInstanceSpecPreservesNodeNameWireAndConversion(t *testing.T) {
	golden := []byte{0x42, 0x06, 'n', 'o', 'd', 'e', '-', 'a'}
	var spec InstanceSpec
	if err := spec.Unmarshal(golden); err != nil {
		t.Fatal(err)
	}
	if spec.NodeName != "node-a" || spec.StoragePlacement != nil {
		t.Fatalf("legacy node pin changed: %#v", spec)
	}
	encoded, err := spec.Marshal()
	if err != nil || !bytes.Contains(encoded, golden) {
		t.Fatalf("node pin wire changed: %x, %v", encoded, err)
	}
	var raw workercore.InstanceSpec
	if err := raw.Unmarshal(encoded); err != nil || raw.NodeName != spec.NodeName {
		t.Fatalf("legacy decoder lost node pin: %#v, %v", raw, err)
	}
	spec.Stop = true
	if err := Convert_v1_InstanceSpec_To_v1alpha1_InstanceSpec(&spec, &raw, nil); err != nil {
		t.Fatal(err)
	}
	var restored InstanceSpec
	if err := Convert_v1alpha1_InstanceSpec_To_v1_InstanceSpec(&raw, &restored, nil); err != nil || !reflect.DeepEqual(spec, restored) {
		t.Fatalf("conversion lost existing fields: %#v, %v", restored, err)
	}
}

func TestInstanceSpecPlacementUsesDistinctWireField(t *testing.T) {
	// field 9, a two-byte message containing contractVersion=1.
	golden := []byte{0x4a, 0x02, 0x08, 0x01}
	var spec InstanceSpec
	if err := spec.Unmarshal(golden); err != nil {
		t.Fatal(err)
	}
	if spec.NodeName != "" || spec.StoragePlacement == nil || spec.StoragePlacement.ContractVersion != 1 {
		t.Fatalf("placement field 9 not decoded: %#v", spec)
	}
	encoded, err := spec.Marshal()
	if err != nil {
		t.Fatal(err)
	}
	var restored InstanceSpec
	if err := restored.Unmarshal(encoded); err != nil || !reflect.DeepEqual(spec, restored) {
		t.Fatalf("placement roundtrip lost data: %#v, %v", restored, err)
	}
	var raw workercore.InstanceSpec
	if err := Convert_v1_InstanceSpec_To_v1alpha1_InstanceSpec(&spec, &raw, nil); !errors.Is(err, ErrReadOnlyPlacement) {
		t.Fatalf("conversion silently discarded placement: %v", err)
	}
}
