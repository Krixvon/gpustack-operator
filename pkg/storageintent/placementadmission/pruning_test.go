package placementadmission

import (
	"context"
	"encoding/json"
	"reflect"
	"testing"

	apiext "k8s.io/apiextensions-apiserver/pkg/apis/apiextensions"
	apiextv1 "k8s.io/apiextensions-apiserver/pkg/apis/apiextensions/v1"
	"k8s.io/apiextensions-apiserver/pkg/apiserver/schema"
	"k8s.io/apiextensions-apiserver/pkg/apiserver/schema/pruning"

	storage "gpustack.ai/gpustack/api/storageintent/v1alpha1"
)

func snapshotSchema(t *testing.T) *schema.Structural {
	t.Helper()
	crd := storage.GetCustomResourceDefinitions()[snapshotKind]
	var internal apiext.JSONSchemaProps
	if err := apiextv1.Convert_v1_JSONSchemaProps_To_apiextensions_JSONSchemaProps(crd.Spec.Versions[0].Schema.OpenAPIV3Schema, &internal, nil); err != nil {
		t.Fatal(err)
	}
	structural, err := schema.NewStructural(&internal)
	if err != nil {
		t.Fatal(err)
	}
	return structural
}

func TestActualPruningPreservesSnapshotExtrasForDenial(t *testing.T) {
	structural := snapshotSchema(t)
	for _, path := range []string{"root", "status", "spec", "podBinding", "policyRef", "probeRef", "eligibleNodes"} {
		t.Run(path, func(t *testing.T) {
			h, clients, req, _, _ := fixture(t, "Active")
			body := asMap(t, req.Object.Raw)
			target := body
			spec := body["spec"].(map[string]any)
			key := "unknown"
			switch path {
			case "status":
				key = "status"
			case "spec":
				target = spec
			case "podBinding", "policyRef", "probeRef":
				target = spec[path].(map[string]any)
			case "eligibleNodes":
				target = spec[path].([]any)[0].(map[string]any)
			}
			target[key] = map[string]any{"private": "not authority"}
			pruned := pruning.PruneWithOptions(body, structural, true, schema.UnknownFieldPathOptions{TrackUnknownFieldPaths: true})
			if len(pruned) != 0 || target[key] == nil {
				t.Fatalf("extra silently pruned: %v", pruned)
			}
			req.Object.Raw = mustJSON(t, body)
			if h.Handle(context.Background(), req).Allowed || len(clients.Actions()) != 0 {
				t.Fatal("extra reached authority or was accepted")
			}
		})
	}
}

func TestPrunedLegalMetadataAndEveryPhaseRemainAccepted(t *testing.T) {
	for _, phase := range []string{"Pending", "Active", "Terminal"} {
		t.Run(phase, func(t *testing.T) {
			h, _, req, _, _ := fixture(t, phase)
			body := asMap(t, req.Object.Raw)
			metadata := body["metadata"].(map[string]any)
			metadata["labels"] = map[string]any{"example.test/key": "value"}
			metadata["annotations"] = map[string]any{"example.test/note": "value"}
			metadata["generation"] = int64(2)
			metadata["ownerReferences"] = []any{}
			metadata["finalizers"] = []any{}
			metadata["managedFields"] = []any{map[string]any{"manager": "backend", "operation": "Update", "apiVersion": storage.GroupVersion.String(), "fieldsType": "FieldsV1", "fieldsV1": map[string]any{"f:spec": map[string]any{}}}}
			before := mustJSON(t, metadata)
			pruning.Prune(body, snapshotSchema(t), true)
			if !reflect.DeepEqual(before, mustJSON(t, body["metadata"])) {
				t.Fatal("legal metadata changed")
			}
			req.Object.Raw = mustJSON(t, body)
			if !h.Handle(context.Background(), req).Allowed {
				t.Fatal("valid pruned carrier denied")
			}
		})
	}
}

func TestRootPreservationDoesNotChangeProbe(t *testing.T) {
	definitions := storage.GetCustomResourceDefinitions()
	if definitions["NFSReachabilityProbe"].Spec.Versions[0].Schema.OpenAPIV3Schema.XPreserveUnknownFields != nil {
		t.Fatal("Snapshot opt-in leaked to Probe")
	}
	for _, kind := range []string{"NFSReachabilityObservation", snapshotKind} {
		flag := definitions[kind].Spec.Versions[0].Schema.OpenAPIV3Schema.XPreserveUnknownFields
		if flag == nil || !*flag {
			t.Fatal("strict carrier root not preserved")
		}
	}
	// Unknown non-authority metadata remains governed by Kubernetes; the handler
	// does not claim it can reject fields pruned by ObjectMeta special handling.
	if _, err := json.Marshal(definitions); err != nil {
		t.Fatal(err)
	}
}
