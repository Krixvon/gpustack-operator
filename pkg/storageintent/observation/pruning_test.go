package observation

import (
	"context"
	"reflect"
	"testing"
	"time"

	apiext "k8s.io/apiextensions-apiserver/pkg/apis/apiextensions"
	apiextv1 "k8s.io/apiextensions-apiserver/pkg/apis/apiextensions/v1"
	"k8s.io/apiextensions-apiserver/pkg/apiserver/schema"
	"k8s.io/apiextensions-apiserver/pkg/apiserver/schema/pruning"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apiserver/pkg/registry/rest"

	storage "gpustack.ai/gpustack/api/storageintent/v1alpha1"
)

func observationSchema(t *testing.T) *schema.Structural {
	t.Helper()
	crd := storage.GetCustomResourceDefinitions()[observationKind]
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

func TestGeneratedPruningPreservesUnknownsForAdmissionDenial(t *testing.T) {
	structural := observationSchema(t)
	for _, path := range []string{"root", "status", "spec", "probeRef", "policyRef", "node"} {
		t.Run(path, func(t *testing.T) {
			body := fixtureBody()
			var target map[string]any
			switch path {
			case "root", "status":
				target = body
			case "spec":
				target = body["spec"].(map[string]any)
			default:
				target = body["spec"].(map[string]any)[path].(map[string]any)
			}
			key := "unknown"
			if path == "status" {
				key = "status"
			}
			target[key] = map[string]any{"private": "not evidence"}
			// Exercise the actual fixed Kubernetes pruning algorithm, not a mock
			// that assumes the webhook sees the pre-pruning client request.
			pruned := pruning.PruneWithOptions(body, structural, true, schema.UnknownFieldPathOptions{TrackUnknownFieldPaths: true})
			if len(pruned) != 0 || target[key] == nil {
				t.Fatalf("unknown silently pruned: %v", pruned)
			}
			h, clients := fixtureHandler(t)
			if h.Handle(context.Background(), requestFor(t, body)).Allowed {
				t.Fatal("preserved unknown accepted")
			}
			if len(clients.Actions()) != 0 {
				t.Fatal("unknown reached authority APIs")
			}
		})
	}
	// Snapshot now independently opts into strict admission preservation; the
	// Probe remains outside both preservation changes.
	for _, kind := range []string{"NFSReachabilityProbe"} {
		crd := storage.GetCustomResourceDefinitions()[kind]
		if crd.Spec.Versions[0].Schema.OpenAPIV3Schema.XPreserveUnknownFields != nil {
			t.Fatalf("root preservation leaked to %s", kind)
		}
	}
}

func TestPruningAndAdmissionAllowKubernetesMetadata(t *testing.T) {
	body := fixtureBody()
	metadata := body["metadata"].(map[string]any)
	metadata["labels"] = map[string]any{"example.test/key": "value"}
	metadata["annotations"] = map[string]any{"example.test/note": "value"}
	metadata["generation"] = int64(1)
	metadata["finalizers"] = []any{}
	metadata["ownerReferences"] = []any{}
	metadata["managedFields"] = []any{map[string]any{
		"manager": "probe", "operation": "Update", "apiVersion": "storage.gpustack.ai/v1alpha1",
		"time": "2026-09-06T12:00:00Z", "fieldsType": "FieldsV1", "fieldsV1": map[string]any{"f:spec": map[string]any{}},
	}}
	before := string(mustJSON(t, metadata))
	pruning.Prune(body, observationSchema(t), true)
	if string(mustJSON(t, body["metadata"])) != before {
		t.Fatal("Kubernetes metadata was pruned")
	}
	h, _ := fixtureHandler(t)
	if !h.Handle(context.Background(), requestFor(t, body)).Allowed {
		t.Fatal("valid Kubernetes metadata rejected")
	}
}

func TestAPIServerSystemMetadataOverwritesClientClock(t *testing.T) {
	// This tests the real system-field primitive on the same Unstructured type
	// used by CRD storage. Store.create ordering is source-verified separately;
	// this is not an end-to-end cluster or authenticated transport test.
	obj := &unstructured.Unstructured{Object: fixtureBody()}
	obj.Object["metadata"].(map[string]any)["creationTimestamp"] = "1000-01-01T00:00:00Z"
	obj.Object["metadata"].(map[string]any)["deletionTimestamp"] = "2026-09-06T12:00:00Z"
	obj.Object["metadata"].(map[string]any)["deletionGracePeriodSeconds"] = int64(0)
	rest.WipeObjectMetaSystemFields(obj)
	if obj.GetDeletionTimestamp() != nil || obj.GetDeletionGracePeriodSeconds() != nil {
		t.Fatal("CREATE system-field wipe did not clear forged termination metadata")
	}
	before := time.Now().UTC().Truncate(time.Second)
	rest.FillObjectMetaSystemFields(obj)
	after := time.Now().UTC()
	created := obj.GetCreationTimestamp().Time
	if created.Before(before) || created.After(after) || obj.GetUID() == "server-assigned-uid" || obj.GetUID() == "" {
		t.Fatal("API-server system fields did not replace forged client metadata")
	}
	if !reflect.DeepEqual(created, created.Truncate(time.Second)) {
		t.Fatal("unexpected API metadata precision; review clock contract")
	}
	if _, err := parseWhole(obj.Object["metadata"].(map[string]any)["creationTimestamp"].(string)); err != nil {
		t.Fatal("unexpected clock serialization")
	}
}
