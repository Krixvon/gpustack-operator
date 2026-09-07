package v1alpha1

import (
	"context"
	"encoding/json"
	"reflect"
	"slices"
	"strings"
	"testing"

	apiext "k8s.io/apiextensions-apiserver/pkg/apis/apiextensions"
	apiextv1 "k8s.io/apiextensions-apiserver/pkg/apis/apiextensions/v1"
	crdvalidation "k8s.io/apiextensions-apiserver/pkg/apis/apiextensions/validation"
	"k8s.io/apiextensions-apiserver/pkg/apiserver/schema"
	"k8s.io/apiextensions-apiserver/pkg/apiserver/schema/cel"
	schemavalidation "k8s.io/apiextensions-apiserver/pkg/apiserver/validation"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/util/validation/field"
)

func TestGeneratedStorageCRDContract(t *testing.T) {
	cases := []struct {
		kind   string
		scope  apiextv1.ResourceScope
		fields string
	}{
		{"NFSReachabilityProbe", apiextv1.ClusterScoped, "contractVersion policyRef clusterPublicID persistentVolumeTypeRef endpointFingerprint targets intervalSeconds timeoutSeconds maxOutstandingIntervals"},
		{"NFSReachabilityObservation", apiextv1.NamespaceScoped, "contractVersion probeRef policyRef clusterPublicID endpointFingerprint node intervalStartedAt observedAt outcome"},
		{"NFSPlacementSnapshot", apiextv1.NamespaceScoped, "contractVersion instancePublicID publicationGeneration phase placementRevision relationshipPublicID candidatePlacementRevision candidateDigest podBinding policyRef probeRef endpointFingerprint eligibleNodes"},
		{"NFSDetachIntent", apiextv1.NamespaceScoped, "contractVersion publicationGeneration leaseUID leaseResourceVersion fenceEpoch holderIdentity instancePublicID instanceUID relationshipPublicID pvUID ownerPodUIDs nodePublicID nodeUID"},
		{"NFSUnmountReceipt", apiextv1.NamespaceScoped, "contractVersion publicationGeneration leaseUID leaseResourceVersion fenceEpoch holderIdentity instancePublicID instanceUID relationshipPublicID pvUID ownerPodUIDs nodePublicID nodeUID intentUID"},
	}
	definitions := GetCustomResourceDefinitions()
	if len(definitions) != len(cases) {
		t.Fatalf("got %d CRDs, want exactly five storage carriers", len(definitions))
	}
	for _, tc := range cases {
		t.Run(tc.kind, func(t *testing.T) {
			crd := definitions[tc.kind]
			if crd == nil || crd.Spec.Group != "storage.gpustack.ai" || crd.Spec.Scope != tc.scope {
				t.Fatalf("wrong group or scope: %#v", crd)
			}
			if len(crd.Spec.Versions) != 1 || crd.Spec.Versions[0].Name != "v1alpha1" || !crd.Spec.Versions[0].Served || !crd.Spec.Versions[0].Storage {
				t.Fatal("wrong served/storage version")
			}
			if crd.Spec.Versions[0].Subresources != nil {
				t.Fatal("carriers must not expose an operator-owned status subresource")
			}
			actual := make([]string, 0)
			for name := range crd.Spec.Versions[0].Schema.OpenAPIV3Schema.Properties["spec"].Properties {
				actual = append(actual, name)
			}
			want := strings.Fields(tc.fields)
			slices.Sort(actual)
			slices.Sort(want)
			if !reflect.DeepEqual(actual, want) {
				t.Fatalf("wire fields got %v, want %v", actual, want)
			}
			if tc.kind == "NFSUnmountReceipt" {
				required := slices.Clone(crd.Spec.Versions[0].Schema.OpenAPIV3Schema.Properties["spec"].Required)
				slices.Sort(required)
				if !reflect.DeepEqual(required, want) {
					t.Fatalf("required wire fields got %v, want every receipt field %v", required, want)
				}
			}
			internal := new(apiext.CustomResourceDefinition)
			apiextv1.SetDefaults_CustomResourceDefinition(crd)
			if err := apiextv1.Convert_v1_CustomResourceDefinition_To_apiextensions_CustomResourceDefinition(crd, internal, nil); err != nil {
				t.Fatal(err)
			}
			// The apiserver records this on creation; no live cluster is contacted.
			internal.Status.StoredVersions = []string{"v1alpha1"}
			if errs := crdvalidation.ValidateCustomResourceDefinition(context.Background(), internal); len(errs) != 0 {
				t.Fatalf("CRD structural/CEL validation: %v", errs)
			}
		})
	}
}

func TestStorageSchemaRejectsInvalidPrimitiveFields(t *testing.T) {
	cases := []struct {
		name string
		kind string
		body string
		path string
	}{
		{"probe version", "NFSReachabilityProbe", `{"contractVersion":2}`, "contractVersion"},
		{"probe interval", "NFSReachabilityProbe", `{"intervalSeconds":61}`, "intervalSeconds"},
		{"probe timeout", "NFSReachabilityProbe", `{"timeoutSeconds":11}`, "timeoutSeconds"},
		{"probe backlog", "NFSReachabilityProbe", `{"maxOutstandingIntervals":11}`, "maxOutstandingIntervals"},
		{"observation outcome", "NFSReachabilityObservation", `{"outcome":"error"}`, "outcome"},
		{"observation noncanonical seconds", "NFSReachabilityObservation", `{"intervalStartedAt":"2026-09-06T12:00:01Z"}`, "intervalStartedAt"},
		{"observation offset", "NFSReachabilityObservation", `{"intervalStartedAt":"2026-09-06T12:00:00+00:00"}`, "intervalStartedAt"},
		{"observation fractional interval", "NFSReachabilityObservation", `{"intervalStartedAt":"2026-09-06T12:00:00.0Z"}`, "intervalStartedAt"},
		{"snapshot phase", "NFSPlacementSnapshot", `{"phase":"Ready"}`, "phase"},
		{"snapshot generation", "NFSPlacementSnapshot", `{"publicationGeneration":0}`, "publicationGeneration"},
		{"snapshot revision", "NFSPlacementSnapshot", `{"placementRevision":-1}`, "placementRevision"},
		{"empty eligible set", "NFSPlacementSnapshot", `{"eligibleNodes":[]}`, "eligibleNodes"},
		{"intent contract version", "NFSDetachIntent", `{"contractVersion":2}`, "contractVersion"},
		{"intent generation", "NFSDetachIntent", `{"publicationGeneration":0}`, "publicationGeneration"},
		{"receipt fence epoch", "NFSUnmountReceipt", `{"fenceEpoch":0}`, "fenceEpoch"},
		{"receipt intent UID", "NFSUnmountReceipt", `{"intentUID":""}`, "intentUID"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			props := internalSpecSchema(t, tc.kind)
			validator, _, err := schemavalidation.NewSchemaValidator(props)
			if err != nil {
				t.Fatal(err)
			}
			var obj any
			if err := json.Unmarshal([]byte(tc.body), &obj); err != nil {
				t.Fatal(err)
			}
			errs := schemavalidation.ValidateCustomResource(field.NewPath("spec"), obj, validator)
			for _, problem := range errs {
				if problem.Field == "spec."+tc.path && problem.Type != field.ErrorTypeRequired {
					return
				}
			}
			t.Fatalf("did not reject %s: %v", tc.path, errs)
		})
	}
}

func TestSnapshotPhaseCEL(t *testing.T) {
	props := internalSpecSchema(t, "NFSPlacementSnapshot")
	structural, err := schema.NewStructural(props)
	if err != nil {
		t.Fatal(err)
	}
	validator := cel.NewValidator(structural, false, 100000)
	if validator == nil {
		t.Fatal("phase CEL rules not generated")
	}
	cases := []struct {
		name  string
		body  string
		valid bool
	}{
		{"initial Pending", `{"phase":"Pending","placementRevision":0,"candidatePlacementRevision":1,"candidateDigest":"digest"}`, true},
		{"Pending skips revision", `{"phase":"Pending","placementRevision":0,"candidatePlacementRevision":2,"candidateDigest":"digest"}`, false},
		{"Pending leaks authority", `{"phase":"Pending","placementRevision":0,"candidatePlacementRevision":1,"candidateDigest":"digest","endpointFingerprint":"f"}`, false},
		{"Terminal", `{"phase":"Terminal","placementRevision":1}`, true},
		{"Terminal leaks candidates", `{"phase":"Terminal","placementRevision":1,"candidateDigest":"digest"}`, false},
		{"Terminal leaks authority", `{"phase":"Terminal","placementRevision":1,"eligibleNodes":[]}`, false},
		{"incomplete Active", `{"phase":"Active","placementRevision":1}`, false},
		{"Active", `{"phase":"Active","placementRevision":1,"podBinding":{},"policyRef":{},"probeRef":{},"endpointFingerprint":"f","eligibleNodes":[]}`, true},
		{"zero revision Active", `{"phase":"Active","placementRevision":0,"podBinding":{},"policyRef":{},"probeRef":{},"endpointFingerprint":"f","eligibleNodes":[]}`, false},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			var obj map[string]any
			if err := json.Unmarshal([]byte(tc.body), &obj); err != nil {
				t.Fatal(err)
			}
			// Match the integer-valued representation used by Kubernetes CEL.
			for _, name := range []string{"placementRevision", "candidatePlacementRevision"} {
				if value, ok := obj[name].(float64); ok {
					obj[name] = int64(value)
				}
			}
			errs, _ := validator.Validate(context.Background(), field.NewPath("spec"), structural, obj, nil, 100000)
			if (len(errs) == 0) != tc.valid {
				t.Fatalf("valid=%v, got %v", tc.valid, errs)
			}
		})
	}
}

func TestCompleteStorageWireBodies(t *testing.T) {
	cases := []struct {
		kind string
		spec string
	}{
		{"NFSReachabilityProbe", `{"contractVersion":1,"policyRef":{"publicID":"policy","revision":1},"clusterPublicID":"cluster","persistentVolumeTypeRef":{"name":"pvt"},"endpointFingerprint":"fingerprint","targets":[],"intervalSeconds":60,"timeoutSeconds":10,"maxOutstandingIntervals":10}`},
		{"NFSReachabilityObservation", `{"contractVersion":1,"probeRef":{"name":"probe","uid":"probe-uid","generation":1},"policyRef":{"publicID":"policy","revision":1},"clusterPublicID":"cluster","endpointFingerprint":"fingerprint","node":{"publicID":"node","name":"node-name","uid":"node-uid"},"intervalStartedAt":"2026-09-06T12:00:00Z","observedAt":"2026-09-06T12:00:05Z","outcome":"success"}`},
		{"NFSPlacementSnapshot", `{"contractVersion":1,"instancePublicID":"instance","publicationGeneration":1,"phase":"Pending","placementRevision":0,"relationshipPublicID":"relationship","candidatePlacementRevision":1,"candidateDigest":"digest"}`},
		{"NFSPlacementSnapshot", `{"contractVersion":1,"instancePublicID":"instance","publicationGeneration":1,"phase":"Active","placementRevision":1,"relationshipPublicID":"relationship","podBinding":{"namespace":"tenant","serviceAccountName":"instance","schedulerName":"default-scheduler","storageBindingDigest":"digest"},"policyRef":{"publicID":"policy","revision":1},"probeRef":{"name":"probe","uid":"probe-uid","generation":1},"endpointFingerprint":"fingerprint","eligibleNodes":[{"publicID":"node","name":"node-name","uid":"node-uid","identityLabelValue":"node","proofObservedAt":"2026-09-06T12:00:00Z","proofExpiresAt":"2026-09-06T12:05:00Z"}]}`},
		{"NFSPlacementSnapshot", `{"contractVersion":1,"instancePublicID":"instance","publicationGeneration":2,"phase":"Terminal","placementRevision":1,"relationshipPublicID":"relationship"}`},
		{"NFSDetachIntent", `{"contractVersion":1,"publicationGeneration":2,"leaseUID":"lease-uid","leaseResourceVersion":"10","fenceEpoch":7,"holderIdentity":"backend-publisher/instance","instancePublicID":"instance","instanceUID":"instance-uid","relationshipPublicID":"relationship","pvUID":"pv-uid","ownerPodUIDs":[],"nodePublicID":"node","nodeUID":"node-uid"}`},
		{"NFSUnmountReceipt", `{"contractVersion":1,"publicationGeneration":2,"leaseUID":"lease-uid","leaseResourceVersion":"10","fenceEpoch":7,"holderIdentity":"backend-publisher/instance","instancePublicID":"instance","instanceUID":"instance-uid","relationshipPublicID":"relationship","pvUID":"pv-uid","ownerPodUIDs":[],"nodePublicID":"node","nodeUID":"node-uid","intentUID":"intent-uid"}`},
	}
	for _, tc := range cases {
		t.Run(tc.kind, func(t *testing.T) {
			props := internalSpecSchema(t, tc.kind)
			validator, _, err := schemavalidation.NewSchemaValidator(props)
			if err != nil {
				t.Fatal(err)
			}
			var body any
			if err := json.Unmarshal([]byte(tc.spec), &body); err != nil {
				t.Fatal(err)
			}
			if errs := schemavalidation.ValidateCustomResource(field.NewPath("spec"), body, validator); len(errs) != 0 {
				t.Fatal(errs)
			}
		})
	}
}

func TestStorageSchemeAndDeepCopy(t *testing.T) {
	scheme := runtime.NewScheme()
	if err := AddToScheme(scheme); err != nil {
		t.Fatal(err)
	}
	for kind := range GetCustomResourceDefinitions() {
		if _, err := scheme.New(SchemeGroupVersion.WithKind(kind)); err != nil {
			t.Fatal(err)
		}
		if _, err := scheme.New(SchemeGroupVersion.WithKind(kind + "List")); err != nil {
			t.Fatal(err)
		}
	}
	probe := &NFSReachabilityProbe{Spec: NFSReachabilityProbeSpec{Targets: []NFSProbeTarget{{NodePublicID: "original"}}}}
	cloned := probe.DeepCopy()
	cloned.Spec.Targets[0].NodePublicID = "changed"
	if probe.Spec.Targets[0].NodePublicID != "original" {
		t.Fatal("DeepCopy shares target slice")
	}
	intent := &NFSDetachIntent{Spec: NFSTerminalBinding{OwnerPodUIDs: []string{"original"}}}
	intentClone := intent.DeepCopy()
	intentClone.Spec.OwnerPodUIDs[0] = "changed"
	if intent.Spec.OwnerPodUIDs[0] != "original" {
		t.Fatal("terminal DeepCopy shares owner Pod UID slice")
	}
}

func TestGeneratedTimestampFormats(t *testing.T) {
	definitions := GetCustomResourceDefinitions()
	observation := definitions["NFSReachabilityObservation"].Spec.Versions[0].Schema.OpenAPIV3Schema.Properties["spec"]
	snapshot := definitions["NFSPlacementSnapshot"].Spec.Versions[0].Schema.OpenAPIV3Schema.Properties["spec"]
	node := snapshot.Properties["eligibleNodes"].Items.Schema
	for name, props := range map[string]apiextv1.JSONSchemaProps{
		"observedAt":      observation.Properties["observedAt"],
		"proofObservedAt": node.Properties["proofObservedAt"],
		"proofExpiresAt":  node.Properties["proofExpiresAt"],
	} {
		if props.Format != "date-time" {
			t.Errorf("%s format=%q, want OpenAPI date-time", name, props.Format)
		}
	}
}

func internalSpecSchema(t *testing.T, kind string) *apiext.JSONSchemaProps {
	t.Helper()
	props := GetCustomResourceDefinitions()[kind].Spec.Versions[0].Schema.OpenAPIV3Schema.Properties["spec"]
	internal := new(apiext.JSONSchemaProps)
	if err := apiextv1.Convert_v1_JSONSchemaProps_To_apiextensions_JSONSchemaProps(&props, internal, nil); err != nil {
		t.Fatal(err)
	}
	return internal
}
