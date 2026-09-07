package chart_test

import (
	"encoding/json"
	"os"
	"sort"
	"strings"
	"testing"

	"helm.sh/helm/v3/pkg/chart/loader"
	"helm.sh/helm/v3/pkg/chartutil"
	"helm.sh/helm/v3/pkg/engine"
)

func TestStorageAPIValuesSchemaDeclaresDarkDefaults(t *testing.T) {
	data, err := os.ReadFile("values.schema.json")
	if err != nil {
		t.Fatal(err)
	}
	var schema map[string]any
	if err := json.Unmarshal(data, &schema); err != nil {
		t.Fatal(err)
	}
	properties := schema["properties"].(map[string]any)
	storage := properties["storageAPI"].(map[string]any)["properties"].(map[string]any)
	if storage["enabled"].(map[string]any)["default"] != false || storage["admissionRuntimeReady"].(map[string]any)["default"] != false {
		t.Fatal("storage API schema must remain default dark")
	}
}

func render(t *testing.T, values map[string]any) (string, error) {
	t.Helper()
	chart, err := loader.Load(".")
	if err != nil {
		t.Fatal(err)
	}
	coalesced, err := chartutil.CoalesceValues(chart, values)
	if err != nil {
		return "", err
	}
	context, err := chartutil.ToRenderValues(chart, coalesced, chartutil.ReleaseOptions{Name: "test", Namespace: "operator-system", IsInstall: true}, chartutil.DefaultCapabilities)
	if err != nil {
		return "", err
	}
	files, err := engine.Render(chart, context)
	if err != nil {
		return "", err
	}
	keys := make([]string, 0, len(files))
	for key := range files {
		keys = append(keys, key)
	}
	sort.Strings(keys)
	var output strings.Builder
	for _, key := range keys {
		if strings.HasSuffix(key, "templates/storage-api/install-bundle.yaml") {
			output.WriteString(files[key])
		}
	}
	return output.String(), nil
}

func enabledValues() map[string]any {
	return map[string]any{"storageAPI": map[string]any{
		"enabled": true, "admissionRuntimeReady": true,
		"releaseNamespace": "gpustack-system", "caBundlePEM": "test-ca",
	}}
}

func TestStorageAPIBundleIsDarkWithoutCompletePrerequisites(t *testing.T) {
	output, err := render(t, nil)
	if err != nil {
		t.Fatal(err)
	}
	if strings.Contains(output, "storage.gpustack.ai") {
		t.Fatal("default chart rendered the dark storage API")
	}

	for name, values := range map[string]map[string]any{
		"runtime not attested": {"storageAPI": map[string]any{"enabled": true, "caBundlePEM": "test-ca"}},
		"CA absent":            {"storageAPI": map[string]any{"enabled": true, "admissionRuntimeReady": true}},
	} {
		t.Run(name, func(t *testing.T) {
			if _, err := render(t, values); err == nil {
				t.Fatal("incomplete storage API prerequisites rendered")
			}
		})
	}
}

func TestStorageAPIBundleRendersExactExternalContract(t *testing.T) {
	output, err := render(t, enabledValues())
	if err != nil {
		t.Fatal(err)
	}
	for _, exact := range []string{
		"name: nfsreachabilityprobes.storage.gpustack.ai", "scope: Cluster",
		"name: nfsreachabilityobservations.storage.gpustack.ai",
		"name: nfsplacementsnapshots.storage.gpustack.ai",
		"count/nfsreachabilityobservations.storage.gpustack.ai: \"10000\"",
		"name: v1.worker.gpustack.ai", "insecureSkipTLSVerify: false",
		"name: nfs-observation.storage.gpustack.ai", "name: nfs-placement.storage.gpustack.ai",
		"name: placement-leases.storage.gpustack.ai", "name: instance-pods.storage.gpustack.ai",
		"failurePolicy: Fail", "matchPolicy: Exact", "caBundle: dGVzdC1jYQ==",
	} {
		if !strings.Contains(output, exact) {
			t.Fatalf("rendered bundle missing %q", exact)
		}
	}
	if strings.Contains(output, "kind: Job") || strings.Contains(output, "name: cluster-admin") {
		t.Fatal("external bundle introduced an in-cluster installer or cluster-admin")
	}
}
