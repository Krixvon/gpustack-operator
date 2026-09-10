package chart_test

import (
	"bytes"
	"encoding/json"
	"errors"
	"io"
	"os"
	"sort"
	"strings"
	"testing"

	"helm.sh/helm/v3/pkg/chart/loader"
	"helm.sh/helm/v3/pkg/chartutil"
	"helm.sh/helm/v3/pkg/engine"
	rbacv1 "k8s.io/api/rbac/v1"
	kyaml "k8s.io/apimachinery/pkg/util/yaml"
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
	probe := storage["probe"].(map[string]any)["properties"].(map[string]any)
	if probe["enabled"].(map[string]any)["default"] != false {
		t.Fatal("node-local probe must remain separately default dark")
	}
	unmounter := storage["unmounter"].(map[string]any)["properties"].(map[string]any)
	if unmounter["enabled"].(map[string]any)["default"] != false {
		t.Fatal("node-local unmounter must remain separately default dark")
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
		if strings.Contains(key, "templates/storage-api/") ||
			strings.HasSuffix(key, "templates/worker/serviceaccount.yaml") ||
			strings.HasSuffix(key, "templates/worker/deployment.yaml") ||
			strings.HasSuffix(key, "templates/worker/service.yaml") ||
			strings.HasSuffix(key, "templates/device-manager/serviceaccount.yaml") {
			output.WriteString(files[key])
			// Helm renders each template as a separate object stream. Preserve
			// that boundary when this test concatenates selected template files.
			output.WriteString("\n---\n")
		}
	}
	return output.String(), nil
}

func TestExternalInstallOwnershipSuppressesSignedBundleAssetsOnly(t *testing.T) {
	values := enabledValues()
	storage := values["storageAPI"].(map[string]any)
	storage["externalInstallOwnership"] = true
	storage["probe"] = map[string]any{"enabled": true}
	storage["unmounter"] = map[string]any{"enabled": true}
	output, err := render(t, values)
	if err != nil {
		t.Fatal(err)
	}
	for _, forbidden := range []string{
		"storage.gpustack.ai/trusted-install-v1",
		"name: test-gpustack-operator-worker-storage-topology",
		"name: test-gpustack-operator-worker-storage-probe",
		"name: test-gpustack-operator-worker-storage-backend",
		"name: test-gpustack-operator-worker-storage-unmounter",
		"app.kubernetes.io/component: storage-probe",
		"app.kubernetes.io/component: storage-unmounter",
	} {
		if strings.Contains(output, forbidden) {
			t.Fatalf("externally owned asset was rendered again: %q", forbidden)
		}
	}
	for _, required := range []string{"kind: Deployment", "kind: Service", "name: test-gpustack-operator-worker"} {
		if !strings.Contains(output, required) {
			t.Fatalf("runtime worker asset was suppressed: %q", required)
		}
	}
}

func enabledValues() map[string]any {
	return map[string]any{"image": map[string]any{"digest": "sha256:" + strings.Repeat("a", 64)}, "storageAPI": map[string]any{
		"enabled": true, "admissionRuntimeReady": true,
		"releaseNamespace": "gpustack-system", "caBundlePEM": "test-ca",
		"backendReader": map[string]any{
			"url": "https://backend.example", "credentialSecretName": "storage-reader", "credentialSecretKey": "api-key",
		},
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
		"Backend URL absent": {"storageAPI": map[string]any{
			"enabled": true, "admissionRuntimeReady": true, "caBundlePEM": "test-ca",
			"backendReader": map[string]any{"credentialSecretName": "reader", "credentialSecretKey": "api-key"},
		}},
		"Backend credential absent": {"storageAPI": map[string]any{
			"enabled": true, "admissionRuntimeReady": true, "caBundlePEM": "test-ca",
			"backendReader": map[string]any{"url": "https://backend.example"},
		}},
		"operator digest absent": {"storageAPI": map[string]any{
			"enabled": true, "admissionRuntimeReady": true, "caBundlePEM": "test-ca",
			"backendReader": map[string]any{"url": "https://backend.example", "credentialSecretName": "reader", "credentialSecretKey": "api-key"},
		}},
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
		"gpustack/gpustack-operator@sha256:" + strings.Repeat("a", 64),
		"name: nfsreachabilityprobes.storage.gpustack.ai", "scope: Cluster",
		"name: nfsreachabilityobservations.storage.gpustack.ai",
		"name: nfsplacementsnapshots.storage.gpustack.ai",
		"name: nfsdetachintents.storage.gpustack.ai",
		"name: nfsunmountreceipts.storage.gpustack.ai",
		"count/nfsreachabilityobservations.storage.gpustack.ai: \"10000\"",
		"name: v1.worker.gpustack.ai", "name: v1.gpustack.ai", "insecureSkipTLSVerify: false",
		"name: nfs-observation.storage.gpustack.ai", "name: nfs-placement.storage.gpustack.ai",
		"name: probe-leases.storage.gpustack.ai", "path: /validate-storage-gpustack-ai-probe-leases",
		"request.name.startsWith('nfsprobe-')", "-storage-probe')",
		"name: nfs-terminal-carriers.storage.gpustack.ai",
		"path: /validate-storage-gpustack-ai-v1alpha1-nfsterminalcarriers",
		"resources: [nfsdetachintents, \"nfsdetachintents/*\", nfsunmountreceipts, \"nfsunmountreceipts/*\"]",
		"name: nfs-terminal-preparation.storage.gpustack.ai",
		"'storage.gpustack.ai/terminal-anchor' in object.metadata.annotations",
		"request.namespace == 'gpustack-system'",
		"object.metadata.name.startsWith('detach-')",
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
	_, probeWebhook, found := strings.Cut(output, "name: probe-leases.storage.gpustack.ai")
	if !found {
		t.Fatal("probe webhook missing")
	}
	probeWebhook, _, found = strings.Cut(probeWebhook, "\n---")
	if !found {
		t.Fatal("probe webhook document boundary missing")
	}
	if !strings.Contains(probeWebhook, "operations: [\"*\"]") {
		t.Fatal("probe Lease admission did not fail closed for every mutation")
	}
	if !strings.Contains(output, "--external-api-services") {
		t.Fatal("runtime worker did not cede APIService ownership to the external bundle")
	}
	for _, exact := range []string{
		"--storage-placement", "--storage-placement-release-namespace=gpustack-system",
		"--storage-placement-backend-url=https://backend.example",
		"--storage-placement-backend-credential-file=/var/run/gpustack/storage-placement/backend-api-key",
		"--storage-placement-backend-service-account=test-gpustack-operator-worker-storage-backend",
		"--storage-placement-probe-service-account=test-gpustack-operator-worker-storage-probe",
		"--storage-placement-receipt-service-account=test-gpustack-operator-worker-storage-unmounter",
		"--storage-placement-operator-service-account=test-gpustack-operator-worker",
		"--storage-placement-pod-namespace=$(KUBERNETES_POD_NAMESPACE)",
		"--storage-placement-pod-name=$(KUBERNETES_POD_NAME)", "--storage-placement-pod-uid=$(KUBERNETES_POD_UID)",
		"--kube-leader-election-namespace=gpustack-system", "--kube-leader-election-id=worker.gpustack.ai",
		"--kube-leader-lease=15s", "fieldPath: metadata.uid", "secretName: storage-reader", "key: api-key",
	} {
		if !strings.Contains(output, exact) {
			t.Errorf("runtime worker render missing %q", exact)
		}
	}
	if strings.Contains(output, "kind: DaemonSet") {
		t.Fatal("storage API enablement implicitly enabled the node-local unmounter")
	}
}

func TestBackendCompatibilityReadbacksAreExactGetOnly(t *testing.T) {
	output, err := render(t, enabledValues())
	if err != nil {
		t.Fatal(err)
	}
	rules := boundRulesForServiceAccount(t, output, "test-gpustack-operator-worker-storage-backend")
	expected := []struct {
		group     string
		resources []string
		names     []string
	}{
		{"", []string{"resourcequotas"}, []string{"nfs-reachability-observations"}},
		{"", []string{"serviceaccounts"}, []string{
			"test-gpustack-operator-worker-storage-topology",
			"test-gpustack-operator-worker-storage-probe",
			"test-gpustack-operator-worker-storage-backend",
			"test-gpustack-operator-worker-storage-unmounter",
		}},
		{"rbac.authorization.k8s.io", []string{"roles", "rolebindings"}, []string{
			"test-gpustack-operator-worker-storage-probe",
			"test-gpustack-operator-worker-storage-backend",
			"test-gpustack-operator-worker-storage-unmounter",
		}},
		{"apiextensions.k8s.io", []string{"customresourcedefinitions"}, []string{
			"nfsdetachintents.storage.gpustack.ai",
			"nfsplacementsnapshots.storage.gpustack.ai",
			"nfsreachabilityobservations.storage.gpustack.ai",
			"nfsreachabilityprobes.storage.gpustack.ai",
			"nfsunmountreceipts.storage.gpustack.ai",
		}},
		{"apiregistration.k8s.io", []string{"apiservices"}, []string{"v1.worker.gpustack.ai", "v1.gpustack.ai"}},
		{"admissionregistration.k8s.io", []string{"validatingwebhookconfigurations"}, []string{
			"nfs-observation.storage.gpustack.ai",
			"nfs-placement.storage.gpustack.ai",
			"nfs-terminal-carriers.storage.gpustack.ai",
			"placement-leases.storage.gpustack.ai",
			"instance-pods.storage.gpustack.ai",
		}},
		{"rbac.authorization.k8s.io", []string{"clusterroles", "clusterrolebindings"}, []string{
			"test-gpustack-operator-worker-storage-topology",
			"test-gpustack-operator-worker-storage-probe",
			"test-gpustack-operator-worker-storage-backend",
			"test-gpustack-operator-worker-storage-unmounter",
		}},
	}
	key := func(values []string) string {
		copied := append([]string(nil), values...)
		sort.Strings(copied)
		return strings.Join(copied, "\x00")
	}
	for _, wanted := range expected {
		found := false
		for _, rule := range rules {
			if len(rule.APIGroups) != 1 || rule.APIGroups[0] != wanted.group ||
				key(rule.Resources) != key(wanted.resources) {
				continue
			}
			found = true
			if key(rule.Verbs) != "get" || key(rule.ResourceNames) != key(wanted.names) {
				t.Fatalf("compatibility readback is not exact GET-only: %#v", rule)
			}
		}
		if !found {
			t.Fatalf("missing compatibility readback for %s %v", wanted.group, wanted.resources)
		}
	}
}

func canI(rules []rbacv1.PolicyRule, group, resource, verb string) bool {
	contains := func(values []string, wanted string) bool {
		for _, value := range values {
			if value == wanted {
				return true
			}
		}
		return false
	}
	for _, rule := range rules {
		if contains(rule.APIGroups, group) && contains(rule.Resources, resource) && contains(rule.Verbs, verb) {
			return true
		}
	}
	return false
}

type authorizationDocument struct {
	Kind     string `json:"kind"`
	Metadata struct {
		Name      string `json:"name"`
		Namespace string `json:"namespace"`
	} `json:"metadata"`
	Subjects []rbacv1.Subject    `json:"subjects"`
	RoleRef  rbacv1.RoleRef      `json:"roleRef"`
	Rules    []rbacv1.PolicyRule `json:"rules"`
}

func boundRulesForServiceAccount(t *testing.T, output, serviceAccount string) []rbacv1.PolicyRule {
	t.Helper()
	var documents []authorizationDocument
	decoder := kyaml.NewYAMLOrJSONDecoder(bytes.NewBufferString(output), 4096)
	for {
		var document authorizationDocument
		if err := decoder.Decode(&document); errors.Is(err, io.EOF) {
			break
		} else if err != nil {
			t.Fatal(err)
		}
		documents = append(documents, document)
	}

	namespace := ""
	serviceAccountCount := 0
	for _, document := range documents {
		if document.Kind == "ServiceAccount" && document.Metadata.Name == serviceAccount {
			namespace = document.Metadata.Namespace
			serviceAccountCount++
		}
	}
	if serviceAccountCount != 1 {
		t.Fatalf("service account %s rendered %d times", serviceAccount, serviceAccountCount)
	}

	var rules []rbacv1.PolicyRule
	bindingCount := 0
	for _, binding := range documents {
		if (binding.Kind != "RoleBinding" && binding.Kind != "ClusterRoleBinding") || binding.RoleRef.Name != serviceAccount {
			continue
		}
		bindingCount++
		if len(binding.Subjects) != 1 || binding.Subjects[0].Kind != "ServiceAccount" ||
			binding.Subjects[0].Name != serviceAccount || binding.Subjects[0].Namespace != namespace {
			t.Fatalf("binding %s does not bind only %s in namespace %s: %#v", binding.Metadata.Name, serviceAccount, namespace, binding.Subjects)
		}
		roleNamespace := ""
		if binding.Kind == "RoleBinding" {
			if binding.RoleRef.Kind != "Role" || binding.Metadata.Namespace != namespace {
				t.Fatalf("RoleBinding %s crosses namespace or references %s", binding.Metadata.Name, binding.RoleRef.Kind)
			}
			roleNamespace = namespace
		} else if binding.RoleRef.Kind != "ClusterRole" || binding.Metadata.Namespace != "" {
			t.Fatalf("ClusterRoleBinding %s has an invalid scope or role kind", binding.Metadata.Name)
		}

		found := false
		for _, role := range documents {
			if role.Kind == binding.RoleRef.Kind && role.Metadata.Name == binding.RoleRef.Name && role.Metadata.Namespace == roleNamespace {
				rules = append(rules, role.Rules...)
				found = true
				break
			}
		}
		if !found {
			t.Fatalf("binding %s references a missing %s %s", binding.Metadata.Name, binding.RoleRef.Kind, binding.RoleRef.Name)
		}
	}
	if bindingCount == 0 {
		t.Fatalf("service account %s has no binding", serviceAccount)
	}
	return rules
}

func TestStorageRuntimeRolesProvePositiveAndNegativeAuthorization(t *testing.T) {
	output, err := render(t, enabledValues())
	if err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct {
		role, group, resource, verb string
		want                        bool
	}{
		{"test-gpustack-operator-worker-storage-topology", "", "nodes", "patch", true},
		{"test-gpustack-operator-worker-storage-topology", "storage.gpustack.ai", "nfsreachabilityobservations", "create", false},
		{"test-gpustack-operator-worker-storage-probe", "storage.gpustack.ai", "nfsreachabilityprobes", "get", true},
		{"test-gpustack-operator-worker-storage-probe", "storage.gpustack.ai", "nfsreachabilityprobes", "list", true},
		{"test-gpustack-operator-worker-storage-probe", "storage.gpustack.ai", "nfsreachabilityprobes", "watch", false},
		{"test-gpustack-operator-worker-storage-probe", "worker.gpustack.ai", "instancepersistentvolumetypes", "get", true},
		{"test-gpustack-operator-worker-storage-probe", "", "nodes", "get", true},
		{"test-gpustack-operator-worker-storage-probe", "", "pods", "get", true},
		{"test-gpustack-operator-worker-storage-probe", "", "pods", "list", false},
		{"test-gpustack-operator-worker-storage-probe", "", "resourcequotas", "list", true},
		{"test-gpustack-operator-worker-storage-probe", "storage.gpustack.ai", "nfsreachabilityobservations", "list", true},
		{"test-gpustack-operator-worker-storage-probe", "coordination.k8s.io", "leases", "create", true},
		{"test-gpustack-operator-worker-storage-probe", "coordination.k8s.io", "leases", "update", true},
		{"test-gpustack-operator-worker-storage-probe", "coordination.k8s.io", "leases", "list", true},
		{"test-gpustack-operator-worker-storage-probe", "coordination.k8s.io", "leases", "patch", false},
		{"test-gpustack-operator-worker-storage-probe", "coordination.k8s.io", "leases", "watch", false},
		{"test-gpustack-operator-worker-storage-probe", "coordination.k8s.io", "leases", "delete", true},
		{"test-gpustack-operator-worker-storage-probe", "storage.gpustack.ai", "nfsreachabilityobservations", "delete", false},
		{"test-gpustack-operator-worker-storage-probe", "", "secrets", "get", false},
		{"test-gpustack-operator-worker-storage-probe", "", "pods/exec", "create", false},
		{"test-gpustack-operator-worker-storage-backend", "storage.gpustack.ai", "nfsplacementsnapshots", "update", true},
		{"test-gpustack-operator-worker-storage-backend", "storage.gpustack.ai", "nfsreachabilityobservations", "create", false},
		{"test-gpustack-operator-worker-storage-backend", "storage.gpustack.ai", "nfsdetachintents", "create", true},
		{"test-gpustack-operator-worker-storage-backend", "storage.gpustack.ai", "nfsdetachintents", "update", false},
		{"test-gpustack-operator-worker-storage-backend", "storage.gpustack.ai", "nfsunmountreceipts", "delete", true},
		{"test-gpustack-operator-worker-storage-backend", "storage.gpustack.ai", "nfsunmountreceipts", "create", false},
		{"test-gpustack-operator-worker-storage-unmounter", "storage.gpustack.ai", "nfsdetachintents", "watch", true},
		{"test-gpustack-operator-worker-storage-unmounter", "storage.gpustack.ai", "nfsplacementsnapshots", "list", true},
		{"test-gpustack-operator-worker-storage-unmounter", "storage.gpustack.ai", "nfsplacementsnapshots", "watch", false},
		{"test-gpustack-operator-worker-storage-unmounter", "storage.gpustack.ai", "nfsdetachintents", "create", false},
		{"test-gpustack-operator-worker-storage-unmounter", "storage.gpustack.ai", "nfsunmountreceipts", "create", true},
		{"test-gpustack-operator-worker-storage-unmounter", "storage.gpustack.ai", "nfsunmountreceipts", "update", false},
		{"test-gpustack-operator-worker-storage-unmounter", "storage.gpustack.ai", "nfsunmountreceipts", "delete", false},
		{"test-gpustack-operator-worker-storage-unmounter", "coordination.k8s.io", "leases", "get", true},
		{"test-gpustack-operator-worker-storage-unmounter", "coordination.k8s.io", "leases", "create", true},
		{"test-gpustack-operator-worker-storage-unmounter", "coordination.k8s.io", "leases", "update", false},
		{"test-gpustack-operator-worker-storage-unmounter", "coordination.k8s.io", "leases", "delete", false},
		{"test-gpustack-operator-worker-storage-unmounter", "", "nodes", "get", true},
		{"test-gpustack-operator-worker-storage-unmounter", "", "persistentvolumes", "list", true},
		{"test-gpustack-operator-worker-storage-unmounter", "", "pods", "list", true},
		{"test-gpustack-operator-worker-storage-unmounter", "", "pods", "watch", false},
		{"test-gpustack-operator-worker-storage-unmounter", "", "pods/log", "get", false},
		{"test-gpustack-operator-worker-storage-unmounter", "", "pods/exec", "create", false},
		{"test-gpustack-operator-worker-storage-unmounter", "", "secrets", "get", false},
		{"test-gpustack-operator-worker", "storage.gpustack.ai", "nfsplacementsnapshots", "get", true},
		{"test-gpustack-operator-worker", "storage.gpustack.ai", "nfsdetachintents", "get", true},
		{"test-gpustack-operator-worker", "storage.gpustack.ai", "nfsunmountreceipts", "get", true},
		{"test-gpustack-operator-worker", "storage.gpustack.ai", "nfsplacementsnapshots", "create", false},
		{"test-gpustack-operator-worker", "storage.gpustack.ai", "nfsunmountreceipts", "create", false},
		{"test-gpustack-operator-worker", "apiregistration.k8s.io", "apiservices", "create", false},
	} {
		if got := canI(boundRulesForServiceAccount(t, output, tc.role), tc.group, tc.resource, tc.verb); got != tc.want {
			t.Errorf("role %s can-i %s %s.%s = %v, want %v", tc.role, tc.verb, tc.resource, tc.group, got, tc.want)
		}
	}
}

func TestStorageProbeDaemonSetIsExplicitExactlyOncePerIdentityNode(t *testing.T) {
	values := enabledValues()
	values["storageAPI"].(map[string]any)["probe"] = map[string]any{"enabled": true}
	output, err := render(t, values)
	if err != nil {
		t.Fatal(err)
	}
	if count := strings.Count(output, "kind: DaemonSet"); count != 1 {
		t.Fatalf("probe enablement rendered %d DaemonSets", count)
	}
	for _, exact := range []string{
		"name: test-gpustack-operator-worker-storage-probe", "serviceAccountName: test-gpustack-operator-worker-storage-probe",
		"key: storage.gpustack.ai/node-public-id", "operator: Exists", "maxSurge: 0", "hostNetwork: false", "hostPID: false",
		"- storage-node-probe", "- --pod-uid=$(KUBERNETES_POD_UID)", "- --mount-root=/run/gpustack/storage-probe",
		"privileged: false", "allowPrivilegeEscalation: false", "add: [SYS_ADMIN]", "type: Unconfined", "emptyDir: {}",
	} {
		if !strings.Contains(output, exact) {
			t.Errorf("probe render missing %q", exact)
		}
	}
	if strings.Contains(output, "cluster-admin") {
		t.Fatal("probe received cluster-admin")
	}
}

func TestStorageUnmountDaemonSetIsExplicitAndNodeLocal(t *testing.T) {
	values := enabledValues()
	values["storageAPI"].(map[string]any)["unmounter"] = map[string]any{"enabled": true}
	output, err := render(t, values)
	if err != nil {
		t.Fatal(err)
	}
	for _, exact := range []string{
		"kind: DaemonSet", "name: test-gpustack-operator-worker-storage-unmounter", "hostPID: true",
		"serviceAccountName: test-gpustack-operator-worker-storage-unmounter", "privileged: true",
		"- storage-unmounter", "- --node-name=$(KUBERNETES_NODE_NAME)", "- --operation-timeout=10s",
		"- --leader-lease-name=worker.gpustack.ai", "- --leader-lease-duration=15s",
		"- --operator-namespace=operator-system", "- --operator-service-account=test-gpustack-operator-worker",
		"path: /var/lib/gpustack/storage-unmounter", "type: DirectoryOrCreate",
	} {
		if !strings.Contains(output, exact) {
			t.Errorf("unmounter render missing %q", exact)
		}
	}
}
