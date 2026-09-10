package worker

import (
	"bytes"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/spf13/pflag"
	"helm.sh/helm/v3/pkg/chart/loader"
	"helm.sh/helm/v3/pkg/chartutil"
	"helm.sh/helm/v3/pkg/engine"
	appsv1 "k8s.io/api/apps/v1"
	"k8s.io/client-go/rest"
	"sigs.k8s.io/yaml"

	fixture "gpustack.ai/gpustack/internal/storageplacementtest"
	"gpustack.ai/gpustack/pkg/manager"
	"gpustack.ai/gpustack/pkg/storageintent/observation"
	"gpustack.ai/gpustack/pkg/storageintent/probefence"
	"gpustack.ai/gpustack/pkg/storageintent/terminaladmission"
)

func renderedStorageWorkerArgs(t *testing.T) []string {
	t.Helper()
	chart, err := loader.Load(filepath.Join("..", "..", "deploy", "gpustack-operator", "chart"))
	if err != nil {
		t.Fatal(err)
	}
	values, err := chartutil.CoalesceValues(chart, map[string]any{"image": map[string]any{"digest": "sha256:" + strings.Repeat("a", 64)}, "storageAPI": map[string]any{
		"enabled": true, "admissionRuntimeReady": true, "releaseNamespace": "release", "caBundlePEM": "test-ca",
		"leaderLeaseName": "leader.gpustack.ai",
		"backendReader": map[string]any{
			"url": "https://backend.example", "credentialSecretName": "storage-reader", "credentialSecretKey": "api-key",
		},
	}})
	if err != nil {
		t.Fatal(err)
	}
	context, err := chartutil.ToRenderValues(chart, values, chartutil.ReleaseOptions{
		Name: "test", Namespace: "operator-system", IsInstall: true,
	}, chartutil.DefaultCapabilities)
	if err != nil {
		t.Fatal(err)
	}
	files, err := engine.Render(chart, context)
	if err != nil {
		t.Fatal(err)
	}
	for name, document := range files {
		if !strings.HasSuffix(name, "templates/worker/deployment.yaml") {
			continue
		}
		var deployment appsv1.Deployment
		if err := yaml.Unmarshal([]byte(document), &deployment); err != nil {
			t.Fatal(err)
		}
		if len(deployment.Spec.Template.Spec.Containers) != 1 {
			t.Fatalf("rendered worker containers=%d", len(deployment.Spec.Template.Spec.Containers))
		}
		return deployment.Spec.Template.Spec.Containers[0].Args
	}
	t.Fatal("rendered worker Deployment missing")
	return nil
}

func parseRenderedStorageOptions(t *testing.T, credentialFile string) *Options {
	t.Helper()
	options := NewOptions()
	flags := pflag.NewFlagSet("worker", pflag.ContinueOnError)
	options.AddFlags(flags)
	rendered := renderedStorageWorkerArgs(t)
	args := make([]string, 0, len(rendered))
	for _, arg := range rendered {
		switch arg {
		case "gpustack-operator", "worker", "-v=2":
			continue
		}
		arg = strings.ReplaceAll(arg, "$(KUBERNETES_POD_NAMESPACE)", "operator-system")
		arg = strings.ReplaceAll(arg, "$(KUBERNETES_POD_NAME)", "operator-0")
		arg = strings.ReplaceAll(arg, "$(KUBERNETES_POD_UID)", "operator-uid")
		if strings.HasPrefix(arg, "--storage-placement-backend-credential-file=") {
			arg = "--storage-placement-backend-credential-file=" + credentialFile
		}
		args = append(args, arg)
	}
	if err := flags.Parse(args); err != nil {
		t.Fatal(err)
	}
	return options
}

func TestRenderedStorageFlagsComposeRuntimeAndReachTerminalHandler(t *testing.T) {
	credentialFile := filepath.Join(t.TempDir(), "backend-api-key")
	if err := os.WriteFile(credentialFile, []byte("test-credential\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	options := parseRenderedStorageOptions(t, credentialFile)
	f := fixture.New(t)
	m := &manager.Config{
		LoopbackKubeRestConfig: rest.Config{Host: "https://127.0.0.1", TLSClientConfig: rest.TLSClientConfig{Insecure: true}},
		LoopbackKubeHTTPClient: &http.Client{},
		LoopbackKubeClient:     f.Clients,
		KubeLeaderElection:     options.ManagerOptions.KubeLeaderElection,
		KubeLeaderNamespace:    options.ManagerOptions.KubeLeaderNamespace,
		KubeLeaderElectionID:   options.ManagerOptions.KubeLeaderElectionID,
		KubeLeaderLease:        options.ManagerOptions.KubeLeaderLease,
	}
	config, err := options.storagePlacement.complete(m)
	if err != nil {
		t.Fatal(err)
	}
	runtime, err := newStoragePlacementRuntime(config, m)
	if err != nil || runtime == nil {
		t.Fatal("rendered production arguments did not compose the runtime", err)
	}
	handler := runtime.webhookHandlers()[terminaladmission.WebhookPath]
	if handler == nil {
		t.Fatal("terminal carrier endpoint was not wired")
	}
	response := httptest.NewRecorder()
	request := httptest.NewRequest(http.MethodPost, terminaladmission.WebhookPath, bytes.NewBufferString("{}"))
	request.Header.Set("Content-Type", "application/json")
	handler.ServeHTTP(response, request)
	if response.Code == http.StatusNotFound {
		t.Fatal("terminal carrier endpoint is unreachable")
	}
	for _, path := range []string{observation.WebhookPath, probefence.WebhookPath} {
		if runtime.webhookHandlers()[path] == nil {
			t.Fatalf("node probe admission endpoint %s is unreachable", path)
		}
	}
}

func TestStoragePlacementOptionsStayDarkWithAnyMissingScope(t *testing.T) {
	credentialFile := filepath.Join(t.TempDir(), "backend-api-key")
	if err := os.WriteFile(credentialFile, []byte("test-credential"), 0o600); err != nil {
		t.Fatal(err)
	}
	base := parseRenderedStorageOptions(t, credentialFile)
	f := fixture.New(t)
	managerConfig := manager.Config{
		LoopbackKubeHTTPClient: &http.Client{}, LoopbackKubeClient: f.Clients,
		KubeLeaderElection: true, KubeLeaderNamespace: "release", KubeLeaderElectionID: "leader.gpustack.ai",
		KubeLeaderLease: base.ManagerOptions.KubeLeaderLease,
	}
	for _, test := range []struct {
		name   string
		change func(*storagePlacementOptions, *manager.Config)
	}{
		{"release namespace", func(o *storagePlacementOptions, _ *manager.Config) { o.releaseNamespace = "" }},
		{"backend URL", func(o *storagePlacementOptions, _ *manager.Config) { o.backendURL = "" }},
		{"backend credential", func(o *storagePlacementOptions, _ *manager.Config) { o.backendCredentialFile = "" }},
		{"backend identity", func(o *storagePlacementOptions, _ *manager.Config) { o.backendServiceAccount = "" }},
		{"probe identity", func(o *storagePlacementOptions, _ *manager.Config) { o.probeServiceAccount = "" }},
		{"receipt identity", func(o *storagePlacementOptions, _ *manager.Config) { o.receiptServiceAccount = "" }},
		{"operator namespace", func(o *storagePlacementOptions, _ *manager.Config) { o.podNamespace = "" }},
		{"operator pod name", func(o *storagePlacementOptions, _ *manager.Config) { o.podName = "" }},
		{"operator pod UID", func(o *storagePlacementOptions, _ *manager.Config) { o.podUID = "" }},
		{"operator identity", func(o *storagePlacementOptions, _ *manager.Config) { o.operatorServiceAccount = "" }},
		{"leader enabled", func(_ *storagePlacementOptions, m *manager.Config) { m.KubeLeaderElection = false }},
		{"leader name", func(_ *storagePlacementOptions, m *manager.Config) { m.KubeLeaderElectionID = "" }},
		{"leader duration", func(_ *storagePlacementOptions, m *manager.Config) { m.KubeLeaderLease = 0 }},
		{"Kubernetes client", func(_ *storagePlacementOptions, m *manager.Config) { m.LoopbackKubeClient = nil }},
		{"Kubernetes HTTP client", func(_ *storagePlacementOptions, m *manager.Config) { m.LoopbackKubeHTTPClient = nil }},
	} {
		t.Run(test.name, func(t *testing.T) {
			options, currentManager := base.storagePlacement, managerConfig
			test.change(&options, &currentManager)
			if config, err := options.complete(&currentManager); err == nil || config != nil {
				t.Fatal("incomplete production scope enabled storage placement")
			}
		})
	}
	off := storagePlacementOptions{}
	if config, err := off.complete(&manager.Config{}); err != nil || config != nil {
		t.Fatal("default-off storage placement became active")
	}
}
