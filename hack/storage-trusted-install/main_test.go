package main

import (
	"context"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"helm.sh/helm/v3/pkg/chart/loader"
	"helm.sh/helm/v3/pkg/chartutil"
	"helm.sh/helm/v3/pkg/engine"
	kyaml "sigs.k8s.io/yaml"
)

var quotaPermit = permit{APIVersion: "v1", Kind: "ResourceQuota", Resource: "resourcequotas", Scope: "Namespaced"}

func testBundle(t *testing.T, body string, permits ...permit) []byte {
	t.Helper()
	data, err := json.Marshal(contract{SchemaVersion: 1, PermittedGVRs: permits})
	if err != nil {
		t.Fatal(err)
	}
	return []byte(contractPrefix + base64.StdEncoding.EncodeToString(data) + "\n" + body)
}

func testOptions(t *testing.T, bundle []byte) options {
	t.Helper()
	directory := t.TempDir()
	bundlePath := filepath.Join(directory, "bundle.yaml")
	if err := os.WriteFile(bundlePath, bundle, 0o600); err != nil {
		t.Fatal(err)
	}
	digest := sha256.Sum256(bundle)
	issued := time.Date(2026, 9, 7, 4, 0, 0, 0, time.UTC)
	return options{
		bundle: bundlePath, digest: "sha256:" + hex.EncodeToString(digest[:]), signatureBundle: filepath.Join(directory, "bundle.sigstore.json"),
		certificateIdentity:   "https://github.com/Krixvon/gpu-cloud/.github/workflows/release.yml@refs/heads/main",
		certificateOIDCIssuer: "https://token.actions.githubusercontent.com", issuedAt: issued, expiresAt: issued.Add(10 * time.Minute),
		evidencePath: filepath.Join(directory, "evidence.json"), revokeCommand: "/external/revoke", revocationReadbackCommand: "/external/revocation-readback",
		kubectl: "kubectl", cosign: "cosign",
	}
}

type fakeExecutor struct {
	items      []map[string]any
	calls      []string
	failApply  bool
	failRevoke bool
}

func (f *fakeExecutor) Run(_ context.Context, stdin []byte, name string, args ...string) ([]byte, error) {
	call := strings.Join(append([]string{name}, args...), " ")
	f.calls = append(f.calls, call)
	switch {
	case name == "cosign":
		return []byte("Verified OK"), nil
	case len(args) > 2 && args[0] == "auth" && args[1] == "can-i":
		for _, dangerous := range []string{"secrets", "jobs.batch", "serviceaccounts/token", "pods/exec", "users", "groups"} {
			if args[2] == "impersonate" || (len(args) > 3 && args[3] == dangerous) {
				return []byte("no\n"), nil
			}
		}
		return []byte("yes\n"), nil
	case name == "/external/revoke":
		if f.failRevoke {
			return nil, errors.New("provider unavailable")
		}
		return nil, nil
	case name == "/external/revocation-readback":
		return nil, nil
	case len(args) > 0 && args[0] == "get":
		items := f.items
		if items == nil {
			items = []map[string]any{}
		}
		return json.Marshal(map[string]any{"apiVersion": "v1", "kind": "List", "items": items})
	case len(args) > 0 && args[0] == "apply" && args[len(args)-1] != "-":
		manifest, err := os.ReadFile(args[len(args)-1])
		if err != nil {
			return nil, err
		}
		_, objects, err := parseBundle(manifest)
		if err != nil {
			return nil, err
		}
		for _, item := range objects {
			body := item.Body
			metadata := body["metadata"].(map[string]any)
			metadata["resourceVersion"] = "2"
			f.items = append(f.items, body)
		}
		if f.failApply {
			return nil, errors.New("partial apply")
		}
		return nil, nil
	case len(args) > 0 && args[0] == "apply" && args[len(args)-1] == "-":
		var body map[string]any
		if err := json.Unmarshal(stdin, &body); err != nil {
			return nil, err
		}
		f.items = []map[string]any{body}
		return nil, nil
	case len(args) > 0 && args[0] == "delete":
		f.items = nil
		return nil, nil
	default:
		return nil, errors.New("unexpected command: " + call)
	}
}

func TestInstallerCompletesVerifiedInventoryAndRevocation(t *testing.T) {
	bundle := testBundle(t, `apiVersion: v1
kind: ResourceQuota
metadata:
  name: nfs-reachability-observations
  namespace: release-a
spec:
  hard:
    count/widgets.example.io: "100"
`, quotaPermit)
	opts := testOptions(t, bundle)
	executor := &fakeExecutor{}
	err := (installer{exec: executor, now: func() time.Time { return opts.issuedAt.Add(time.Minute) }}).run(context.Background(), opts)
	if err != nil {
		t.Fatal(err)
	}
	data, err := os.ReadFile(opts.evidencePath)
	if err != nil {
		t.Fatal(err)
	}
	var got evidence
	if err := json.Unmarshal(data, &got); err != nil {
		t.Fatal(err)
	}
	if got.Status != "succeeded" || !got.SignatureVerified || !got.CredentialRevoked || !got.RevocationReadback || got.RollbackAttempted {
		t.Fatalf("incomplete success evidence: %#v", got)
	}
	if len(got.PreInventory) != 1 || len(got.PostInventory) != 1 || len(got.Readbacks) != 1 || len(got.Authorization) == 0 {
		t.Fatalf("incomplete inventories/readback: %#v", got)
	}
	joined := strings.Join(executor.calls, "\n")
	for _, expected := range []string{"cosign verify-blob", "kubectl get resourcequotas --all-namespaces -o json", "kubectl apply --server-side", "/external/revoke", "/external/revocation-readback"} {
		if !strings.Contains(joined, expected) {
			t.Errorf("missing command %q in\n%s", expected, joined)
		}
	}
}

func TestInstallerRollsBackPartialApplyAndRecordsFailure(t *testing.T) {
	bundle := testBundle(t, `apiVersion: v1
kind: ResourceQuota
metadata: {name: quota-a, namespace: release-a}
spec: {hard: {count/widgets.example.io: "100"}}
`, quotaPermit)
	opts := testOptions(t, bundle)
	executor := &fakeExecutor{failApply: true}
	err := (installer{exec: executor, now: func() time.Time { return opts.issuedAt.Add(time.Minute) }}).run(context.Background(), opts)
	if err == nil || !strings.Contains(err.Error(), "partial apply") {
		t.Fatalf("expected partial apply failure, got %v", err)
	}
	if len(executor.items) != 0 {
		t.Fatalf("rollback left objects: %#v", executor.items)
	}
	joined := strings.Join(executor.calls, "\n")
	if strings.Index(joined, "kubectl delete") > strings.Index(joined, "/external/revoke") {
		t.Fatalf("credential was revoked before rollback:\n%s", joined)
	}
	data, readErr := os.ReadFile(opts.evidencePath)
	if readErr != nil {
		t.Fatal(readErr)
	}
	var got evidence
	if err := json.Unmarshal(data, &got); err != nil {
		t.Fatal(err)
	}
	if got.Status != "failed" || !got.RollbackAttempted || !got.CredentialRevoked || !got.RevocationReadback || len(got.RollbackInventory) != 1 {
		t.Fatalf("incomplete failure evidence: %#v", got)
	}
}

func TestInstallerRejectsLongLivedIdentityBeforeVerification(t *testing.T) {
	bundle := testBundle(t, "apiVersion: v1\nkind: ResourceQuota\nmetadata: {name: quota-a, namespace: release-a}\n", quotaPermit)
	opts := testOptions(t, bundle)
	opts.expiresAt = opts.issuedAt.Add(10*time.Minute + time.Second)
	executor := &fakeExecutor{}
	err := (installer{exec: executor, now: func() time.Time { return opts.issuedAt.Add(time.Minute) }}).run(context.Background(), opts)
	if err == nil || !strings.Contains(err.Error(), "not within (0,10m]") || len(executor.calls) != 0 {
		t.Fatalf("long-lived credential was not rejected before commands: %v %#v", err, executor.calls)
	}
}

func TestDigestFailureStillRevokesExternalCredential(t *testing.T) {
	bundle := testBundle(t, "apiVersion: v1\nkind: ResourceQuota\nmetadata: {name: quota-a, namespace: release-a}\n", quotaPermit)
	opts := testOptions(t, bundle)
	opts.digest = "sha256:" + strings.Repeat("0", 64)
	executor := &fakeExecutor{}
	err := (installer{exec: executor, now: func() time.Time { return opts.issuedAt.Add(time.Minute) }}).run(context.Background(), opts)
	if err == nil || !strings.Contains(err.Error(), "digest mismatch") {
		t.Fatalf("expected digest mismatch, got %v", err)
	}
	joined := strings.Join(executor.calls, "\n")
	if strings.Contains(joined, "cosign") || !strings.Contains(joined, "/external/revoke") || !strings.Contains(joined, "/external/revocation-readback") {
		t.Fatalf("unsafe digest failure command order:\n%s", joined)
	}
}

func TestSignedContractRejectsBootstrapAndClusterAdminObjects(t *testing.T) {
	clusterBinding := permit{APIVersion: "rbac.authorization.k8s.io/v1", Kind: "ClusterRoleBinding", Resource: "clusterrolebindings", Scope: "Cluster"}
	for name, testCase := range map[string]struct {
		body string
		p    permit
	}{
		"bootstrap name": {`apiVersion: v1
kind: ResourceQuota
metadata: {name: storage-bootstrap, namespace: release-a}
`, quotaPermit},
		"cluster admin": {`apiVersion: rbac.authorization.k8s.io/v1
kind: ClusterRoleBinding
metadata: {name: runtime-admin}
roleRef: {apiGroup: rbac.authorization.k8s.io, kind: ClusterRole, name: cluster-admin}
`, clusterBinding},
	} {
		t.Run(name, func(t *testing.T) {
			_, _, err := parseBundle(testBundle(t, testCase.body, testCase.p))
			if err == nil || !strings.Contains(err.Error(), "prohibited") {
				t.Fatalf("unsafe bundle accepted: %v", err)
			}
		})
	}
}

func TestHelmTemplateCarriesTheSignedPermittedGVRContract(t *testing.T) {
	chart, err := loader.Load(filepath.Join("..", "..", "deploy", "gpustack-operator", "chart"))
	if err != nil {
		t.Fatal(err)
	}
	values, err := chartutil.CoalesceValues(chart, map[string]any{"storageAPI": map[string]any{
		"enabled": true, "admissionRuntimeReady": true, "caBundlePEM": "test-ca", "releaseNamespace": "release-a",
		"backendReader": map[string]any{"url": "https://backend.example", "credentialSecretName": "reader-key"},
	}})
	if err != nil {
		t.Fatal(err)
	}
	contextValues, err := chartutil.ToRenderValues(chart, values, chartutil.ReleaseOptions{Name: "test", Namespace: "operator-system", IsInstall: true}, chartutil.DefaultCapabilities)
	if err != nil {
		t.Fatal(err)
	}
	files, err := engine.Render(chart, contextValues)
	if err != nil {
		t.Fatal(err)
	}
	rendered := ""
	var renderedNames []string
	for name, data := range files {
		renderedNames = append(renderedNames, name)
		if strings.HasSuffix(name, "templates/storage-api/install-bundle.yaml") {
			rendered = data
			break
		}
	}
	rendered = strings.TrimPrefix(rendered, "\n")
	line, _, _ := strings.Cut(rendered, "\n")
	if !strings.HasPrefix(line, contractPrefix) {
		t.Fatalf("rendered bundle does not start with trusted contract header: %q; files=%v", line, renderedNames)
	}
	decoded, err := base64.StdEncoding.DecodeString(strings.TrimPrefix(line, contractPrefix))
	if err != nil {
		t.Fatal(err)
	}
	var got contract
	if err := kyaml.Unmarshal(decoded, &got); err != nil {
		t.Fatal(err)
	}
	if got.SchemaVersion != 1 || len(got.PermittedGVRs) != 10 {
		t.Fatalf("incomplete install contract: %#v", got)
	}
	if _, objects, err := parseBundle([]byte(rendered)); err != nil || len(objects) == 0 {
		t.Fatalf("rendered external install bundle is not accepted by runner: objects=%d err=%v", len(objects), err)
	}
}
