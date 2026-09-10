package main

import (
	"context"
	"crypto/ed25519"
	"crypto/rand"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"reflect"
	"slices"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"helm.sh/helm/v3/pkg/chart/loader"
	"helm.sh/helm/v3/pkg/chartutil"
	"helm.sh/helm/v3/pkg/engine"
	kyaml "sigs.k8s.io/yaml"
)

var quotaPermit = permit{APIVersion: "v1", Kind: "ResourceQuota", Resource: "resourcequotas", Scope: "Namespaced"}

var (
	testIssued = time.Date(2026, 9, 7, 4, 0, 0, 0, time.UTC)
	testDigest = "sha256:" + strings.Repeat("1", 64)
)

const testKubeSystemUID = "11111111-2222-3333-4444-555555555555"

var (
	independentTestSeed = sha256.Sum256([]byte("local-only independent receipt test key"))
	independentTestKey  = ed25519.NewKeyFromSeed(independentTestSeed[:])
)

func testPolicy() trustPolicy {
	return trustPolicy{
		SchemaVersion: 1,
		ReleaseSigner: signerPolicy{Identity: "https://github.com/Krixvon/gpu-cloud/.github/workflows/release.yml@refs/heads/main", OIDCIssuer: "https://token.actions.githubusercontent.com"},
		RevocationSigner: signerPolicy{Identity: "https://issuer.example/revoker", OIDCIssuer: "https://issuer.example", IndependentReceipt: &independentReceiptPolicy{
			Algorithm: "Ed25519", KeyID: "test-independent-receipt", PublicKeyBase64: base64.StdEncoding.EncodeToString(independentTestKey.Public().(ed25519.PublicKey)),
			Repository: "Krixvon/gpu-cloud", Revision: strings.Repeat("a", 40), ReleaseTag: "wave3-storage-v3.0.0",
		}},
		InstallIdentity:              installIdentity{Audience: "gpu-cloud-storage-install", Repository: "Krixvon/gpu-cloud", Workflow: "release.yml", WorkflowSHA: strings.Repeat("a", 40), Ref: "refs/heads/main", Environment: "staging", ClusterPublicID: "cluster-public-a", Namespace: "operator-system", Operation: "storage-install"},
		PostRevokeProbe:              probePolicy{Verb: "patch", GVR: "v1/resourcequotas", Namespace: "release-a", Name: "nfs-reachability-observations"},
		RuntimeIdentities:            []runtimeIdentity{{Namespace: "operator-system", Name: "gpustack-operator", Username: "system:serviceaccount:operator-system:gpustack-operator"}},
		ForbiddenAuthorizationMatrix: append([]authorizationCheck(nil), requiredForbiddenRuntimeChecks...),
	}
}

type hermeticBundle struct {
	PublicKey  string `json:"publicKey"`
	Signature  string `json:"signature"`
	Identity   string `json:"identity"`
	OIDCIssuer string `json:"oidcIssuer"`
}

type testCryptoConfig struct {
	privateKey ed25519.PrivateKey
	policy     trustPolicy
}

var testCryptoConfigs sync.Map

func signedMaterial(payload []byte, signer signerPolicy) []byte {
	return []byte(string(payload) + "\x00" + signer.Identity + "\x00" + signer.OIDCIssuer)
}

func envelopeFor(value any, signer signerPolicy, privateKey ed25519.PrivateKey) signedEnvelope {
	payload, _ := json.Marshal(value)
	var proof *independentReceiptEnvelope
	if receipt, ok := value.(revocationReceipt); ok {
		payload, _ = canonicalReceiptJSON(receipt)
		policy := signer.IndependentReceipt
		readback, _ := time.Parse(time.RFC3339, receipt.ReadbackAt)
		proof = &independentReceiptEnvelope{Payload: independentReceiptPayload{
			SchemaVersion: 1, Domain: independentReceiptDomain, Audience: independentReceiptAudience,
			KeyID: policy.KeyID, Repository: policy.Repository, Revision: policy.Revision, ReleaseTag: policy.ReleaseTag,
			OperationID: receipt.OperationID, PayloadSHA256: sha256String(payload),
			ApprovedAt: readback.Format(time.RFC3339), NotBefore: readback.Format(time.RFC3339), ExpiresAt: readback.Add(time.Second).Format(time.RFC3339),
		}}
		message, _ := canonicalReceiptJSON(proof.Payload)
		proof.SignatureBase64 = base64.StdEncoding.EncodeToString(ed25519.Sign(independentTestKey, append([]byte(independentReceiptDomain+"\x00"), message...)))
	}
	return signedEnvelope{SchemaVersion: 2, ArtifactType: artifactTypeFor(value), PayloadBase64: base64.StdEncoding.EncodeToString(payload), SigstoreBundle: sigstoreBundleForPayload(payload, signer, privateKey), IndependentReceipt: proof}
}

func sigstoreBundleForPayload(payload []byte, signer signerPolicy, privateKey ed25519.PrivateKey) json.RawMessage {
	bundle, _ := json.Marshal(hermeticBundle{
		PublicKey: base64.StdEncoding.EncodeToString(privateKey.Public().(ed25519.PublicKey)),
		Signature: base64.StdEncoding.EncodeToString(ed25519.Sign(privateKey, signedMaterial(payload, signer))),
		Identity:  signer.Identity, OIDCIssuer: signer.OIDCIssuer,
	})
	return bundle
}

func newHermeticCosign(t *testing.T, policy trustPolicy) (string, ed25519.PrivateKey) {
	t.Helper()
	publicKey, privateKey, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(t.TempDir(), "hermetic-cosign.sh")
	script := fmt.Sprintf("#!/bin/sh\nexport TEST_COSIGN_PUBLIC_KEY=%s\nexport TEST_COSIGN_PRIVATE_KEY=%s\nexport TEST_COSIGN_RELEASE_IDENTITY=%s\nexport TEST_COSIGN_RELEASE_ISSUER=%s\nexec %s -test.run '^TestHermeticCosignHelperProcess$' -- \"$@\"\n",
		strconv.Quote(base64.StdEncoding.EncodeToString(publicKey)), strconv.Quote(base64.StdEncoding.EncodeToString(privateKey)),
		strconv.Quote(policy.ReleaseSigner.Identity), strconv.Quote(policy.ReleaseSigner.OIDCIssuer), strconv.Quote(os.Args[0]))
	if err := os.WriteFile(path, []byte(script), 0o700); err != nil {
		t.Fatal(err)
	}
	testCryptoConfigs.Store(path, testCryptoConfig{privateKey: privateKey, policy: policy})
	t.Cleanup(func() { testCryptoConfigs.Delete(path) })
	return path, privateKey
}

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
	policy := testPolicy()
	cryptoPath, privateKey := newHermeticCosign(t, policy)
	policyPath := filepath.Join(directory, "trust-policy.json")
	policyData, _ := json.Marshal(policy)
	if err := os.WriteFile(policyPath, policyData, 0o600); err != nil {
		t.Fatal(err)
	}
	attestation := installAttestation{
		SchemaVersion: 1, BundleSHA256: "sha256:" + hex.EncodeToString(digest[:]), CredentialIDHash: testDigest,
		IssuedAt: testIssued.Format(time.RFC3339), ExpiresAt: testIssued.Add(10 * time.Minute).Format(time.RFC3339), Nonce: "nonce-a",
		OperationID: "operation-a", KubeSystemNamespaceUID: testKubeSystemUID,
		TrustPolicySHA256: sha256String(policyData),
		Identity:          policy.InstallIdentity,
		VersionCatalog:    versionCatalog{ExactVersion: "v1.2.3", OperatorImageDigest: testDigest, OpenAPISHA256: testDigest, ClientSHA256: testDigest},
	}
	attestationPath := filepath.Join(directory, "install-attestation.json")
	attestationData, _ := json.Marshal(envelopeFor(attestation, policy.ReleaseSigner, privateKey))
	if err := os.WriteFile(attestationPath, attestationData, 0o600); err != nil {
		t.Fatal(err)
	}
	return options{
		bundle: bundlePath, digest: "sha256:" + hex.EncodeToString(digest[:]), attestationPath: attestationPath, trustPolicyPath: policyPath, trustPolicyDigest: sha256String(policyData),
		evidencePath: filepath.Join(directory, "evidence.json"), catalogPath: filepath.Join(directory, "catalog.json"), sealCommand: cryptoPath,
		revokeCommand: "/external/revoke", revocationReadbackCommand: "/external/revocation-readback",
		kubectl: "kubectl", cosign: cryptoPath,
	}
}

func readSealedEvidence(t *testing.T, path string) (signedEnvelope, evidence) {
	t.Helper()
	raw, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	var envelope signedEnvelope
	if err := json.Unmarshal(raw, &envelope); err != nil {
		t.Fatal(err)
	}
	payload, err := base64.StdEncoding.DecodeString(envelope.PayloadBase64)
	if err != nil {
		t.Fatal(err)
	}
	var got evidence
	if err := json.Unmarshal(payload, &got); err != nil {
		t.Fatal(err)
	}
	return envelope, got
}

func rewriteAttestation(t *testing.T, opts options, mutate func(*installAttestation)) {
	t.Helper()
	var envelope signedEnvelope
	if err := readJSONFile(opts.attestationPath, &envelope); err != nil {
		t.Fatal(err)
	}
	payload, _ := base64.StdEncoding.DecodeString(envelope.PayloadBase64)
	var att installAttestation
	if err := json.Unmarshal(payload, &att); err != nil {
		t.Fatal(err)
	}
	mutate(&att)
	config := testCryptoConfig{}
	if value, ok := testCryptoConfigs.Load(opts.cosign); ok {
		config = value.(testCryptoConfig)
	}
	data, _ := json.Marshal(envelopeFor(att, config.policy.ReleaseSigner, config.privateKey))
	if err := os.WriteFile(opts.attestationPath, data, 0o600); err != nil {
		t.Fatal(err)
	}
}

func readJSONFile(path string, value any) error {
	data, err := os.ReadFile(path)
	if err != nil {
		return err
	}
	return json.Unmarshal(data, value)
}

func TestHermeticCosignHelperProcess(t *testing.T) {
	if os.Getenv("TEST_COSIGN_PUBLIC_KEY") == "" {
		return
	}
	fail := func(message string) {
		fmt.Fprintln(os.Stderr, message)
		os.Exit(2)
	}
	separator := -1
	for index, arg := range os.Args {
		if arg == "--" {
			separator = index
			break
		}
	}
	if separator < 0 {
		fail("missing helper separator")
	}
	args := os.Args[separator+1:]
	payload, err := io.ReadAll(os.Stdin)
	if err != nil {
		fail(err.Error())
	}
	publicKey, err := base64.StdEncoding.DecodeString(os.Getenv("TEST_COSIGN_PUBLIC_KEY"))
	if err != nil {
		fail(err.Error())
	}
	if len(args) == 0 {
		privateKey, err := base64.StdEncoding.DecodeString(os.Getenv("TEST_COSIGN_PRIVATE_KEY"))
		if err != nil {
			fail(err.Error())
		}
		signer := signerPolicy{Identity: os.Getenv("TEST_COSIGN_RELEASE_IDENTITY"), OIDCIssuer: os.Getenv("TEST_COSIGN_RELEASE_ISSUER")}
		bundle, _ := json.Marshal(hermeticBundle{PublicKey: base64.StdEncoding.EncodeToString(publicKey), Signature: base64.StdEncoding.EncodeToString(ed25519.Sign(ed25519.PrivateKey(privateKey), signedMaterial(payload, signer))), Identity: signer.Identity, OIDCIssuer: signer.OIDCIssuer})
		_, _ = os.Stdout.Write(bundle)
		os.Exit(0)
	}
	if len(args) != 8 || args[0] != "verify-blob" || args[1] != "--bundle" || args[3] != "--certificate-identity" || args[5] != "--certificate-oidc-issuer" {
		fail("unexpected cosign flags")
	}
	if args[7] != "-" {
		if len(payload) != 0 {
			fail("file verification unexpectedly received stdin")
		}
		payload, err = os.ReadFile(args[7])
		if err != nil {
			fail(err.Error())
		}
	}
	bundleData, err := os.ReadFile(args[2])
	if err != nil {
		fail(err.Error())
	}
	var bundle hermeticBundle
	if err := decodeStrictJSON(bundleData, &bundle); err != nil {
		fail(err.Error())
	}
	if bundle.PublicKey != base64.StdEncoding.EncodeToString(publicKey) || bundle.Identity != args[4] || bundle.OIDCIssuer != args[6] {
		fail("bundle signer does not match trusted flags")
	}
	signature, err := base64.StdEncoding.DecodeString(bundle.Signature)
	if err != nil || !ed25519.Verify(ed25519.PublicKey(publicKey), signedMaterial(payload, signerPolicy{Identity: args[4], OIDCIssuer: args[6]}), signature) {
		fail("Ed25519 signature verification failed")
	}
	os.Exit(0)
}

type routedExecutor struct {
	crypto string
	fake   *fakeExecutor
}

func (r routedExecutor) Run(ctx context.Context, stdin []byte, name string, args ...string) ([]byte, error) {
	if name == r.crypto {
		r.fake.calls = append(r.fake.calls, strings.Join(append([]string{name}, args...), " "))
		if len(args) == 0 {
			r.fake.sealCalls++
			if r.fake.failSeal || r.fake.failSealCall == r.fake.sealCalls {
				return nil, errors.New("external signer unavailable")
			}
		}
		return (osExecutor{}).Run(ctx, stdin, name, args...)
	}
	return r.fake.Run(ctx, stdin, name, args...)
}

func runTestInstaller(opts options, fake *fakeExecutor, now time.Time) error {
	configValue, ok := testCryptoConfigs.Load(opts.cosign)
	if !ok {
		return errors.New("missing hermetic crypto configuration")
	}
	config := configValue.(testCryptoConfig)
	fake.privateKey = config.privateKey
	fake.policy = config.policy
	return (installer{exec: routedExecutor{crypto: opts.cosign, fake: fake}, now: func() time.Time { return now }}).run(context.Background(), opts)
}

type fakeExecutor struct {
	items              []map[string]any
	calls              []string
	failApply          bool
	failRevoke         bool
	paginated          bool
	receiptHTTPStatus  int
	wrongReceipt       bool
	wrongNonce         bool
	wrongOperationID   bool
	wrongRequestDigest bool
	receiptClockSkew   time.Duration
	modifyUnrelated    bool
	kubeSystemUID      string
	privateKey         ed25519.PrivateKey
	policy             trustPolicy
	installedMutation  func(map[string]any)
	directReadMutation func(map[string]any)
	allowRuntime       bool
	failSeal           bool
	failSealCall       int
	sealCalls          int
}

func (f *fakeExecutor) Run(_ context.Context, stdin []byte, name string, args ...string) ([]byte, error) {
	call := strings.Join(append([]string{name}, args...), " ")
	f.calls = append(f.calls, call)
	switch {
	case len(args) > 2 && args[0] == "auth" && args[1] == "can-i":
		if f.allowRuntime && slices.Contains(args, "--as") {
			return []byte("yes\n"), nil
		}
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
		credentialHash := testDigest
		if f.wrongReceipt {
			credentialHash = "sha256:" + strings.Repeat("2", 64)
		}
		httpStatus := f.receiptHTTPStatus
		if httpStatus == 0 {
			httpStatus = 403
		}
		nonce := "nonce-a"
		if f.wrongNonce {
			nonce = "replayed-nonce"
		}
		operationID := "operation-a"
		if f.wrongOperationID {
			operationID = "operation-from-another-run"
		}
		requestDigest := sha256String(stdin)
		if f.wrongRequestDigest {
			requestDigest = "sha256:" + strings.Repeat("3", 64)
		}
		revokedAt := testIssued.Add(20*time.Second + f.receiptClockSkew)
		observedAt := testIssued.Add(30*time.Second + f.receiptClockSkew)
		readbackAt := testIssued.Add(40*time.Second + f.receiptClockSkew)
		receipt := revocationReceipt{
			SchemaVersion: 1, Provider: "test-provider", CredentialIDHash: credentialHash, Nonce: nonce, OperationID: operationID,
			AuthorityEpoch: 1, MintRequestSHA256: testDigest, RevokeRequestSHA256: requestDigest, Status: "revoked", ReadbackStatus: "revoked",
			RevokedAt: revokedAt.Format(time.RFC3339), ReadbackAt: readbackAt.Format(time.RFC3339),
			DeniedProof: deniedProof{Probe: testPolicy().PostRevokeProbe, ObservedAt: observedAt.Format(time.RFC3339), HTTPStatus: httpStatus, Reason: "credential revoked", RequestSHA256: testDigest, ResponseSHA256: testDigest},
		}
		return json.Marshal(envelopeFor(receipt, f.policy.RevocationSigner, f.privateKey))
	case len(args) == 5 && args[0] == "get" && args[1] == "namespace" && args[2] == "kube-system":
		uid := f.kubeSystemUID
		if uid == "" {
			uid = testKubeSystemUID
		}
		return json.Marshal(map[string]any{"apiVersion": "v1", "kind": "Namespace", "metadata": map[string]any{"name": "kube-system", "uid": uid}})
	case len(args) > 3 && args[0] == "get" && args[2] != "--all-namespaces":
		for _, item := range f.items {
			metadata, _ := item["metadata"].(map[string]any)
			if metadata["name"] == args[2] {
				readback := deepCopy(item).(map[string]any)
				if f.directReadMutation != nil {
					f.directReadMutation(readback)
				}
				return json.Marshal(readback)
			}
		}
		return nil, errors.New("not found")
	case len(args) > 0 && args[0] == "get":
		items := []map[string]any{}
		for _, item := range f.items {
			for _, permitted := range requiredStoragePermits {
				if permitted.kubectlResource() == args[1] && item["apiVersion"] == permitted.APIVersion && item["kind"] == permitted.Kind {
					items = append(items, item)
				}
			}
		}
		metadata := map[string]any{}
		if f.paginated {
			metadata["continue"] = "next-page"
		}
		return json.Marshal(map[string]any{"apiVersion": "v1", "kind": "List", "metadata": metadata, "items": items})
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
			if f.installedMutation != nil {
				f.installedMutation(body)
			}
			metadata := body["metadata"].(map[string]any)
			metadata["resourceVersion"] = "2"
			replaced := false
			for index, existing := range f.items {
				existingMetadata, _ := existing["metadata"].(map[string]any)
				if existing["apiVersion"] == body["apiVersion"] && existing["kind"] == body["kind"] && existingMetadata["name"] == metadata["name"] && existingMetadata["namespace"] == metadata["namespace"] {
					f.items[index] = body
					replaced = true
				}
			}
			if !replaced {
				f.items = append(f.items, body)
			}
		}
		if f.modifyUnrelated && len(f.items) > 0 {
			metadata := f.items[0]["metadata"].(map[string]any)
			metadata["labels"] = map[string]any{"tampered": "true"}
		}
		if f.failApply {
			return nil, errors.New("partial apply")
		}
		return nil, nil
	case len(args) > 0 && args[0] == "apply" && args[len(args)-1] == "-":
		if _, objects, err := parseBundle(stdin); err == nil {
			for _, item := range objects {
				body := item.Body
				if f.installedMutation != nil {
					f.installedMutation(body)
				}
				metadata := body["metadata"].(map[string]any)
				metadata["resourceVersion"] = "2"
				replaced := false
				for index, existing := range f.items {
					existingMetadata, _ := existing["metadata"].(map[string]any)
					if existing["apiVersion"] == body["apiVersion"] && existing["kind"] == body["kind"] && existingMetadata["name"] == metadata["name"] && existingMetadata["namespace"] == metadata["namespace"] {
						f.items[index] = body
						replaced = true
					}
				}
				if !replaced {
					f.items = append(f.items, body)
				}
			}
			if f.modifyUnrelated && len(f.items) > 0 {
				metadata := f.items[0]["metadata"].(map[string]any)
				metadata["labels"] = map[string]any{"tampered": "true"}
			}
			if f.failApply {
				return nil, errors.New("partial apply")
			}
			return nil, nil
		}
		var body map[string]any
		if err := json.Unmarshal(stdin, &body); err != nil {
			return nil, err
		}
		metadata, _ := body["metadata"].(map[string]any)
		replaced := false
		for index, existing := range f.items {
			existingMetadata, _ := existing["metadata"].(map[string]any)
			if existing["apiVersion"] == body["apiVersion"] && existing["kind"] == body["kind"] && existingMetadata["name"] == metadata["name"] && existingMetadata["namespace"] == metadata["namespace"] {
				f.items[index] = body
				replaced = true
			}
		}
		if !replaced {
			f.items = append(f.items, body)
		}
		return nil, nil
	case len(args) > 0 && args[0] == "delete":
		name := args[2]
		namespace := ""
		for index := range args {
			if args[index] == "--namespace" && index+1 < len(args) {
				namespace = args[index+1]
			}
		}
		kept := f.items[:0]
		for _, item := range f.items {
			metadata, _ := item["metadata"].(map[string]any)
			if metadata["name"] != name || metadata["namespace"] != namespace {
				kept = append(kept, item)
			}
		}
		f.items = kept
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
---
apiVersion: apps/v1
kind: Deployment
metadata: {name: storage-topology-reconciler, namespace: release-a}
spec:
  replicas: 1
  revisionHistoryLimit: 10
  progressDeadlineSeconds: 600
  strategy: {type: RollingUpdate, rollingUpdate: {maxUnavailable: 25%, maxSurge: 25%}}
  selector: {matchLabels: {app: storage-topology-reconciler}}
  template:
    metadata: {creationTimestamp: null, labels: {app: storage-topology-reconciler}}
    spec:
      dnsPolicy: ClusterFirst
      restartPolicy: Always
      schedulerName: default-scheduler
      securityContext: {}
      serviceAccountName: default
      serviceAccount: default
      terminationGracePeriodSeconds: 30
      containers:
        - name: reconciler
          image: example.invalid/reconciler@sha256:1111111111111111111111111111111111111111111111111111111111111111
          imagePullPolicy: IfNotPresent
          terminationMessagePath: /dev/termination-log
          terminationMessagePolicy: File
          resources: {}
---
apiVersion: v1
kind: Service
metadata: {name: storage-topology-admission, namespace: release-a}
spec:
  type: ClusterIP
  sessionAffinity: None
  ipFamilyPolicy: SingleStack
  internalTrafficPolicy: Cluster
  selector: {app: storage-topology-admission}
  ports: [{name: https, port: 443, protocol: TCP, targetPort: https}]
`, requiredStoragePermits...)
	opts := testOptions(t, bundle)
	executor := &fakeExecutor{installedMutation: func(body map[string]any) {
		if body["apiVersion"] != "v1" || body["kind"] != "Service" {
			return
		}
		spec := body["spec"].(map[string]any)
		spec["clusterIP"] = "10.96.0.42"
		spec["clusterIPs"] = []any{"10.96.0.42"}
		spec["ipFamilies"] = []any{"IPv4"}
	}}
	err := runTestInstaller(opts, executor, testIssued.Add(time.Minute))
	if err != nil {
		t.Fatal(err)
	}
	_, got := readSealedEvidence(t, opts.evidencePath)
	if got.Outcome != "succeeded" || got.InstallAttestation == nil || got.RevocationReceipt == nil || got.RollbackAttempted {
		t.Fatalf("incomplete success evidence: %#v", got)
	}
	if len(got.PreInventory) != 12 || len(got.PostInventory) != 12 || len(got.Readbacks) != 3 || len(got.Authorization) == 0 {
		t.Fatalf("incomplete inventories/readback: %#v", got)
	}
	joined := strings.Join(executor.calls, "\n")
	for _, expected := range []string{
		"hermetic-cosign.sh verify-blob", "kubectl get namespace kube-system -o json",
		"kubectl get resourcequotas --all-namespaces --chunk-size=0 -o json",
		"kubectl get deployments.apps --all-namespaces --chunk-size=0 -o json",
		"kubectl get services --all-namespaces --chunk-size=0 -o json",
		"kubectl auth can-i list deployments.apps --all-namespaces",
		"kubectl auth can-i create deployments.apps --namespace release-a",
		"kubectl auth can-i list services --all-namespaces",
		"kubectl auth can-i delete services --namespace release-a",
		"kubectl get resourcequotas nfs-reachability-observations -o json --namespace release-a",
		"kubectl get deployments.apps storage-topology-reconciler -o json --namespace release-a",
		"kubectl get services storage-topology-admission -o json --namespace release-a",
		"kubectl apply --server-side", "/external/revoke", "/external/revocation-readback",
	} {
		if !strings.Contains(joined, expected) {
			t.Errorf("missing command %q in\n%s", expected, joined)
		}
	}
	if strings.Contains(joined, "auth can-i update deployments.apps") || strings.Contains(joined, "auth can-i update services") || strings.Contains(joined, "--resource-name") {
		t.Fatalf("installer requested an unapproved verb or name-restricted readback contrary to the accepted authority envelope:\n%s", joined)
	}
	var catalogEnvelope signedEnvelope
	if err := readJSONFile(opts.catalogPath, &catalogEnvelope); err != nil {
		t.Fatal(err)
	}
	catalogPayload, err := base64.StdEncoding.DecodeString(catalogEnvelope.PayloadBase64)
	if err != nil {
		t.Fatal(err)
	}
	var catalog catalogEntry
	if err := json.Unmarshal(catalogPayload, &catalog); err != nil {
		t.Fatal(err)
	}
	if catalog.VersionCatalog.ExactVersion != "v1.2.3" || len(catalog.PermittedGVRs) != 12 || !validDigest(catalog.EvidenceSHA256) {
		t.Fatalf("incomplete exact-version catalog: %#v", catalog)
	}
}

func TestServiceAllocationMustBeServerOwnedValidAndStableAcrossReadbacks(t *testing.T) {
	desired := map[string]any{
		"apiVersion": "v1", "kind": "Service",
		"metadata": map[string]any{"name": "admission", "namespace": "release-a"},
		"spec": map[string]any{
			"type": "ClusterIP", "sessionAffinity": "None", "ipFamilyPolicy": "SingleStack", "internalTrafficPolicy": "Cluster",
			"selector": map[string]any{"app": "admission"},
			"ports":    []any{map[string]any{"port": float64(443), "protocol": "TCP", "targetPort": "https"}},
		},
	}
	validInstalled := deepCopy(desired).(map[string]any)
	validSpec := validInstalled["spec"].(map[string]any)
	validSpec["clusterIP"] = "10.96.0.42"
	validSpec["clusterIPs"] = []any{"10.96.0.42"}
	validSpec["ipFamilies"] = []any{"IPv4"}
	if !installedBodyMatchesSigned(desired, validInstalled) {
		t.Fatal("valid single-stack API allocation did not match the signed Service")
	}
	for name, mutate := range map[string]func(map[string]any){
		"signed allocation": func(body map[string]any) { body["spec"].(map[string]any)["clusterIP"] = "10.96.0.42" },
		"family mismatch":   func(body map[string]any) { body["spec"].(map[string]any)["ipFamilies"] = []any{"IPv6"} },
		"IP list mismatch":  func(body map[string]any) { body["spec"].(map[string]any)["clusterIPs"] = []any{"10.96.0.43"} },
	} {
		t.Run(name, func(t *testing.T) {
			candidateDesired := deepCopy(desired).(map[string]any)
			candidateInstalled := deepCopy(validInstalled).(map[string]any)
			if name == "signed allocation" {
				mutate(candidateDesired)
			} else {
				mutate(candidateInstalled)
			}
			if installedBodyMatchesSigned(candidateDesired, candidateInstalled) {
				t.Fatal("invalid Service allocation was accepted")
			}
		})
	}
}

func TestServiceDefaultsAndAllocationAreFailClosedBeforeAndAfterApply(t *testing.T) {
	servicePermit := permit{APIVersion: "v1", Kind: "Service", Resource: "services", Scope: "Namespaced"}
	base := object{Permit: servicePermit, Name: "admission", Body: map[string]any{
		"apiVersion": "v1", "kind": "Service",
		"metadata": map[string]any{"name": "admission", "namespace": "release-a"},
		"spec": map[string]any{
			"type": "ClusterIP", "sessionAffinity": "None", "ipFamilyPolicy": "SingleStack", "internalTrafficPolicy": "Cluster",
			"ports": []any{map[string]any{"port": float64(443), "protocol": "TCP", "targetPort": "https"}},
		},
	}}
	for name, mutate := range map[string]func(map[string]any){
		"implicit service type": func(spec map[string]any) { delete(spec, "type") },
		"explicit cluster IP":   func(spec map[string]any) { spec["clusterIP"] = "10.96.0.42" },
		"implicit protocol": func(spec map[string]any) {
			delete(spec["ports"].([]any)[0].(map[string]any), "protocol")
		},
	} {
		t.Run(name, func(t *testing.T) {
			candidate := deepCopy(base.Body).(map[string]any)
			mutate(candidate["spec"].(map[string]any))
			item := base
			item.Body = candidate
			if err := requireExplicitKubernetesDefaults([]object{item}); err == nil {
				t.Fatal("non-deterministic signed Service passed preflight")
			}
		})
	}

	bundle := testBundle(t, `apiVersion: v1
kind: Service
metadata: {name: admission, namespace: release-a}
spec:
  type: ClusterIP
  sessionAffinity: None
  ipFamilyPolicy: SingleStack
  internalTrafficPolicy: Cluster
  selector: {app: admission}
  ports: [{port: 443, protocol: TCP, targetPort: https}]
`, requiredStoragePermits...)
	opts := testOptions(t, bundle)
	executor := &fakeExecutor{
		installedMutation: func(body map[string]any) {
			spec := body["spec"].(map[string]any)
			spec["clusterIP"] = "10.96.0.42"
			spec["clusterIPs"] = []any{"10.96.0.42"}
			spec["ipFamilies"] = []any{"IPv4"}
		},
		directReadMutation: func(body map[string]any) {
			body["spec"].(map[string]any)["clusterIPs"] = []any{"10.96.0.43"}
		},
	}
	err := runTestInstaller(opts, executor, testIssued.Add(time.Minute))
	if err == nil || !strings.Contains(err.Error(), "direct readback does not match complete post-inventory") {
		t.Fatalf("inconsistent Service allocation crossed the two-readback gate: %v", err)
	}
}

func TestDeploymentAndDaemonSetDefaultsMustBeSigned(t *testing.T) {
	podTemplate := map[string]any{
		"metadata": map[string]any{"creationTimestamp": nil, "labels": map[string]any{"app": "worker"}},
		"spec": map[string]any{
			"dnsPolicy": "ClusterFirst", "restartPolicy": "Always", "schedulerName": "default-scheduler",
			"securityContext": map[string]any{}, "terminationGracePeriodSeconds": float64(30),
			"serviceAccountName": "worker", "serviceAccount": "worker",
			"containers": []any{map[string]any{
				"name": "worker", "image": "example.invalid/worker@sha256:" + strings.Repeat("1", 64), "imagePullPolicy": "IfNotPresent",
				"terminationMessagePath": "/dev/termination-log", "terminationMessagePolicy": "File",
				"resources": map[string]any{},
			}},
		},
	}
	deployment := object{Permit: permit{APIVersion: "apps/v1", Kind: "Deployment"}, Name: "worker", Body: map[string]any{
		"apiVersion": "apps/v1", "kind": "Deployment", "spec": map[string]any{
			"replicas": float64(1), "revisionHistoryLimit": float64(10), "progressDeadlineSeconds": float64(600),
			"strategy": map[string]any{"type": "RollingUpdate", "rollingUpdate": map[string]any{"maxUnavailable": "25%", "maxSurge": "25%"}},
			"template": deepCopy(podTemplate),
		},
	}}
	daemonSet := object{Permit: permit{APIVersion: "apps/v1", Kind: "DaemonSet"}, Name: "worker", Body: map[string]any{
		"apiVersion": "apps/v1", "kind": "DaemonSet", "spec": map[string]any{
			"revisionHistoryLimit": float64(10),
			"updateStrategy":       map[string]any{"type": "RollingUpdate", "rollingUpdate": map[string]any{"maxUnavailable": float64(1), "maxSurge": float64(0)}},
			"template":             deepCopy(podTemplate),
		},
	}}
	for name, testCase := range map[string]struct {
		item   object
		mutate func(map[string]any)
	}{
		"deployment strategy": {deployment, func(spec map[string]any) { delete(spec, "strategy") }},
		"daemon revision":     {daemonSet, func(spec map[string]any) { delete(spec, "revisionHistoryLimit") }},
		"pod termination": {deployment, func(spec map[string]any) {
			pod := spec["template"].(map[string]any)["spec"].(map[string]any)
			delete(pod["containers"].([]any)[0].(map[string]any), "terminationMessagePolicy")
		}},
	} {
		t.Run(name, func(t *testing.T) {
			candidate := testCase.item
			candidate.Body = deepCopy(testCase.item.Body).(map[string]any)
			testCase.mutate(candidate.Body["spec"].(map[string]any))
			if err := requireExplicitKubernetesDefaults([]object{candidate}); err == nil {
				t.Fatal("implicit workload default passed signed-bundle preflight")
			}
		})
	}
}

func TestInstallerNeverSealsBooleanOnlySignatureOrRevocationClaims(t *testing.T) {
	bundle := testBundle(t, `apiVersion: v1
kind: ResourceQuota
metadata: {name: nfs-reachability-observations, namespace: release-a}
`, requiredStoragePermits...)
	opts := testOptions(t, bundle)
	err := runTestInstaller(opts, &fakeExecutor{}, testIssued.Add(time.Minute))
	if err != nil {
		t.Fatal(err)
	}
	envelope, got := readSealedEvidence(t, opts.evidencePath)
	raw, _ := json.Marshal(got)
	for _, forbidden := range []string{"signatureVerified", "credentialRevoked", "revocationReadback"} {
		if strings.Contains(string(raw), forbidden) {
			t.Fatalf("boolean-only trust claim %q was sealed: %s", forbidden, raw)
		}
	}
	if !strings.Contains(string(raw), "installAttestation") || !strings.Contains(string(raw), "revocationReceipt") || len(envelope.SigstoreBundle) == 0 {
		t.Fatalf("cryptographic trust artifacts missing: %s", raw)
	}
}

func TestHermeticCryptoVerificationRejectsTamperingAndWrongTrustFlags(t *testing.T) {
	bundle := testBundle(t, `apiVersion: v1
kind: ResourceQuota
metadata: {name: nfs-reachability-observations, namespace: release-a}
`, requiredStoragePermits...)
	opts := testOptions(t, bundle)
	configValue, _ := testCryptoConfigs.Load(opts.cosign)
	config := configValue.(testCryptoConfig)
	var installEnvelope signedEnvelope
	if err := readJSONFile(opts.attestationPath, &installEnvelope); err != nil {
		t.Fatal(err)
	}
	receipt := revocationReceipt{SchemaVersion: 1, Provider: "provider", CredentialIDHash: testDigest, Nonce: "nonce-a", OperationID: "operation-a", AuthorityEpoch: 1, MintRequestSHA256: testDigest, RevokeRequestSHA256: testDigest, Status: "revoked", ReadbackStatus: "revoked", RevokedAt: testIssued.Add(20 * time.Second).Format(time.RFC3339), ReadbackAt: testIssued.Add(40 * time.Second).Format(time.RFC3339), DeniedProof: deniedProof{Probe: config.policy.PostRevokeProbe, ObservedAt: testIssued.Add(30 * time.Second).Format(time.RFC3339), HTTPStatus: 403, Reason: "revoked", RequestSHA256: testDigest, ResponseSHA256: testDigest}}
	artifacts := map[string]struct {
		envelope signedEnvelope
		signer   signerPolicy
		out      func() any
	}{
		"install":  {installEnvelope, config.policy.ReleaseSigner, func() any { return &installAttestation{} }},
		"receipt":  {envelopeFor(receipt, config.policy.RevocationSigner, config.privateKey), config.policy.RevocationSigner, func() any { return &revocationReceipt{} }},
		"evidence": {envelopeFor(evidence{SchemaVersion: 2, Outcome: "succeeded"}, config.policy.ReleaseSigner, config.privateKey), config.policy.ReleaseSigner, func() any { return &evidence{} }},
		"catalog":  {envelopeFor(catalogEntry{SchemaVersion: 1, BundleSHA256: testDigest}, config.policy.ReleaseSigner, config.privateKey), config.policy.ReleaseSigner, func() any { return &catalogEntry{} }},
	}
	verifier := installer{exec: osExecutor{}}
	for name, artifact := range artifacts {
		t.Run(name+" valid", func(t *testing.T) {
			if err := verifier.verifyEnvelope(context.Background(), opts, artifact.envelope, artifact.signer, artifact.out()); err != nil {
				t.Fatalf("valid Ed25519 artifact failed: %v", err)
			}
		})
		t.Run(name+" bad bundle", func(t *testing.T) {
			tampered := artifact.envelope
			var signature hermeticBundle
			if err := json.Unmarshal(tampered.SigstoreBundle, &signature); err != nil {
				t.Fatal(err)
			}
			signature.Signature = base64.StdEncoding.EncodeToString(make([]byte, ed25519.SignatureSize))
			tampered.SigstoreBundle, _ = json.Marshal(signature)
			if err := verifier.verifyEnvelope(context.Background(), opts, tampered, artifact.signer, artifact.out()); err == nil {
				t.Fatal("tampered signature was accepted")
			}
		})
	}
	t.Run("wrong payload", func(t *testing.T) {
		tampered := installEnvelope
		payload, _ := base64.StdEncoding.DecodeString(tampered.PayloadBase64)
		var att installAttestation
		_ = json.Unmarshal(payload, &att)
		att.Nonce = "tampered"
		payload, _ = json.Marshal(att)
		tampered.PayloadBase64 = base64.StdEncoding.EncodeToString(payload)
		if err := verifier.verifyEnvelope(context.Background(), opts, tampered, config.policy.ReleaseSigner, &installAttestation{}); err == nil {
			t.Fatal("payload not covered by Ed25519 signature")
		}
	})
	for name, signer := range map[string]signerPolicy{
		"wrong signer": {Identity: "https://attacker.example", OIDCIssuer: config.policy.ReleaseSigner.OIDCIssuer},
		"wrong OIDC":   {Identity: config.policy.ReleaseSigner.Identity, OIDCIssuer: "https://attacker.example"},
	} {
		t.Run(name, func(t *testing.T) {
			if err := verifier.verifyEnvelope(context.Background(), opts, installEnvelope, signer, &installAttestation{}); err == nil {
				t.Fatal("wrong trust flag was accepted")
			}
		})
	}
	t.Run("unexpected flag", func(t *testing.T) {
		payload, _ := base64.StdEncoding.DecodeString(installEnvelope.PayloadBase64)
		bundlePath := filepath.Join(t.TempDir(), "bundle.json")
		if err := os.WriteFile(bundlePath, installEnvelope.SigstoreBundle, 0o600); err != nil {
			t.Fatal(err)
		}
		_, err := (osExecutor{}).Run(context.Background(), payload, opts.cosign, "verify-blob", "--bundle", bundlePath, "--certificate-identity", config.policy.ReleaseSigner.Identity, "--certificate-oidc-issuer", config.policy.ReleaseSigner.OIDCIssuer, "--insecure-ignore-sct", "-")
		if err == nil {
			t.Fatal("unexpected crypto flag was accepted")
		}
	})
}

func TestRevocationReceiptRequiresAuthorityBindingAndPreExpiryReadback(t *testing.T) {
	policy := testPolicy()
	attestation := installAttestation{
		CredentialIDHash: testDigest,
		Nonce:            "nonce-a",
		OperationID:      "operation-a",
		IssuedAt:         testIssued.Format(time.RFC3339),
		ExpiresAt:        testIssued.Add(10 * time.Minute).Format(time.RFC3339),
	}
	valid := revocationReceipt{
		SchemaVersion:               1,
		Provider:                    "provider",
		CredentialIDHash:            testDigest,
		Nonce:                       attestation.Nonce,
		OperationID:                 attestation.OperationID,
		AuthorityEpoch:              1,
		MintRequestSHA256:           testDigest,
		RevokeRequestSHA256:         testDigest,
		Status:                      "revoked",
		ReadbackStatus:              "revoked",
		RevokedAt:                   testIssued.Add(20 * time.Second).Format(time.RFC3339),
		ReadbackAt:                  testIssued.Add(40 * time.Second).Format(time.RFC3339),
		verifiedSignatureApprovedAt: testIssued.Add(40 * time.Second),
		verifiedSignatureExpiresAt:  testIssued.Add(41 * time.Second),
		DeniedProof: deniedProof{
			Probe:          policy.PostRevokeProbe,
			ObservedAt:     testIssued.Add(30 * time.Second).Format(time.RFC3339),
			HTTPStatus:     403,
			Reason:         "revoked",
			RequestSHA256:  testDigest,
			ResponseSHA256: testDigest,
		},
	}
	if err := validateRevocationReceipt(testIssued.Add(time.Minute), valid, policy, attestation, testDigest); err != nil {
		t.Fatalf("valid authority-bound receipt rejected: %v", err)
	}

	for name, mutate := range map[string]func(*revocationReceipt){
		"non-positive authority epoch": func(receipt *revocationReceipt) { receipt.AuthorityEpoch = 0 },
		"invalid mint request digest":  func(receipt *revocationReceipt) { receipt.MintRequestSHA256 = "sha256:not-canonical" },
		"readback at expiry": func(receipt *revocationReceipt) {
			receipt.ReadbackAt = attestation.ExpiresAt
		},
	} {
		t.Run(name, func(t *testing.T) {
			receipt := valid
			mutate(&receipt)
			if err := validateRevocationReceipt(testIssued.Add(11*time.Minute), receipt, policy, attestation, testDigest); err == nil {
				t.Fatal("invalid authority receipt was accepted")
			}
		})
	}
}

func TestVerifyCommandMatchesBackendLiveRunnerContract(t *testing.T) {
	policy := testPolicy()
	cryptoPath, privateKey := newHermeticCosign(t, policy)
	bundle := []byte("canonical rendered bundle\n")
	evidenceEnvelope, _ := json.Marshal(envelopeFor(evidence{}, policy.ReleaseSigner, privateKey))
	catalogEnvelope, _ := json.Marshal(envelopeFor(catalogEntry{}, policy.ReleaseSigner, privateKey))

	for _, testCase := range []struct {
		kind              string
		artifact          []byte
		detachedSignature bool
	}{
		{kind: "install-bundle", artifact: bundle, detachedSignature: true},
		{kind: "install-evidence", artifact: evidenceEnvelope},
		{kind: "version-catalog", artifact: catalogEnvelope},
	} {
		t.Run(testCase.kind, func(t *testing.T) {
			directory := t.TempDir()
			artifactPath := filepath.Join(directory, "artifact")
			attestationPath := filepath.Join(directory, "attestation.json")
			if err := os.WriteFile(artifactPath, testCase.artifact, 0o600); err != nil {
				t.Fatal(err)
			}
			digest := sha256String(testCase.artifact)
			args := []string{"--artifact-kind", testCase.kind, "--artifact", artifactPath, "--digest", digest, "--certificate-identity", policy.ReleaseSigner.Identity, "--certificate-oidc-issuer", policy.ReleaseSigner.OIDCIssuer, "--attestation-out", attestationPath}
			if testCase.detachedSignature {
				signaturePath := filepath.Join(directory, "artifact.sigstore.json")
				if err := os.WriteFile(signaturePath, sigstoreBundleForPayload(testCase.artifact, policy.ReleaseSigner, privateKey), 0o600); err != nil {
					t.Fatal(err)
				}
				args = append(args, "--signature-bundle", signaturePath)
			}
			if err := runVerifyCommand(context.Background(), cryptoPath, args); err != nil {
				t.Fatalf("generic verifier rejected canonical %s: %v", testCase.kind, err)
			}
			raw, err := os.ReadFile(attestationPath)
			if err != nil {
				t.Fatal(err)
			}
			var got map[string]any
			if err := json.Unmarshal(raw, &got); err != nil {
				t.Fatal(err)
			}
			want := map[string]any{
				"schemaVersion": float64(1), "verificationMethod": "cosign-verify-blob", "artifactKind": testCase.kind, "artifactSHA256": digest,
				"certificateIdentity": policy.ReleaseSigner.Identity, "certificateOIDCIssuer": policy.ReleaseSigner.OIDCIssuer,
			}
			if !reflect.DeepEqual(got, want) || len(got) != 6 {
				t.Fatalf("attestation keys/schema were not exact: got %#v want %#v", got, want)
			}
			if err := runVerifyCommand(context.Background(), cryptoPath, append(args, "--unexpected")); err == nil {
				t.Fatal("verify accepted an extra Live runner argument")
			}
		})
	}
}

func TestVerifyCommandRejectsNonCanonicalArtifactContracts(t *testing.T) {
	policy := testPolicy()
	cryptoPath, privateKey := newHermeticCosign(t, policy)
	directory := t.TempDir()
	attestationPath := filepath.Join(directory, "attestation.json")
	rawSignaturePath := filepath.Join(directory, "detached.sigstore.json")
	if err := os.WriteFile(rawSignaturePath, sigstoreBundleForPayload([]byte("artifact"), policy.ReleaseSigner, privateKey), 0o600); err != nil {
		t.Fatal(err)
	}
	baseArgs := func(kind, artifactPath string, artifact []byte) []string {
		return []string{"--artifact-kind", kind, "--artifact", artifactPath, "--digest", sha256String(artifact), "--certificate-identity", policy.ReleaseSigner.Identity, "--certificate-oidc-issuer", policy.ReleaseSigner.OIDCIssuer, "--attestation-out", attestationPath}
	}
	writeArtifact := func(t *testing.T, name string, artifact []byte) string {
		t.Helper()
		path := filepath.Join(directory, name)
		if err := os.WriteFile(path, artifact, 0o600); err != nil {
			t.Fatal(err)
		}
		return path
	}

	raw := []byte("artifact")
	rawPath := writeArtifact(t, "raw", raw)
	evidence := envelopeFor(evidence{}, policy.ReleaseSigner, privateKey)
	evidenceJSON, _ := json.Marshal(evidence)
	evidencePath := writeArtifact(t, "evidence.json", evidenceJSON)
	embeddedSignaturePath := writeArtifact(t, "embedded.sigstore.json", evidence.SigstoreBundle)

	for name, args := range map[string][]string{
		"unknown kind":               append(baseArgs("unknown", rawPath, raw), "--signature-bundle", rawSignaturePath),
		"missing detached signature": baseArgs("install-bundle", rawPath, raw),
		"external envelope override": append(baseArgs("install-evidence", evidencePath, evidenceJSON), "--signature-bundle", embeddedSignaturePath),
	} {
		t.Run(name, func(t *testing.T) {
			if err := runVerifyCommand(context.Background(), cryptoPath, args); err == nil {
				t.Fatalf("verify accepted %s", name)
			}
		})
	}

	t.Run("envelope artifact type mismatch", func(t *testing.T) {
		catalogJSON, _ := json.Marshal(envelopeFor(catalogEntry{}, policy.ReleaseSigner, privateKey))
		path := writeArtifact(t, "catalog-as-evidence.json", catalogJSON)
		if err := runVerifyCommand(context.Background(), cryptoPath, baseArgs("install-evidence", path, catalogJSON)); err == nil {
			t.Fatal("verify accepted an envelope with the wrong artifactType")
		}
	})

	t.Run("envelope extra key", func(t *testing.T) {
		var fields map[string]any
		if err := json.Unmarshal(evidenceJSON, &fields); err != nil {
			t.Fatal(err)
		}
		fields["unexpected"] = true
		artifact, _ := json.Marshal(fields)
		path := writeArtifact(t, "extra-key.json", artifact)
		if err := runVerifyCommand(context.Background(), cryptoPath, baseArgs("install-evidence", path, artifact)); err == nil {
			t.Fatal("verify accepted a signed envelope with an extra JSON key")
		}
	})

	t.Run("tampered embedded payload", func(t *testing.T) {
		payload, err := base64.StdEncoding.DecodeString(evidence.PayloadBase64)
		if err != nil {
			t.Fatal(err)
		}
		evidence.PayloadBase64 = base64.StdEncoding.EncodeToString(append(payload, '\n'))
		artifact, _ := json.Marshal(evidence)
		path := writeArtifact(t, "tampered-payload.json", artifact)
		if err := runVerifyCommand(context.Background(), cryptoPath, baseArgs("install-evidence", path, artifact)); err == nil {
			t.Fatal("verify accepted a payload not covered by the embedded signature")
		}
	})
}

func TestSchemaV2FixtureFreezesCrossRepoArtifactNames(t *testing.T) {
	var schema struct {
		SchemaVersion int `json:"schemaVersion"`
		Envelope      struct {
			ExactKeys []string `json:"exactKeys"`
		} `json:"envelope"`
		Artifacts map[string]struct {
			ExactKeys []string `json:"exactKeys"`
		} `json:"artifacts"`
	}
	if err := readJSONFile("schema-v2.json", &schema); err != nil {
		t.Fatal(err)
	}
	want := []string{"failure-marker", "install-attestation", "install-evidence", "revocation-receipt", "verify-attestation", "version-catalog"}
	got := make([]string, 0, len(schema.Artifacts))
	for name := range schema.Artifacts {
		got = append(got, name)
	}
	slices.Sort(got)
	if schema.SchemaVersion != 2 || !reflect.DeepEqual(got, want) {
		t.Fatalf("cross-repo schema-v2 drift: version=%d artifacts=%v", schema.SchemaVersion, got)
	}
	samples := map[string]any{
		"install-attestation": installAttestation{}, "revocation-receipt": revocationReceipt{},
		"install-evidence": evidence{}, "failure-marker": untrustedEvidenceMarker{},
		"version-catalog": catalogEntry{}, "verify-attestation": verificationAttestation{},
	}
	for name, sample := range samples {
		data, _ := json.Marshal(sample)
		var fields map[string]any
		_ = json.Unmarshal(data, &fields)
		actual := make([]string, 0, len(fields))
		for field := range fields {
			actual = append(actual, field)
		}
		slices.Sort(actual)
		expected := append([]string(nil), schema.Artifacts[name].ExactKeys...)
		slices.Sort(expected)
		if !reflect.DeepEqual(actual, expected) {
			t.Errorf("%s encoder/schema exactKeys drift: got %v want %v", name, actual, expected)
		}
	}
	envelopeData, _ := json.Marshal(signedEnvelope{})
	var envelopeFields map[string]any
	_ = json.Unmarshal(envelopeData, &envelopeFields)
	actualEnvelope := make([]string, 0, len(envelopeFields))
	for field := range envelopeFields {
		actualEnvelope = append(actualEnvelope, field)
	}
	slices.Sort(actualEnvelope)
	expectedEnvelope := append([]string(nil), schema.Envelope.ExactKeys...)
	slices.Sort(expectedEnvelope)
	if !reflect.DeepEqual(actualEnvelope, expectedEnvelope) {
		t.Fatalf("envelope encoder/schema exactKeys drift: got %v want %v", actualEnvelope, expectedEnvelope)
	}
	checkData, _ := json.Marshal(authorizationCheck{})
	if !strings.Contains(string(checkData), `"namespace"`) {
		t.Fatalf("authorization namespace disappeared from exact schema: %s", checkData)
	}
}

func TestRevokeAdapterErrorStillRequiresAndSealsFinalReadback(t *testing.T) {
	bundle := testBundle(t, `apiVersion: v1
kind: ResourceQuota
metadata: {name: nfs-reachability-observations, namespace: release-a}
`, requiredStoragePermits...)
	opts := testOptions(t, bundle)
	executor := &fakeExecutor{failRevoke: true}
	if err := runTestInstaller(opts, executor, testIssued.Add(time.Minute)); err != nil {
		t.Fatalf("verified final revocation should dominate adapter transport error: %v", err)
	}
	_, got := readSealedEvidence(t, opts.evidencePath)
	if got.Outcome != "succeeded" || got.RevocationReceipt == nil || !strings.Contains(got.RevocationAdapterError, "provider unavailable") {
		t.Fatalf("adapter error or final receipt was not sealed: %#v", got)
	}
	joined := strings.Join(executor.calls, "\n")
	if strings.Index(joined, "/external/revocation-readback") < strings.Index(joined, "/external/revoke") {
		t.Fatalf("signed readback did not follow revoke attempt:\n%s", joined)
	}
}

func TestSignedClusterIdentityFailsClosedBeforeAuthorityOrInventory(t *testing.T) {
	bundle := testBundle(t, `apiVersion: v1
kind: ResourceQuota
metadata: {name: nfs-reachability-observations, namespace: release-a}
`, requiredStoragePermits...)
	opts := testOptions(t, bundle)
	executor := &fakeExecutor{kubeSystemUID: "aaaaaaaa-bbbb-cccc-dddd-eeeeeeeeeeee"}
	err := runTestInstaller(opts, executor, testIssued.Add(time.Minute))
	joined := strings.Join(executor.calls, "\n")
	if err == nil || !strings.Contains(err.Error(), "kube-system UID") || strings.Contains(joined, "auth can-i") || strings.Contains(joined, "--all-namespaces") || strings.Contains(joined, "kubectl apply") {
		t.Fatalf("wrong target crossed pre-mutation cluster gate: err=%v calls=%s", err, joined)
	}
}

func TestInstallerRejectsUnpinnedPolicyAndMismatchedSignedClaims(t *testing.T) {
	bundle := testBundle(t, `apiVersion: v1
kind: ResourceQuota
metadata: {name: nfs-reachability-observations, namespace: release-a}
`, requiredStoragePermits...)
	for name, mutate := range map[string]func(*options){
		"unpinned policy": func(opts *options) { opts.trustPolicyDigest = "sha256:" + strings.Repeat("0", 64) },
		"mismatched claims": func(opts *options) {
			rewriteAttestation(t, *opts, func(att *installAttestation) { att.Identity.Environment = "production" })
		},
	} {
		t.Run(name, func(t *testing.T) {
			opts := testOptions(t, bundle)
			mutate(&opts)
			executor := &fakeExecutor{}
			err := runTestInstaller(opts, executor, testIssued.Add(time.Minute))
			if err == nil || strings.Contains(strings.Join(executor.calls, "\n"), "kubectl") {
				t.Fatalf("untrusted install reached Kubernetes: err=%v calls=%v", err, executor.calls)
			}
			if _, statErr := os.Stat(opts.catalogPath); !errors.Is(statErr, os.ErrNotExist) {
				t.Fatalf("untrusted install produced a catalog entry: %v", statErr)
			}
		})
	}
}

func TestInstallerRejectsPaginatedInventoryBeforeMutation(t *testing.T) {
	bundle := testBundle(t, `apiVersion: v1
kind: ResourceQuota
metadata: {name: nfs-reachability-observations, namespace: release-a}
`, requiredStoragePermits...)
	opts := testOptions(t, bundle)
	executor := &fakeExecutor{paginated: true}
	err := runTestInstaller(opts, executor, testIssued.Add(time.Minute))
	joined := strings.Join(executor.calls, "\n")
	if err == nil || !strings.Contains(err.Error(), "paginated") || strings.Contains(joined, "kubectl apply") {
		t.Fatalf("incomplete inventory was not fail-closed before mutation: err=%v calls=%s", err, joined)
	}
}

func TestDirectReadbackRejectsEveryUnsignedSecurityMutation(t *testing.T) {
	bundle := testBundle(t, `apiVersion: apps/v1
kind: Deployment
metadata: {name: storage-probe, namespace: release-a}
spec:
  replicas: 1
  revisionHistoryLimit: 10
  progressDeadlineSeconds: 600
  strategy: {type: RollingUpdate, rollingUpdate: {maxUnavailable: 25%, maxSurge: 25%}}
  selector: {matchLabels: {app: storage-probe}}
  template:
    metadata: {creationTimestamp: null, labels: {app: storage-probe}}
    spec:
      dnsPolicy: ClusterFirst
      restartPolicy: Always
      schedulerName: default-scheduler
      securityContext: {}
      serviceAccountName: default
      serviceAccount: default
      terminationGracePeriodSeconds: 30
      containers:
        - name: probe
          image: example.invalid/probe@sha256:1111111111111111111111111111111111111111111111111111111111111111
          imagePullPolicy: IfNotPresent
          terminationMessagePath: /dev/termination-log
          terminationMessagePolicy: File
          resources: {}
---
apiVersion: rbac.authorization.k8s.io/v1
kind: Role
metadata: {name: storage-probe-role, namespace: release-a}
rules:
  - apiGroups: [""]
    resources: [pods]
    verbs: [get]
`, requiredStoragePermits...)
	mutations := map[string]func(map[string]any){
		"hostPID": func(body map[string]any) {
			if body["kind"] != "Deployment" {
				return
			}
			body["spec"].(map[string]any)["template"].(map[string]any)["spec"].(map[string]any)["hostPID"] = true
		},
		"privileged": func(body map[string]any) {
			if body["kind"] != "Deployment" {
				return
			}
			body["spec"].(map[string]any)["template"].(map[string]any)["spec"].(map[string]any)["containers"].([]any)[0].(map[string]any)["securityContext"] = map[string]any{"privileged": true}
		},
		"extra volume": func(body map[string]any) {
			if body["kind"] != "Deployment" {
				return
			}
			body["spec"].(map[string]any)["template"].(map[string]any)["spec"].(map[string]any)["volumes"] = []any{map[string]any{"name": "host", "hostPath": map[string]any{"path": "/"}}}
		},
		"extra rule": func(body map[string]any) {
			if body["kind"] != "Role" {
				return
			}
			body["rules"] = []any{map[string]any{"apiGroups": []any{"*"}, "resources": []any{"*"}, "verbs": []any{"*"}}}
		},
		"selector": func(body map[string]any) {
			if body["kind"] == "Deployment" {
				body["spec"].(map[string]any)["selector"] = map[string]any{"matchLabels": map[string]any{"app": "other"}}
			}
		},
		"container ports": func(body map[string]any) {
			if body["kind"] == "Deployment" {
				body["spec"].(map[string]any)["template"].(map[string]any)["spec"].(map[string]any)["containers"].([]any)[0].(map[string]any)["ports"] = []any{map[string]any{"containerPort": float64(8443), "protocol": "TCP"}}
			}
		},
		"replicas": func(body map[string]any) {
			if body["kind"] == "Deployment" {
				body["spec"].(map[string]any)["replicas"] = float64(3)
			}
		},
	}
	for name, mutation := range mutations {
		t.Run(name, func(t *testing.T) {
			opts := testOptions(t, bundle)
			err := runTestInstaller(opts, &fakeExecutor{installedMutation: mutation}, testIssued.Add(time.Minute))
			if err == nil || !strings.Contains(err.Error(), "installed body mismatch") {
				t.Fatalf("unsigned mutation passed exact direct readback: %v", err)
			}
		})
	}
}

func TestCRDDefaultMustBeSignedAndReadBackExactly(t *testing.T) {
	body := `apiVersion: apiextensions.k8s.io/v1
kind: CustomResourceDefinition
metadata: {name: widgets.example.io}
spec:
  group: example.io
  preserveUnknownFields: false
  scope: Namespaced
  names: {plural: widgets, singular: widget, kind: Widget, listKind: WidgetList}
  conversion: {strategy: None}
  versions: [{name: v1, served: true, storage: true, schema: {openAPIV3Schema: {type: object}}}]
`
	t.Run("explicit server default", func(t *testing.T) {
		bundle := testBundle(t, body, requiredStoragePermits...)
		opts := testOptions(t, bundle)
		if err := runTestInstaller(opts, &fakeExecutor{}, testIssued.Add(time.Minute)); err != nil {
			t.Fatalf("explicit CRD default failed exact readback: %v", err)
		}
	})
	t.Run("safe zero default omitted by API serialization", func(t *testing.T) {
		bundle := testBundle(t, body, requiredStoragePermits...)
		opts := testOptions(t, bundle)
		executor := &fakeExecutor{installedMutation: func(installed map[string]any) {
			delete(installed["spec"].(map[string]any), "preserveUnknownFields")
		}}
		if err := runTestInstaller(opts, executor, testIssued.Add(time.Minute)); err != nil {
			t.Fatalf("safe serialized Kubernetes default failed normalized readback: %v", err)
		}
	})
	t.Run("missing explicit default", func(t *testing.T) {
		bundle := testBundle(t, strings.Replace(body, "  conversion: {strategy: None}\n", "", 1), requiredStoragePermits...)
		opts := testOptions(t, bundle)
		executor := &fakeExecutor{}
		err := runTestInstaller(opts, executor, testIssued.Add(time.Minute))
		if err == nil || !strings.Contains(err.Error(), "explicitly materialize") || strings.Contains(strings.Join(executor.calls, "\n"), "auth can-i") || strings.Contains(strings.Join(executor.calls, "\n"), "kubectl apply") {
			t.Fatalf("implicit API-server default crossed pre-apply gate: %v", err)
		}
	})
	t.Run("missing defaulted CRD name", func(t *testing.T) {
		bundle := testBundle(t, strings.Replace(body, ", listKind: WidgetList", "", 1), requiredStoragePermits...)
		opts := testOptions(t, bundle)
		executor := &fakeExecutor{}
		err := runTestInstaller(opts, executor, testIssued.Add(time.Minute))
		if err == nil || !strings.Contains(err.Error(), "singular and listKind") || strings.Contains(strings.Join(executor.calls, "\n"), "kubectl apply") {
			t.Fatalf("implicit CRD name default crossed pre-apply gate: %v", err)
		}
	})
}

func TestAPIServiceAndWebhookDefaultsAreSignedAndNormalized(t *testing.T) {
	t.Run("APIService serialized false", func(t *testing.T) {
		bundle := testBundle(t, `apiVersion: apiregistration.k8s.io/v1
kind: APIService
metadata: {name: v1.example.io}
spec:
  group: example.io
  version: v1
  groupPriorityMinimum: 100
  versionPriority: 100
  insecureSkipTLSVerify: false
  caBundle: dGVzdA==
  service: {name: api, namespace: release-a, port: 443}
`, requiredStoragePermits...)
		opts := testOptions(t, bundle)
		executor := &fakeExecutor{installedMutation: func(installed map[string]any) {
			delete(installed["spec"].(map[string]any), "insecureSkipTLSVerify")
		}}
		if err := runTestInstaller(opts, executor, testIssued.Add(time.Minute)); err != nil {
			t.Fatalf("safe serialized APIService default failed normalized readback: %v", err)
		}
	})

	t.Run("webhook selectors", func(t *testing.T) {
		bundle := testBundle(t, `apiVersion: admissionregistration.k8s.io/v1
kind: ValidatingWebhookConfiguration
metadata: {name: validate.example.io}
webhooks:
  - name: validate.example.io
    admissionReviewVersions: [v1]
    failurePolicy: Fail
    matchPolicy: Exact
    sideEffects: None
    timeoutSeconds: 5
    clientConfig:
      service: {name: api, namespace: release-a, path: /validate, port: 443}
    rules: [{operations: [CREATE], apiGroups: [example.io], apiVersions: [v1], resources: [widgets], scope: Namespaced}]
`, requiredStoragePermits...)
		opts := testOptions(t, bundle)
		executor := &fakeExecutor{}
		err := runTestInstaller(opts, executor, testIssued.Add(time.Minute))
		if err == nil || !strings.Contains(err.Error(), "namespaceSelector and objectSelector") || strings.Contains(strings.Join(executor.calls, "\n"), "kubectl apply") {
			t.Fatalf("implicit webhook selector defaults crossed pre-apply gate: %v", err)
		}
	})
}

func TestRuntimeIdentitiesFailClosedOnAuthorizationOrWildcardRole(t *testing.T) {
	bundle := testBundle(t, `apiVersion: v1
kind: ResourceQuota
metadata: {name: nfs-reachability-observations, namespace: release-a}
`, requiredStoragePermits...)
	t.Run("live can-i", func(t *testing.T) {
		opts := testOptions(t, bundle)
		executor := &fakeExecutor{allowRuntime: true}
		err := runTestInstaller(opts, executor, testIssued.Add(time.Minute))
		if err == nil || strings.Contains(strings.Join(executor.calls, "\n"), "kubectl apply") {
			t.Fatalf("runtime escalation crossed pre-apply gate: %v", err)
		}
	})
	t.Run("wildcard ClusterRole", func(t *testing.T) {
		opts := testOptions(t, bundle)
		executor := &fakeExecutor{items: []map[string]any{
			{"apiVersion": "rbac.authorization.k8s.io/v1", "kind": "ClusterRole", "metadata": map[string]any{"name": "runtime-wild", "resourceVersion": "1"}, "rules": []any{map[string]any{"apiGroups": []any{"*"}, "resources": []any{"*"}, "verbs": []any{"*"}}}},
			{"apiVersion": "rbac.authorization.k8s.io/v1", "kind": "ClusterRoleBinding", "metadata": map[string]any{"name": "runtime-wild-binding", "resourceVersion": "1"}, "subjects": []any{map[string]any{"kind": "ServiceAccount", "namespace": "operator-system", "name": "gpustack-operator"}}, "roleRef": map[string]any{"kind": "ClusterRole", "name": "runtime-wild"}},
		}}
		err := runTestInstaller(opts, executor, testIssued.Add(time.Minute))
		if err == nil || !strings.Contains(err.Error(), "cluster-admin-equivalent") || strings.Contains(strings.Join(executor.calls, "\n"), "kubectl apply") {
			t.Fatalf("wildcard role crossed pre-apply gate: %v", err)
		}
	})
	t.Run("namespaced RoleBinding", func(t *testing.T) {
		opts := testOptions(t, bundle)
		executor := &fakeExecutor{items: []map[string]any{
			{"apiVersion": "rbac.authorization.k8s.io/v1", "kind": "Role", "metadata": map[string]any{"name": "runtime-wild", "namespace": "operator-system", "resourceVersion": "1"}, "rules": []any{map[string]any{"apiGroups": []any{""}, "resources": []any{"secrets"}, "verbs": []any{"*"}}}},
			{"apiVersion": "rbac.authorization.k8s.io/v1", "kind": "RoleBinding", "metadata": map[string]any{"name": "runtime-wild-binding", "namespace": "operator-system", "resourceVersion": "1"}, "subjects": []any{map[string]any{"kind": "ServiceAccount", "namespace": "operator-system", "name": "gpustack-operator"}}, "roleRef": map[string]any{"kind": "Role", "name": "runtime-wild"}},
		}}
		if err := runTestInstaller(opts, executor, testIssued.Add(time.Minute)); err == nil || !strings.Contains(err.Error(), "cluster-admin-equivalent") {
			t.Fatalf("namespaced wildcard RoleBinding passed: %v", err)
		}
	})
	t.Run("aggregationRule", func(t *testing.T) {
		opts := testOptions(t, bundle)
		executor := &fakeExecutor{items: []map[string]any{
			{"apiVersion": "rbac.authorization.k8s.io/v1", "kind": "ClusterRole", "metadata": map[string]any{"name": "runtime-aggregate", "resourceVersion": "1"}, "aggregationRule": map[string]any{"clusterRoleSelectors": []any{map[string]any{"matchLabels": map[string]any{"rbac.example/aggregate": "true"}}}}, "rules": []any{}},
			{"apiVersion": "rbac.authorization.k8s.io/v1", "kind": "ClusterRoleBinding", "metadata": map[string]any{"name": "runtime-aggregate-binding", "resourceVersion": "1"}, "subjects": []any{map[string]any{"kind": "ServiceAccount", "namespace": "operator-system", "name": "gpustack-operator"}}, "roleRef": map[string]any{"kind": "ClusterRole", "name": "runtime-aggregate"}},
		}}
		if err := runTestInstaller(opts, executor, testIssued.Add(time.Minute)); err == nil || !strings.Contains(err.Error(), "aggregated") {
			t.Fatalf("aggregationRule passed before controller convergence: %v", err)
		}
	})
	for name, mutate := range map[string]func(*trustPolicy){
		"missing identity": func(policy *trustPolicy) { policy.RuntimeIdentities = nil },
		"missing matrix":   func(policy *trustPolicy) { policy.ForbiddenAuthorizationMatrix = nil },
	} {
		t.Run(name, func(t *testing.T) {
			policy := testPolicy()
			mutate(&policy)
			if err := validateTrustPolicy(policy); err == nil {
				t.Fatal("incomplete runtime policy accepted")
			}
		})
	}
}

func TestFailedOutcomeIsSealedOrExplicitlyUntrusted(t *testing.T) {
	bundle := testBundle(t, `apiVersion: v1
kind: ResourceQuota
metadata: {name: quota-a, namespace: release-a}
`, requiredStoragePermits...)
	t.Run("sealed failure without catalog", func(t *testing.T) {
		opts := testOptions(t, bundle)
		if err := os.WriteFile(opts.catalogPath, []byte(`{"schemaVersion":2,"artifactType":"version-catalog","stale":true}`), 0o600); err != nil {
			t.Fatal(err)
		}
		if err := runTestInstaller(opts, &fakeExecutor{failApply: true}, testIssued.Add(time.Minute)); err == nil {
			t.Fatal("expected install failure")
		}
		envelope, got := readSealedEvidence(t, opts.evidencePath)
		if envelope.SchemaVersion != 2 || envelope.ArtifactType != "install-evidence" || got.Outcome != "failed" {
			t.Fatalf("failure was not sealed as schema-v2: %#v %#v", envelope, got)
		}
		if _, err := os.Stat(opts.catalogPath); !errors.Is(err, os.ErrNotExist) {
			t.Fatalf("failed outcome retained success catalog: %v", err)
		}
	})
	t.Run("seal failure marker", func(t *testing.T) {
		opts := testOptions(t, bundle)
		if err := runTestInstaller(opts, &fakeExecutor{failApply: true, failSeal: true}, testIssued.Add(time.Minute)); err == nil {
			t.Fatal("seal failure returned success")
		}
		var marker untrustedEvidenceMarker
		if err := readJSONFile(opts.evidencePath, &marker); err != nil {
			t.Fatal(err)
		}
		if marker.SchemaVersion != 2 || marker.Outcome != "failed" || marker.Trusted || marker.Error == "" {
			t.Fatalf("seal failure was not explicit untrusted marker: %#v", marker)
		}
	})
}

func TestSuccessfulInstallLateFinalizationFailureClearsStaleCatalog(t *testing.T) {
	bundle := testBundle(t, `apiVersion: v1
kind: ResourceQuota
metadata: {name: nfs-reachability-observations, namespace: release-a}
`, requiredStoragePermits...)
	opts := testOptions(t, bundle)
	if err := os.WriteFile(opts.catalogPath, []byte(`{"schemaVersion":2,"artifactType":"version-catalog","stale":true}`), 0o600); err != nil {
		t.Fatal(err)
	}
	err := runTestInstaller(opts, &fakeExecutor{failSealCall: 2}, testIssued.Add(time.Minute))
	if err == nil {
		t.Fatal("late catalog seal failure returned success")
	}
	if _, statErr := os.Stat(opts.catalogPath); !errors.Is(statErr, os.ErrNotExist) {
		t.Fatalf("late finalization failure retained stale success catalog: %v", statErr)
	}
	var marker untrustedEvidenceMarker
	if readErr := readJSONFile(opts.evidencePath, &marker); readErr != nil {
		t.Fatal(readErr)
	}
	if marker.SchemaVersion != 2 || marker.Outcome != "failed" || marker.Trusted || marker.Error == "" {
		t.Fatalf("late finalization failure retained trusted success evidence: %#v", marker)
	}
}

func TestInstallerRejectsUnrelatedDeltaAndInvalidRevocationProof(t *testing.T) {
	bundle := testBundle(t, `apiVersion: v1
kind: ResourceQuota
metadata: {name: nfs-reachability-observations, namespace: release-a}
`, requiredStoragePermits...)
	unrelated := map[string]any{"apiVersion": "v1", "kind": "ResourceQuota", "metadata": map[string]any{"name": "tenant-quota", "namespace": "release-a", "resourceVersion": "1"}}
	for name, executor := range map[string]*fakeExecutor{
		"unrelated delta":           {items: []map[string]any{deepCopy(unrelated).(map[string]any)}, modifyUnrelated: true},
		"wrong credential receipt":  {wrongReceipt: true},
		"non-denied mutation proof": {receiptHTTPStatus: 200},
		"replayed nonce":            {wrongNonce: true},
		"wrong operation ID":        {wrongOperationID: true},
		"wrong request digest":      {wrongRequestDigest: true},
		"stale receipt":             {receiptClockSkew: -time.Minute},
		"future receipt":            {receiptClockSkew: 2 * time.Minute},
	} {
		t.Run(name, func(t *testing.T) {
			opts := testOptions(t, bundle)
			err := runTestInstaller(opts, executor, testIssued.Add(time.Minute))
			if err == nil {
				t.Fatal("invalid delta or revocation proof produced success")
			}
			if _, statErr := os.Stat(opts.catalogPath); !errors.Is(statErr, os.ErrNotExist) {
				t.Fatalf("failed install produced exact-version catalog: %v", statErr)
			}
		})
	}
}

func TestInstallerRollsBackPartialApplyAndRecordsFailure(t *testing.T) {
	bundle := testBundle(t, `apiVersion: v1
kind: ResourceQuota
metadata: {name: quota-a, namespace: release-a}
spec: {hard: {count/widgets.example.io: "100"}}
---
apiVersion: apps/v1
kind: Deployment
metadata: {name: deployment-a, namespace: release-a}
spec:
  replicas: 1
  revisionHistoryLimit: 10
  progressDeadlineSeconds: 600
  strategy: {type: RollingUpdate, rollingUpdate: {maxUnavailable: 25%, maxSurge: 25%}}
  selector: {matchLabels: {app: deployment-a}}
  template:
    metadata: {creationTimestamp: null, labels: {app: deployment-a}}
    spec:
      dnsPolicy: ClusterFirst
      restartPolicy: Always
      schedulerName: default-scheduler
      securityContext: {}
      serviceAccountName: default
      serviceAccount: default
      terminationGracePeriodSeconds: 30
      containers:
        - name: app
          image: example.invalid/app@sha256:1111111111111111111111111111111111111111111111111111111111111111
          imagePullPolicy: IfNotPresent
          terminationMessagePath: /dev/termination-log
          terminationMessagePolicy: File
          resources: {}
---
apiVersion: v1
kind: Service
metadata: {name: service-a, namespace: release-a}
spec:
  type: ClusterIP
  sessionAffinity: None
  ipFamilyPolicy: SingleStack
  internalTrafficPolicy: Cluster
  selector: {app: deployment-a}
  ports: [{port: 443, protocol: TCP, targetPort: 9443}]
`, requiredStoragePermits...)
	opts := testOptions(t, bundle)
	executor := &fakeExecutor{failApply: true}
	err := runTestInstaller(opts, executor, testIssued.Add(time.Minute))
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
	for _, expected := range []string{
		"kubectl delete deployments.apps deployment-a --ignore-not-found=true --namespace release-a",
		"kubectl delete services service-a --ignore-not-found=true --namespace release-a",
		"kubectl get deployments.apps --all-namespaces --chunk-size=0 -o json",
		"kubectl get services --all-namespaces --chunk-size=0 -o json",
	} {
		if !strings.Contains(joined, expected) {
			t.Errorf("rollback omitted %q in\n%s", expected, joined)
		}
	}
	_, got := readSealedEvidence(t, opts.evidencePath)
	if got.Outcome != "failed" || !got.RollbackAttempted || got.RevocationReceipt == nil || len(got.RollbackInventory) != 12 {
		t.Fatalf("incomplete failure evidence: %#v", got)
	}
}

func TestInstallerRejectsLongLivedIdentityBeforeVerification(t *testing.T) {
	bundle := testBundle(t, "apiVersion: v1\nkind: ResourceQuota\nmetadata: {name: quota-a, namespace: release-a}\n", requiredStoragePermits...)
	opts := testOptions(t, bundle)
	rewriteAttestation(t, opts, func(att *installAttestation) {
		att.ExpiresAt = testIssued.Add(10*time.Minute + time.Second).Format(time.RFC3339)
	})
	executor := &fakeExecutor{}
	err := runTestInstaller(opts, executor, testIssued.Add(time.Minute))
	if err == nil || !strings.Contains(err.Error(), "exceeds 600 seconds") || !strings.Contains(strings.Join(executor.calls, "\n"), "verify-blob") {
		t.Fatalf("long-lived credential was not rejected before commands: %v %#v", err, executor.calls)
	}
}

func TestDigestFailureStillRevokesExternalCredential(t *testing.T) {
	bundle := testBundle(t, "apiVersion: v1\nkind: ResourceQuota\nmetadata: {name: quota-a, namespace: release-a}\n", requiredStoragePermits...)
	opts := testOptions(t, bundle)
	opts.digest = "sha256:" + strings.Repeat("0", 64)
	executor := &fakeExecutor{}
	err := runTestInstaller(opts, executor, testIssued.Add(time.Minute))
	if err == nil || !strings.Contains(err.Error(), "digest mismatch") {
		t.Fatalf("expected digest mismatch, got %v", err)
	}
	joined := strings.Join(executor.calls, "\n")
	if strings.Contains(joined, "kubectl") || !strings.Contains(joined, "verify-blob") || !strings.Contains(joined, "/external/revoke") || !strings.Contains(joined, "/external/revocation-readback") {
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
			_, _, err := parseBundle(testBundle(t, testCase.body, requiredStoragePermits...))
			if err == nil || !strings.Contains(err.Error(), "prohibited") {
				t.Fatalf("unsafe bundle accepted: %v", err)
			}
		})
	}
}

func TestSignedContractRequiresExactTwelvePermittedGVRs(t *testing.T) {
	body := `apiVersion: v1
kind: ResourceQuota
metadata: {name: quota-a, namespace: release-a}
	`
	statefulSet := permit{APIVersion: "apps/v1", Kind: "StatefulSet", Resource: "statefulsets", Scope: "Namespaced"}
	for name, permits := range map[string][]permit{
		"incomplete": {quotaPermit},
		"extra":      append(append([]permit(nil), requiredStoragePermits...), statefulSet),
	} {
		t.Run(name, func(t *testing.T) {
			_, _, err := parseBundle(testBundle(t, body, permits...))
			if err == nil || !strings.Contains(err.Error(), "exact permitted GVR") {
				t.Fatalf("non-exact signed GVR authority was accepted: %v", err)
			}
		})
	}
}

func TestHelmTemplatesCarryTheCompleteSignedPermittedGVRContract(t *testing.T) {
	chart, err := loader.Load(filepath.Join("..", "..", "deploy", "gpustack-operator", "chart"))
	if err != nil {
		t.Fatal(err)
	}
	values, err := chartutil.CoalesceValues(chart, map[string]any{
		"image": map[string]any{"digest": testDigest},
		"storageAPI": map[string]any{
			"enabled": true, "admissionRuntimeReady": true, "caBundlePEM": "test-ca", "releaseNamespace": "release-a",
			"backendReader": map[string]any{"url": "https://backend.example", "credentialSecretName": "reader-key"},
			"probe":         map[string]any{"enabled": true},
			"unmounter":     map[string]any{"enabled": true},
			"topologyIdentity": map[string]any{
				"enabled": true, "clusterPublicID": "stc_aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
				"admissionCredentialSecretName": "topology-admission-key",
				"reconcileCredentialSecretName": "topology-reconcile-key",
				"tlsSecretName":                 "topology-tls",
			},
		},
	})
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
	templates := []string{
		"templates/storage-api/install-bundle.yaml",
		"templates/storage-api/runtime-rbac.yaml",
		"templates/storage-api/probe-daemonset.yaml",
		"templates/storage-api/unmounter-daemonset.yaml",
		"templates/storage-api/topology-identity.yaml",
	}
	var rendered strings.Builder
	for _, suffix := range templates {
		found := false
		for name, data := range files {
			if strings.HasSuffix(name, suffix) {
				rendered.WriteString(strings.TrimPrefix(data, "\n"))
				rendered.WriteString("\n---\n")
				found = true
				break
			}
		}
		if !found {
			t.Fatalf("complete install bundle template did not render: %s", suffix)
		}
	}
	completeBundle := rendered.String()
	line, _, _ := strings.Cut(completeBundle, "\n")
	if !strings.HasPrefix(line, contractPrefix) {
		t.Fatalf("rendered bundle does not start with trusted contract header: %q", line)
	}
	decoded, err := base64.StdEncoding.DecodeString(strings.TrimPrefix(line, contractPrefix))
	if err != nil {
		t.Fatal(err)
	}
	var got contract
	if err := kyaml.Unmarshal(decoded, &got); err != nil {
		t.Fatal(err)
	}
	if got.SchemaVersion != 1 || len(got.PermittedGVRs) != 12 {
		t.Fatalf("incomplete install contract: %#v", got)
	}
	_, objects, err := parseBundle([]byte(completeBundle))
	if err != nil || len(objects) == 0 {
		t.Fatalf("rendered external install bundle is not accepted by runner: objects=%d err=%v", len(objects), err)
	}
	kinds := map[string]int{}
	for _, item := range objects {
		kinds[item.Permit.Kind]++
		if item.Permit.Kind == "Secret" || item.Permit.Kind == "Job" {
			t.Fatalf("private/bootstrap material entered signed bundle: %s", item.key())
		}
	}
	if kinds["Deployment"] != 2 || kinds["Service"] != 1 || kinds["DaemonSet"] != 2 {
		t.Fatalf("complete runtime objects missing from signed bundle: %#v", kinds)
	}
	if strings.Count(completeBundle, contractPrefix) != 1 {
		t.Fatalf("complete bundle has %d trusted-install headers", strings.Count(completeBundle, contractPrefix))
	}
	if err := requireExplicitKubernetesDefaults(objects); err != nil {
		t.Fatalf("rendered external install bundle omits signed Kubernetes defaults: %v", err)
	}
}
