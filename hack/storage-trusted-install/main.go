// Command storage-trusted-install applies the storage API bundle from an
// external, short-lived install plane. It never accepts or creates an
// in-cluster bootstrap credential.
package main

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"net/netip"
	"os"
	"os/exec"
	"path/filepath"
	"reflect"
	"sort"
	"strings"
	"time"

	kyaml "k8s.io/apimachinery/pkg/util/yaml"
)

const contractPrefix = "# storage.gpustack.ai/trusted-install-v1: "

type options struct {
	bundle, digest, attestationPath, trustPolicyPath, trustPolicyDigest string
	evidencePath, catalogPath, sealCommand                              string
	revokeCommand, revocationReadbackCommand                            string
	kubectl, cosign                                                     string
}

type permit struct {
	APIVersion string `json:"apiVersion"`
	Kind       string `json:"kind"`
	Resource   string `json:"resource"`
	Scope      string `json:"scope"`
}

var requiredStoragePermits = []permit{
	{APIVersion: "apiextensions.k8s.io/v1", Kind: "CustomResourceDefinition", Resource: "customresourcedefinitions", Scope: "Cluster"},
	{APIVersion: "apiregistration.k8s.io/v1", Kind: "APIService", Resource: "apiservices", Scope: "Cluster"},
	{
		APIVersion: "admissionregistration.k8s.io/v1",
		Kind:       "ValidatingWebhookConfiguration",
		Resource:   "validatingwebhookconfigurations",
		Scope:      "Cluster",
	},

	{APIVersion: "v1", Kind: "ResourceQuota", Resource: "resourcequotas", Scope: "Namespaced"},
	{APIVersion: "v1", Kind: "ServiceAccount", Resource: "serviceaccounts", Scope: "Namespaced"},
	{APIVersion: "v1", Kind: "Service", Resource: "services", Scope: "Namespaced"},
	{APIVersion: "rbac.authorization.k8s.io/v1", Kind: "Role", Resource: "roles", Scope: "Namespaced"},
	{APIVersion: "rbac.authorization.k8s.io/v1", Kind: "RoleBinding", Resource: "rolebindings", Scope: "Namespaced"},
	{APIVersion: "rbac.authorization.k8s.io/v1", Kind: "ClusterRole", Resource: "clusterroles", Scope: "Cluster"},
	{APIVersion: "rbac.authorization.k8s.io/v1", Kind: "ClusterRoleBinding", Resource: "clusterrolebindings", Scope: "Cluster"},
	{APIVersion: "apps/v1", Kind: "Deployment", Resource: "deployments", Scope: "Namespaced"},
	{APIVersion: "apps/v1", Kind: "DaemonSet", Resource: "daemonsets", Scope: "Namespaced"},
}

func (p permit) key() string { return p.APIVersion + "/" + p.Kind }
func (p permit) gvr() string {
	return p.APIVersion + "/" + p.Resource
}

func (p permit) kubectlResource() string {
	parts := strings.SplitN(p.APIVersion, "/", 2)
	if len(parts) == 1 {
		return p.Resource
	}
	return p.Resource + "." + parts[0]
}

type contract struct {
	SchemaVersion int      `json:"schemaVersion"`
	PermittedGVRs []permit `json:"permittedGVRs"`
}

type object struct {
	Permit    permit
	Namespace string
	Name      string
	Body      map[string]any
}

func (o object) key() string {
	return o.Permit.gvr() + "/" + o.Namespace + "/" + o.Name
}

type commandExecutor interface {
	Run(context.Context, []byte, string, ...string) ([]byte, error)
}

type osExecutor struct{}

func (osExecutor) Run(ctx context.Context, stdin []byte, name string, args ...string) ([]byte, error) {
	command := exec.CommandContext(ctx, name, args...)
	command.Stdin = bytes.NewReader(stdin)
	output, err := command.CombinedOutput()
	if err != nil {
		return nil, fmt.Errorf("%s: %w", filepath.Base(name), err)
	}
	return output, nil
}

type installer struct {
	exec commandExecutor
	now  func() time.Time
}

type evidence struct {
	SchemaVersion                int                        `json:"schemaVersion"`
	Outcome                      string                     `json:"outcome"`
	BundleSHA256                 string                     `json:"bundleSHA256"`
	CredentialIssued             string                     `json:"credentialIssuedAt"`
	CredentialExpires            string                     `json:"credentialExpiresAt"`
	InstallAttestation           *signedEnvelope            `json:"installAttestation"`
	PreInventory                 map[string]json.RawMessage `json:"preInventory"`
	PostInventory                map[string]json.RawMessage `json:"postInventory"`
	Readbacks                    map[string]json.RawMessage `json:"readbacks"`
	Authorization                map[string]string          `json:"authorization"`
	RollbackInventory            map[string]json.RawMessage `json:"rollbackInventory"`
	RevocationReceipt            *signedEnvelope            `json:"revocationReceipt"`
	RevocationAdapterError       string                     `json:"revocationAdapterError"`
	KubeTargetReadback           json.RawMessage            `json:"kubeTargetReadback"`
	RollbackAttempted            bool                       `json:"rollbackAttempted"`
	VersionCatalog               versionCatalog             `json:"versionCatalog"`
	TrustPolicySHA256            string                     `json:"trustPolicySHA256"`
	RuntimeIdentities            []runtimeIdentity          `json:"runtimeIdentities"`
	ForbiddenAuthorizationMatrix []authorizationCheck       `json:"forbiddenAuthorizationMatrix"`
	Error                        string                     `json:"error"`
}

type verificationAttestation struct {
	SchemaVersion         int    `json:"schemaVersion"`
	VerificationMethod    string `json:"verificationMethod"`
	ArtifactKind          string `json:"artifactKind"`
	ArtifactSHA256        string `json:"artifactSHA256"`
	CertificateIdentity   string `json:"certificateIdentity"`
	CertificateOIDCIssuer string `json:"certificateOIDCIssuer"`
}

func main() {
	if len(os.Args) > 1 && os.Args[1] == "verify" {
		if err := runVerifyCommand(context.Background(), "cosign", os.Args[2:]); err != nil {
			fatal(err)
		}
		return
	}
	opts := options{}
	flag.StringVar(&opts.bundle, "bundle", "", "rendered storage API manifest bundle")
	flag.StringVar(&opts.digest, "digest", "", "required sha256:<hex> digest pin")
	flag.StringVar(&opts.attestationPath, "install-attestation", "", "signed canonical install attestation envelope")
	flag.StringVar(&opts.trustPolicyPath, "trust-policy", "", "fixed external trust policy")
	flag.StringVar(&opts.trustPolicyDigest, "trust-policy-digest", "", "required sha256:<hex> digest pin for the fixed trust policy")
	flag.StringVar(&opts.evidencePath, "evidence", "", "external path for sealed JSON evidence")
	flag.StringVar(&opts.catalogPath, "catalog-entry", "", "external path for exact-version catalog entry")
	flag.StringVar(&opts.sealCommand, "seal-command", "", "absolute external evidence sealing executable")
	flag.StringVar(&opts.revokeCommand, "revoke-command", "", "absolute external credential revocation executable")
	flag.StringVar(&opts.revocationReadbackCommand,
		"revocation-readback-command",
		"",
		"absolute external executable returning a signed revocation receipt")
	flag.StringVar(&opts.kubectl, "kubectl", "kubectl", "kubectl executable")
	flag.StringVar(&opts.cosign, "cosign", "cosign", "cosign executable")
	flag.Parse()
	if err := (installer{exec: osExecutor{}, now: time.Now}).run(context.Background(), opts); err != nil {
		fatal(err)
	}
}

func runVerifyCommand(ctx context.Context, cosign string, args []string) error {
	executor := osExecutor{}
	flags := flag.NewFlagSet("storage-trusted-install verify", flag.ContinueOnError)
	flags.SetOutput(io.Discard)
	var artifactKind, artifactPath, digest, signatureBundle, identity, issuer, attestationOut string
	flags.StringVar(&artifactKind, "artifact-kind", "", "canonical artifact kind")
	flags.StringVar(&artifactPath, "artifact", "", "canonical artifact")
	flags.StringVar(&digest, "digest", "", "exact artifact SHA-256 pin")
	flags.StringVar(&signatureBundle, "signature-bundle", "", "detached Sigstore bundle for install-bundle")
	flags.StringVar(&identity, "certificate-identity", "", "exact certificate identity")
	flags.StringVar(&issuer, "certificate-oidc-issuer", "", "exact certificate OIDC issuer")
	flags.StringVar(&attestationOut, "attestation-out", "", "exact verification attestation output")
	if err := flags.Parse(args); err != nil || flags.NArg() != 0 {
		return errors.New("invalid storage-trusted-install verify arguments")
	}
	for name, value := range map[string]string{
		"artifact-kind":           artifactKind,
		"artifact":                artifactPath,
		"digest":                  digest,
		"certificate-identity":    identity,
		"certificate-oidc-issuer": issuer,
		"attestation-out":         attestationOut,
	} {
		if strings.TrimSpace(value) == "" {
			return fmt.Errorf("%s is required", name)
		}
	}
	if !validDigest(digest) || !filepath.IsAbs(attestationOut) {
		return errors.New("verify requires a sha256 digest pin and absolute attestation output")
	}
	artifact, err := os.ReadFile(artifactPath)
	if err != nil {
		return err
	}
	if sha256String(artifact) != digest {
		return errors.New("verify artifact digest mismatch")
	}
	verifyPayload := artifact
	var verifyPath string
	switch artifactKind {
	case "install-bundle":
		if strings.TrimSpace(signatureBundle) == "" {
			return errors.New("signature-bundle is required for install-bundle")
		}
		verifyPath = "-"
	case "install-evidence", "version-catalog":
		if signatureBundle != "" {
			return errors.New("external signature-bundle is forbidden for signed envelopes")
		}
		var envelope signedEnvelope
		if err := decodeStrictJSON(artifact, &envelope); err != nil {
			return fmt.Errorf("parse signed %s envelope: %w", artifactKind, err)
		}
		if envelope.SchemaVersion != 2 || envelope.ArtifactType != artifactKind {
			return errors.New("signed envelope schema version or artifact type is invalid")
		}
		verifyPayload, err = base64.StdEncoding.DecodeString(envelope.PayloadBase64)
		if err != nil {
			return fmt.Errorf("decode signed payload: %w", err)
		}
		if len(envelope.SigstoreBundle) == 0 || string(envelope.SigstoreBundle) == "null" {
			return errors.New("signed payload has no Sigstore bundle")
		}
		temp, err := os.CreateTemp("", "storage-trusted-install-verify-*.json")
		if err != nil {
			return err
		}
		verifyPath = temp.Name()
		defer os.Remove(verifyPath)
		if err := temp.Chmod(0o600); err != nil {
			temp.Close()
			return err
		}
		if _, err := temp.Write(envelope.SigstoreBundle); err != nil {
			temp.Close()
			return err
		}
		if err := temp.Close(); err != nil {
			return err
		}
		signatureBundle = verifyPath
		verifyPath = "-"
	default:
		return fmt.Errorf("unsupported artifact kind %q", artifactKind)
	}
	stdin := []byte(nil)
	if verifyPath == "-" {
		stdin = verifyPayload
	}
	if _,
		err := executor.Run(ctx,
		stdin,
		cosign,
		"verify-blob",
		"--bundle",
		signatureBundle,
		"--certificate-identity",
		identity,
		"--certificate-oidc-issuer",
		issuer,
		verifyPath); err != nil {
		return fmt.Errorf("cosign verify canonical %s: %w", artifactKind, err)
	}
	attestation := verificationAttestation{
		SchemaVersion:         1,
		VerificationMethod:    "cosign-verify-blob",
		ArtifactKind:          artifactKind,
		ArtifactSHA256:        digest,
		CertificateIdentity:   identity,
		CertificateOIDCIssuer: issuer,
	}
	data, err := json.Marshal(attestation)
	if err != nil {
		return err
	}
	return os.WriteFile(attestationOut, append(data, '\n'), 0o600)
}

func fatal(err error) {
	fmt.Fprintln(os.Stderr, err)
	os.Exit(1)
}

func (i installer) run(ctx context.Context, opts options) (runErr error) {
	if err := validateOptions(opts); err != nil {
		return err
	}
	bundle, err := os.ReadFile(opts.bundle)
	if err != nil {
		return err
	}
	actualDigest := sha256String(bundle)
	policyData, err := os.ReadFile(opts.trustPolicyPath)
	if err != nil {
		return fmt.Errorf("read fixed trust policy: %w", err)
	}
	if sha256String(policyData) != opts.trustPolicyDigest {
		return errors.New("fixed trust policy digest mismatch")
	}
	var policy trustPolicy
	if err := decodeStrictJSON(policyData, &policy); err != nil {
		return fmt.Errorf("parse fixed trust policy: %w", err)
	}
	if err := validateTrustPolicy(policy); err != nil {
		return err
	}
	var attestationEnvelope signedEnvelope
	if err := readStrictJSON(opts.attestationPath, &attestationEnvelope); err != nil {
		return fmt.Errorf("read signed install attestation: %w", err)
	}
	var attestation installAttestation
	if err := i.verifyEnvelope(ctx, opts, attestationEnvelope, policy.ReleaseSigner, &attestation); err != nil {
		return fmt.Errorf("install attestation: %w", err)
	}
	ev := evidence{
		SchemaVersion: 2, Outcome: "failed", BundleSHA256: actualDigest,
		CredentialIssued: attestation.IssuedAt, CredentialExpires: attestation.ExpiresAt,
		InstallAttestation: &attestationEnvelope, VersionCatalog: attestation.VersionCatalog,
		TrustPolicySHA256:            opts.trustPolicyDigest,
		RuntimeIdentities:            append([]runtimeIdentity(nil), policy.RuntimeIdentities...),
		ForbiddenAuthorizationMatrix: append([]authorizationCheck(nil), policy.ForbiddenAuthorizationMatrix...),
		PreInventory:                 map[string]json.RawMessage{}, PostInventory: map[string]json.RawMessage{}, Readbacks: map[string]json.RawMessage{},
		RollbackInventory: map[string]json.RawMessage{}, Authorization: map[string]string{},
	}
	defer func() {
		if runErr == nil {
			ev.Outcome = "succeeded"
		} else {
			ev.Error = runErr.Error()
		}
		if err := i.writeFinalEvidence(ctx, opts, policy, ev); err != nil {
			runErr = errors.Join(runErr, fmt.Errorf("write evidence: %w", err))
		}
	}()
	var parsedContract contract
	var objects []object
	preBodies := map[string]json.RawMessage{}
	applied := false
	rollback := func() error {
		ev.RollbackAttempted = true
		var rollbackErr error
		for _, desired := range objects {
			if previous, exists := preBodies[desired.key()]; exists {
				var previousBody map[string]any
				if err := json.Unmarshal(previous, &previousBody); err != nil {
					rollbackErr = errors.Join(rollbackErr, err)
					continue
				}
				restoreBody, err := json.Marshal(canonicalBody(previousBody))
				if err != nil {
					rollbackErr = errors.Join(rollbackErr, err)
					continue
				}
				_,
					err = i.exec.Run(ctx,
					restoreBody,
					opts.kubectl,
					"apply",
					"--server-side",
					"--field-manager=gpustack-storage-trusted-installer-rollback",
					"-f",
					"-")
				rollbackErr = errors.Join(rollbackErr, err)
				continue
			}
			args := []string{"delete", desired.Permit.kubectlResource(), desired.Name, "--ignore-not-found=true"}
			if desired.Namespace != "" {
				args = append(args, "--namespace", desired.Namespace)
			}
			_, err := i.exec.Run(ctx, nil, opts.kubectl, args...)
			rollbackErr = errors.Join(rollbackErr, err)
		}
		for _, permitted := range parsedContract.PermittedGVRs {
			raw, err := i.inventory(ctx, opts, permitted)
			if err != nil {
				rollbackErr = errors.Join(rollbackErr, fmt.Errorf("rollback inventory %s: %w", permitted.gvr(), err))
				continue
			}
			ev.RollbackInventory[permitted.gvr()] = raw
			before := inventoryBodies(permitted, ev.PreInventory[permitted.gvr()])
			after := inventoryBodies(permitted, raw)
			if !sameKeys(before, after) {
				rollbackErr = errors.Join(rollbackErr, fmt.Errorf("rollback left a different object inventory for %s", permitted.gvr()))
				continue
			}
			for key, previous := range before {
				if !sameCanonicalJSON(previous, after[key]) {
					rollbackErr = errors.Join(rollbackErr, fmt.Errorf("rollback body mismatch for %s", key))
				}
			}
		}
		return rollbackErr
	}
	defer func() {
		// Restore the pre-install object set while the install identity is still
		// valid. Revocation is deliberately last and always gets a readback.
		if runErr != nil && applied {
			runErr = errors.Join(runErr, rollback())
		}
		revokeRequest, _ := json.Marshal(map[string]string{
			"credentialIDHash": attestation.CredentialIDHash,
			"nonce":            attestation.Nonce,
			"operationID":      attestation.OperationID,
		})
		var adapterErr error
		if _, err := i.exec.Run(ctx, revokeRequest, opts.revokeCommand); err != nil {
			adapterErr = fmt.Errorf("revoke external credential adapter: %w", err)
			ev.RevocationAdapterError = adapterErr.Error()
		}
		output, err := i.exec.Run(ctx, revokeRequest, opts.revocationReadbackCommand)
		if err != nil {
			runErr = errors.Join(runErr, adapterErr, fmt.Errorf("credential revocation readback: %w", err))
			return
		}
		var envelope signedEnvelope
		if err := decodeStrictJSON(output, &envelope); err != nil {
			runErr = errors.Join(runErr, fmt.Errorf("decode signed revocation receipt: %w", err))
			return
		}
		var receipt revocationReceipt
		if err := i.verifyEnvelope(ctx, opts, envelope, policy.RevocationSigner, &receipt); err != nil {
			runErr = errors.Join(runErr, fmt.Errorf("verify revocation receipt: %w", err))
			return
		}
		if err := validateRevocationReceipt(i.now().UTC(), receipt, policy, attestation, sha256String(revokeRequest)); err != nil {
			runErr = errors.Join(runErr, adapterErr, err)
			return
		}
		ev.RevocationReceipt = &envelope
	}()
	if _, _, err := validateAttestation(i.now().UTC(), policy, attestation, actualDigest, opts.trustPolicyDigest); err != nil {
		return err
	}
	if opts.digest != actualDigest {
		return fmt.Errorf("bundle digest mismatch: got %s", actualDigest)
	}
	kubeTarget, err := i.verifyKubeTarget(ctx, opts, attestation.KubeSystemNamespaceUID)
	if err != nil {
		return err
	}
	ev.KubeTargetReadback = kubeTarget
	if err := writeUntrustedEvidenceMarker(opts.evidencePath, "install has not reached a sealed terminal outcome"); err != nil {
		return fmt.Errorf("initialize evidence: %w", err)
	}
	parsedContract, objects, err = parseBundle(bundle)
	if err != nil {
		return err
	}
	if err := requireExplicitKubernetesDefaults(objects); err != nil {
		return err
	}
	if err := i.verifyAuthorization(ctx, opts, parsedContract, objects, &ev); err != nil {
		return err
	}

	for _, permitted := range parsedContract.PermittedGVRs {
		raw, err := i.inventory(ctx, opts, permitted)
		if err != nil {
			return fmt.Errorf("complete pre-inventory %s: %w", permitted.gvr(), err)
		}
		ev.PreInventory[permitted.gvr()] = raw
		for key, body := range inventoryBodies(permitted, raw) {
			preBodies[key] = body
		}
	}
	if err := i.verifyRuntimeAuthorization(ctx, opts, policy, "pre-install", &ev); err != nil {
		return err
	}
	if err := rejectRuntimeClusterAdmin(ev.PreInventory, objects, policy.RuntimeIdentities); err != nil {
		return err
	}

	if _,
		err := i.exec.Run(ctx,
		bundle,
		opts.kubectl,
		"apply",
		"--server-side",
		"--field-manager=gpustack-storage-trusted-installer",
		"-f",
		"-"); err != nil {
		applied = true // kubectl apply can partially succeed before returning an error.
		return fmt.Errorf("apply verified bundle: %w", err)
	}
	applied = true

	postBodies := map[string]json.RawMessage{}
	for _, permitted := range parsedContract.PermittedGVRs {
		raw, err := i.inventory(ctx, opts, permitted)
		if err != nil {
			return fmt.Errorf("complete post-inventory %s: %w", permitted.gvr(), err)
		}
		ev.PostInventory[permitted.gvr()] = raw
		for key, body := range inventoryBodies(permitted, raw) {
			postBodies[key] = body
		}
	}
	if err := validateInventoryDelta(preBodies, postBodies, objects); err != nil {
		return err
	}
	if err := i.verifyRuntimeAuthorization(ctx, opts, policy, "post-install", &ev); err != nil {
		return err
	}
	if err := rejectRuntimeClusterAdmin(ev.PostInventory, nil, policy.RuntimeIdentities); err != nil {
		return err
	}
	for _, desired := range objects {
		raw, err := i.readObject(ctx, opts, desired)
		if err != nil {
			return fmt.Errorf("direct installed object readback %s: %w", desired.key(), err)
		}
		var installed map[string]any
		if err := json.Unmarshal(raw, &installed); err != nil {
			return err
		}
		listed, exists := postBodies[desired.key()]
		if !exists || !sameCanonicalJSON(listed, raw) {
			return fmt.Errorf("direct readback does not match complete post-inventory: %s", desired.key())
		}
		if !installedBodyMatchesSigned(desired.Body, installed) {
			return fmt.Errorf("installed body mismatch: %s", desired.key())
		}
		ev.Readbacks[desired.key()] = raw
	}
	return nil
}

func requireExplicitKubernetesDefaults(objects []object) error {
	for _, item := range objects {
		switch item.Permit.APIVersion + "/" + item.Permit.Kind {
		case "apiextensions.k8s.io/v1/CustomResourceDefinition":
			spec, _ := item.Body["spec"].(map[string]any)
			conversion, _ := spec["conversion"].(map[string]any)
			strategy, _ := conversion["strategy"].(string)
			if strategy != "None" && strategy != "Webhook" {
				return fmt.Errorf("signed CRD %s must explicitly materialize spec.conversion.strategy", item.Name)
			}
			preserveUnknownFields, exists := spec["preserveUnknownFields"].(bool)
			if !exists || preserveUnknownFields {
				return fmt.Errorf("signed CRD %s must explicitly materialize spec.preserveUnknownFields=false", item.Name)
			}
			names, _ := spec["names"].(map[string]any)
			singular, _ := names["singular"].(string)
			listKind, _ := names["listKind"].(string)
			if singular == "" || listKind == "" {
				return fmt.Errorf("signed CRD %s must explicitly materialize spec.names singular and listKind", item.Name)
			}
		case "apiregistration.k8s.io/v1/APIService":
			spec, _ := item.Body["spec"].(map[string]any)
			insecure, exists := spec["insecureSkipTLSVerify"].(bool)
			if !exists || insecure {
				return fmt.Errorf("signed APIService %s must explicitly materialize insecureSkipTLSVerify=false", item.Name)
			}
		case "admissionregistration.k8s.io/v1/ValidatingWebhookConfiguration":
			webhooks, _ := item.Body["webhooks"].([]any)
			for _, raw := range webhooks {
				webhook, _ := raw.(map[string]any)
				if _, ok := webhook["namespaceSelector"].(map[string]any); !ok {
					return fmt.Errorf("signed webhook %s must explicitly materialize namespaceSelector and objectSelector", item.Name)
				}
				if _, ok := webhook["objectSelector"].(map[string]any); !ok {
					return fmt.Errorf("signed webhook %s must explicitly materialize namespaceSelector and objectSelector", item.Name)
				}
			}
		case "v1/Service":
			if err := requireExplicitServiceDefaults(item); err != nil {
				return err
			}
		case "apps/v1/Deployment", "apps/v1/DaemonSet":
			if err := requireExplicitWorkloadDefaults(item); err != nil {
				return err
			}
		}
	}
	return nil
}

func requireExplicitServiceDefaults(item object) error {
	spec, _ := item.Body["spec"].(map[string]any)
	for key, expected := range map[string]string{
		"type": "ClusterIP", "sessionAffinity": "None", "ipFamilyPolicy": "SingleStack", "internalTrafficPolicy": "Cluster",
	} {
		if spec[key] != expected {
			return fmt.Errorf("signed Service %s must explicitly materialize spec.%s=%s", item.Name, key, expected)
		}
	}
	for _, key := range []string{"clusterIP", "clusterIPs", "ipFamilies"} {
		if _, exists := spec[key]; exists {
			return fmt.Errorf("signed Service %s must omit API-server allocated spec.%s", item.Name, key)
		}
	}
	ports, _ := spec["ports"].([]any)
	if len(ports) == 0 {
		return fmt.Errorf("signed Service %s must contain an explicit port", item.Name)
	}
	for _, raw := range ports {
		port, _ := raw.(map[string]any)
		if port["protocol"] != "TCP" {
			return fmt.Errorf("signed Service %s must explicitly materialize port protocol TCP", item.Name)
		}
		if _, exists := port["targetPort"]; !exists {
			return fmt.Errorf("signed Service %s must explicitly materialize every targetPort", item.Name)
		}
	}
	return nil
}

func requireExplicitWorkloadDefaults(item object) error {
	spec, _ := item.Body["spec"].(map[string]any)
	if item.Permit.Kind == "Deployment" {
		if _, exists := spec["replicas"]; !exists {
			return fmt.Errorf("signed Deployment %s must explicitly materialize spec.replicas", item.Name)
		}
		if fmt.Sprint(spec["revisionHistoryLimit"]) != "10" || fmt.Sprint(spec["progressDeadlineSeconds"]) != "600" {
			return fmt.Errorf("signed Deployment %s must explicitly materialize revisionHistoryLimit=10 and progressDeadlineSeconds=600", item.Name)
		}
		strategy, _ := spec["strategy"].(map[string]any)
		rolling, _ := strategy["rollingUpdate"].(map[string]any)
		if strategy["type"] != "RollingUpdate" || fmt.Sprint(rolling["maxUnavailable"]) != "25%" || fmt.Sprint(rolling["maxSurge"]) != "25%" {
			return fmt.Errorf("signed Deployment %s must explicitly materialize the RollingUpdate 25%%/25%% strategy", item.Name)
		}
	} else {
		if fmt.Sprint(spec["revisionHistoryLimit"]) != "10" {
			return fmt.Errorf("signed DaemonSet %s must explicitly materialize revisionHistoryLimit=10", item.Name)
		}
		strategy, _ := spec["updateStrategy"].(map[string]any)
		rolling, _ := strategy["rollingUpdate"].(map[string]any)
		if strategy["type"] != "RollingUpdate" || fmt.Sprint(rolling["maxUnavailable"]) != "1" || fmt.Sprint(rolling["maxSurge"]) != "0" {
			return fmt.Errorf("signed DaemonSet %s must explicitly materialize the RollingUpdate 1/0 strategy", item.Name)
		}
	}
	template, _ := spec["template"].(map[string]any)
	templateMetadata, _ := template["metadata"].(map[string]any)
	if creationTimestamp, exists := templateMetadata["creationTimestamp"]; !exists || creationTimestamp != nil {
		return fmt.Errorf("signed %s %s must explicitly materialize pod-template creationTimestamp=null", item.Permit.Kind, item.Name)
	}
	podSpec, _ := template["spec"].(map[string]any)
	if podSpec["dnsPolicy"] != "ClusterFirst" || podSpec["restartPolicy"] != "Always" || podSpec["schedulerName"] != "default-scheduler" {
		return fmt.Errorf("signed %s %s must explicitly materialize Pod DNS, restart, and scheduler defaults", item.Permit.Kind, item.Name)
	}
	if _, ok := podSpec["securityContext"].(map[string]any); !ok {
		return fmt.Errorf("signed %s %s must explicitly materialize pod securityContext", item.Permit.Kind, item.Name)
	}
	if _, exists := podSpec["terminationGracePeriodSeconds"]; !exists {
		return fmt.Errorf("signed %s %s must explicitly materialize terminationGracePeriodSeconds", item.Permit.Kind, item.Name)
	}
	serviceAccountName, _ := podSpec["serviceAccountName"].(string)
	if serviceAccountName == "" || podSpec["serviceAccount"] != serviceAccountName {
		return fmt.Errorf("signed %s %s must explicitly materialize matching serviceAccountName and serviceAccount", item.Permit.Kind, item.Name)
	}
	containers, _ := podSpec["containers"].([]any)
	if len(containers) == 0 {
		return fmt.Errorf("signed %s %s must contain a container", item.Permit.Kind, item.Name)
	}
	for _, raw := range containers {
		container, _ := raw.(map[string]any)
		pullPolicy, _ := container["imagePullPolicy"].(string)
		if pullPolicy != "Always" && pullPolicy != "Never" && pullPolicy != "IfNotPresent" {
			return fmt.Errorf("signed %s %s must explicitly materialize a valid container imagePullPolicy", item.Permit.Kind, item.Name)
		}
		if container["terminationMessagePath"] != "/dev/termination-log" || container["terminationMessagePolicy"] != "File" {
			return fmt.Errorf("signed %s %s must explicitly materialize container image-pull and termination-message defaults", item.Permit.Kind, item.Name)
		}
		if _, ok := container["resources"].(map[string]any); !ok {
			return fmt.Errorf("signed %s %s must explicitly materialize container resources", item.Permit.Kind, item.Name)
		}
		env, _ := container["env"].([]any)
		for _, rawEnv := range env {
			envVar, _ := rawEnv.(map[string]any)
			valueFrom, _ := envVar["valueFrom"].(map[string]any)
			fieldRef, isFieldRef := valueFrom["fieldRef"].(map[string]any)
			if isFieldRef && fieldRef["apiVersion"] != "v1" {
				return fmt.Errorf("signed %s %s must explicitly materialize fieldRef apiVersion=v1", item.Permit.Kind, item.Name)
			}
		}
		ports, _ := container["ports"].([]any)
		for _, rawPort := range ports {
			port, _ := rawPort.(map[string]any)
			if port["protocol"] != "TCP" {
				return fmt.Errorf("signed %s %s must explicitly materialize container port protocol TCP", item.Permit.Kind, item.Name)
			}
		}
	}
	volumes, _ := podSpec["volumes"].([]any)
	for _, raw := range volumes {
		volume, _ := raw.(map[string]any)
		secret, isSecret := volume["secret"].(map[string]any)
		if isSecret && fmt.Sprint(secret["defaultMode"]) != "420" {
			return fmt.Errorf("signed %s %s must explicitly materialize secret volume defaultMode=420", item.Permit.Kind, item.Name)
		}
	}
	return nil
}

func validateOptions(opts options) error {
	for name, value := range map[string]string{
		"bundle": opts.bundle, "digest": opts.digest, "install-attestation": opts.attestationPath,
		"trust-policy": opts.trustPolicyPath, "trust-policy-digest": opts.trustPolicyDigest,
		"evidence": opts.evidencePath, "catalog-entry": opts.catalogPath,
		"seal-command": opts.sealCommand, "revoke-command": opts.revokeCommand,
		"revocation-readback-command": opts.revocationReadbackCommand,
	} {
		if strings.TrimSpace(value) == "" {
			return fmt.Errorf("%s is required", name)
		}
	}
	for name, path := range map[string]string{
		"trust-policy": opts.trustPolicyPath, "install-attestation": opts.attestationPath,
		"evidence": opts.evidencePath, "catalog-entry": opts.catalogPath,
		"seal-command": opts.sealCommand, "revoke-command": opts.revokeCommand,
		"revocation-readback-command": opts.revocationReadbackCommand,
	} {
		if !filepath.IsAbs(path) {
			return fmt.Errorf("%s must be an external absolute path", name)
		}
	}
	if !validDigest(opts.digest) || !validDigest(opts.trustPolicyDigest) {
		return errors.New("bundle and trust policy digests must be sha256:<64 lowercase hex> pins")
	}
	return nil
}

func parseBundle(data []byte) (contract, []object, error) {
	var contractLines []string
	for _, line := range strings.Split(string(data), "\n") {
		if strings.HasPrefix(line, contractPrefix) {
			contractLines = append(contractLines, line)
		}
	}
	if len(contractLines) != 1 {
		return contract{}, nil, errors.New("signed bundle must contain exactly one trusted-install-v1 contract header")
	}
	encoded := strings.TrimSpace(strings.TrimPrefix(contractLines[0], contractPrefix))
	decoded, err := base64.StdEncoding.DecodeString(encoded)
	if err != nil {
		return contract{}, nil, fmt.Errorf("decode install contract: %w", err)
	}
	var parsed contract
	if err := json.Unmarshal(decoded, &parsed); err != nil {
		return contract{}, nil, fmt.Errorf("parse install contract: %w", err)
	}
	if parsed.SchemaVersion != 1 || len(parsed.PermittedGVRs) == 0 {
		return contract{}, nil, errors.New("unsupported or empty install contract")
	}
	permits := map[string]permit{}
	gvrs := map[string]struct{}{}
	for _, item := range parsed.PermittedGVRs {
		if item.Scope != "Cluster" && item.Scope != "Namespaced" {
			return contract{}, nil, fmt.Errorf("invalid scope for %s", item.key())
		}
		if _, exists := permits[item.key()]; exists {
			return contract{}, nil, fmt.Errorf("duplicate kind permit %s", item.key())
		}
		if _, exists := gvrs[item.gvr()]; exists {
			return contract{}, nil, fmt.Errorf("duplicate GVR permit %s", item.gvr())
		}
		permits[item.key()] = item
		gvrs[item.gvr()] = struct{}{}
	}
	if len(permits) != len(requiredStoragePermits) {
		return contract{}, nil, errors.New("signed bundle does not declare the exact permitted GVR set")
	}
	for _, required := range requiredStoragePermits {
		if actual, exists := permits[required.key()]; !exists || actual != required {
			return contract{}, nil, errors.New("signed bundle does not declare the exact permitted GVR set")
		}
	}

	decoder := kyaml.NewYAMLOrJSONDecoder(bytes.NewReader(data), 64*1024)
	var objects []object
	seen := map[string]struct{}{}
	for {
		var body map[string]any
		if err := decoder.Decode(&body); errors.Is(err, io.EOF) {
			break
		} else if err != nil {
			return contract{}, nil, fmt.Errorf("decode manifest: %w", err)
		}
		if len(body) == 0 {
			continue
		}
		apiVersion, _ := body["apiVersion"].(string)
		kind, _ := body["kind"].(string)
		permitted, exists := permits[apiVersion+"/"+kind]
		if !exists {
			return contract{}, nil, fmt.Errorf("manifest kind is outside permitted GVRs: %s/%s", apiVersion, kind)
		}
		metadata, _ := body["metadata"].(map[string]any)
		name, _ := metadata["name"].(string)
		namespace, _ := metadata["namespace"].(string)
		if name == "" || (permitted.Scope == "Namespaced") != (namespace != "") {
			return contract{}, nil, fmt.Errorf("invalid identity or scope for %s/%s", apiVersion, kind)
		}
		lowerName := strings.ToLower(name)
		if kind == "Job" || kind == "Secret" || strings.Contains(lowerName, "bootstrap") || strings.Contains(lowerName, "installer") {
			return contract{}, nil, fmt.Errorf("in-cluster bootstrap object is prohibited: %s/%s", kind, name)
		}
		if kind == "ClusterRoleBinding" {
			roleRef, _ := body["roleRef"].(map[string]any)
			if roleRef["name"] == "cluster-admin" {
				return contract{}, nil, fmt.Errorf("runtime cluster-admin binding is prohibited: %s", name)
			}
		}
		if containsKey(body, "serviceAccountToken") {
			return contract{}, nil, fmt.Errorf("projected service-account token is prohibited in external bundle: %s/%s", kind, name)
		}
		entry := object{Permit: permitted, Namespace: namespace, Name: name, Body: body}
		if _, exists := seen[entry.key()]; exists {
			return contract{}, nil, fmt.Errorf("duplicate manifest object %s", entry.key())
		}
		seen[entry.key()] = struct{}{}
		objects = append(objects, entry)
	}
	if len(objects) == 0 {
		return contract{}, nil, errors.New("verified bundle has no objects")
	}
	return parsed, objects, nil
}

func containsKey(value any, wanted string) bool {
	switch typed := value.(type) {
	case map[string]any:
		for key, child := range typed {
			if key == wanted || containsKey(child, wanted) {
				return true
			}
		}
	case []any:
		for _, child := range typed {
			if containsKey(child, wanted) {
				return true
			}
		}
	}
	return false
}

func (i installer) verifyKubeTarget(ctx context.Context, opts options, expectedUID string) (json.RawMessage, error) {
	output, err := i.exec.Run(ctx, nil, opts.kubectl, "get", "namespace", "kube-system", "-o", "json")
	if err != nil {
		return nil, fmt.Errorf("read kube-system identity: %w", err)
	}
	var namespace struct {
		APIVersion string `json:"apiVersion"`
		Kind       string `json:"kind"`
		Metadata   struct {
			Name string `json:"name"`
			UID  string `json:"uid"`
		} `json:"metadata"`
	}
	if err := json.Unmarshal(output, &namespace); err != nil {
		return nil, fmt.Errorf("decode kube-system identity: %w", err)
	}
	if namespace.APIVersion != "v1" ||
		namespace.Kind != "Namespace" ||
		namespace.Metadata.Name != "kube-system" ||
		namespace.Metadata.UID != expectedUID {
		return nil, errors.New("actual kube-system UID does not match signed Backend cluster identity")
	}
	var body map[string]any
	if err := json.Unmarshal(output, &body); err != nil {
		return nil, err
	}
	return json.Marshal(body)
}

func (i installer) inventory(ctx context.Context, opts options, p permit) (json.RawMessage, error) {
	output, err := i.exec.Run(ctx, nil, opts.kubectl, "get", p.kubectlResource(), "--all-namespaces", "--chunk-size=0", "-o", "json")
	if err != nil {
		return nil, err
	}
	var list struct {
		APIVersion string            `json:"apiVersion"`
		Kind       string            `json:"kind"`
		Metadata   map[string]string `json:"metadata"`
		Items      []json.RawMessage `json:"items"`
	}
	if err := json.Unmarshal(output, &list); err != nil {
		return nil, fmt.Errorf("decode inventory: %w", err)
	}
	if list.APIVersion == "" || list.Kind != "List" || list.Metadata["continue"] != "" {
		return nil, errors.New("inventory response is paginated or invalid")
	}
	seen := map[string]struct{}{}
	for _, raw := range list.Items {
		var item map[string]any
		if err := json.Unmarshal(raw, &item); err != nil {
			return nil, fmt.Errorf("decode inventory item: %w", err)
		}
		metadata, _ := item["metadata"].(map[string]any)
		name, _ := metadata["name"].(string)
		namespace, _ := metadata["namespace"].(string)
		if item["apiVersion"] != p.APIVersion || item["kind"] != p.Kind || name == "" || (p.Scope == "Namespaced") != (namespace != "") {
			return nil, fmt.Errorf("inventory contains an invalid or wrong-GVR item for %s", p.gvr())
		}
		key := (object{Permit: p, Namespace: namespace, Name: name}).key()
		if _, exists := seen[key]; exists {
			return nil, fmt.Errorf("inventory contains duplicate identity %s", key)
		}
		seen[key] = struct{}{}
	}
	var complete map[string]any
	if err := json.Unmarshal(output, &complete); err != nil {
		return nil, fmt.Errorf("decode complete inventory: %w", err)
	}
	if _, exists := complete["items"].([]any); !exists {
		return nil, errors.New("inventory response has no complete items array")
	}
	canonical, err := json.Marshal(complete)
	return canonical, err
}

func (i installer) readObject(ctx context.Context, opts options, item object) (json.RawMessage, error) {
	args := []string{"get", item.Permit.kubectlResource(), item.Name, "-o", "json"}
	if item.Namespace != "" {
		args = append(args, "--namespace", item.Namespace)
	}
	output, err := i.exec.Run(ctx, nil, opts.kubectl, args...)
	if err != nil {
		return nil, err
	}
	var body map[string]any
	if err := json.Unmarshal(output, &body); err != nil {
		return nil, fmt.Errorf("decode direct readback: %w", err)
	}
	return json.Marshal(body)
}

func (i installer) verifyAuthorization(ctx context.Context, opts options, parsed contract, objects []object, ev *evidence) error {
	type check struct {
		args []string
		want string
	}
	checks := map[string]check{}
	namespaces := map[string]map[string]struct{}{}
	for _, item := range objects {
		if item.Namespace == "" {
			continue
		}
		if namespaces[item.Permit.gvr()] == nil {
			namespaces[item.Permit.gvr()] = map[string]struct{}{}
		}
		namespaces[item.Permit.gvr()][item.Namespace] = struct{}{}
	}
	for _, permitted := range parsed.PermittedGVRs {
		resource := permitted.kubectlResource()
		listArgs := []string{"auth", "can-i", "list", resource}
		if permitted.Scope == "Namespaced" {
			listArgs = append(listArgs, "--all-namespaces")
		}
		checks[strings.Join(listArgs, " ")] = check{args: listArgs, want: "yes"}
		if permitted.Scope == "Cluster" {
			for _, verb := range []string{"get", "create", "patch", "delete"} {
				args := []string{"auth", "can-i", verb, resource}
				checks[strings.Join(args, " ")] = check{args: args, want: "yes"}
			}
			continue
		}
		for namespace := range namespaces[permitted.gvr()] {
			for _, verb := range []string{"get", "create", "patch", "delete"} {
				args := []string{"auth", "can-i", verb, resource, "--namespace", namespace}
				checks[strings.Join(args, " ")] = check{args: args, want: "yes"}
			}
		}
	}
	for _, args := range [][]string{
		{"auth", "can-i", "create", "secrets", "--all-namespaces"},
		{"auth", "can-i", "create", "jobs.batch", "--all-namespaces"},
		{"auth", "can-i", "create", "serviceaccounts/token", "--all-namespaces"},
		{"auth", "can-i", "create", "pods/exec", "--all-namespaces"},
		{"auth", "can-i", "impersonate", "users"},
		{"auth", "can-i", "impersonate", "groups"},
	} {
		checks[strings.Join(args, " ")] = check{args: args, want: "no"}
	}
	keys := make([]string, 0, len(checks))
	for key := range checks {
		keys = append(keys, key)
	}
	sort.Strings(keys)
	for _, key := range keys {
		check := checks[key]
		output, err := i.exec.Run(ctx, nil, opts.kubectl, check.args...)
		if err != nil {
			return fmt.Errorf("authorization readback %s: %w", key, err)
		}
		got := strings.TrimSpace(string(output))
		ev.Authorization[key] = got
		if got != check.want {
			return fmt.Errorf("authorization readback %s = %q, want %q", key, got, check.want)
		}
	}
	return nil
}

func (i installer) verifyRuntimeAuthorization(ctx context.Context, opts options, policy trustPolicy, stage string, ev *evidence) error {
	for _, identity := range policy.RuntimeIdentities {
		for _, forbidden := range policy.ForbiddenAuthorizationMatrix {
			args := []string{"auth", "can-i", forbidden.Verb, forbidden.Resource, "--as", identity.Username}
			switch forbidden.Namespace {
			case "$runtime":
				args = append(args, "--namespace", identity.Namespace)
			case "$cluster":
			default:
				return fmt.Errorf("unsupported authorization namespace sentinel %q", forbidden.Namespace)
			}
			output, err := i.exec.Run(ctx, nil, opts.kubectl, args...)
			key := stage + " runtime " + identity.Username + " " + strings.Join(args, " ")
			if err != nil {
				return fmt.Errorf("runtime authorization readback %s: %w", key, err)
			}
			got := strings.TrimSpace(string(output))
			ev.Authorization[key] = got
			if got != "no" {
				return fmt.Errorf("runtime authorization readback %s = %q, want no", key, got)
			}
		}
	}
	return nil
}

func rejectRuntimeClusterAdmin(inventories map[string]json.RawMessage, desired []object, identities []runtimeIdentity) error {
	clusterRoles := map[string]map[string]any{}
	roles := map[string]map[string]any{}
	bindings := []map[string]any{}
	collect := func(body map[string]any) {
		metadata, _ := body["metadata"].(map[string]any)
		name, _ := metadata["name"].(string)
		namespace, _ := metadata["namespace"].(string)
		switch body["apiVersion"].(string) + "/" + body["kind"].(string) {
		case "rbac.authorization.k8s.io/v1/ClusterRole":
			clusterRoles[name] = body
		case "rbac.authorization.k8s.io/v1/Role":
			roles[namespace+"\x00"+name] = body
		case "rbac.authorization.k8s.io/v1/ClusterRoleBinding", "rbac.authorization.k8s.io/v1/RoleBinding":
			bindings = append(bindings, body)
		}
	}
	for _, gvr := range []string{
		"rbac.authorization.k8s.io/v1/clusterroles",
		"rbac.authorization.k8s.io/v1/clusterrolebindings",
		"rbac.authorization.k8s.io/v1/roles",
		"rbac.authorization.k8s.io/v1/rolebindings",
	} {
		var list struct {
			Items []map[string]any `json:"items"`
		}
		_ = json.Unmarshal(inventories[gvr], &list)
		for _, body := range list.Items {
			collect(body)
		}
	}
	for _, item := range desired {
		collect(item.Body)
	}
	runtime := map[string]struct{}{}
	for _, identity := range identities {
		runtime[identity.Namespace+"\x00"+identity.Name] = struct{}{}
	}
	for _, binding := range bindings {
		metadata, _ := binding["metadata"].(map[string]any)
		bindingNamespace, _ := metadata["namespace"].(string)
		bound := false
		subjects, _ := binding["subjects"].([]any)
		for _, raw := range subjects {
			subject, _ := raw.(map[string]any)
			if subject["kind"] != "ServiceAccount" {
				continue
			}
			if _, exists := runtime[fmt.Sprint(subject["namespace"])+"\x00"+fmt.Sprint(subject["name"])]; exists {
				bound = true
			}
		}
		if !bound {
			continue
		}
		roleRef, _ := binding["roleRef"].(map[string]any)
		roleName := fmt.Sprint(roleRef["name"])
		roleKind := fmt.Sprint(roleRef["kind"])
		var role map[string]any
		var exists bool
		if roleKind == "ClusterRole" {
			role, exists = clusterRoles[roleName]
		} else if roleKind == "Role" && binding["kind"] == "RoleBinding" {
			role, exists = roles[bindingNamespace+"\x00"+roleName]
		}
		if roleName == "cluster-admin" || !exists || roleIsForbidden(role) {
			return fmt.Errorf("runtime service account is bound to missing, wildcard, aggregated, or cluster-admin-equivalent %s %q", roleKind, roleName)
		}
	}
	return nil
}

func roleIsForbidden(role map[string]any) bool {
	if _, aggregated := role["aggregationRule"]; aggregated {
		return true
	}
	rules, _ := role["rules"].([]any)
	for _, raw := range rules {
		rule, _ := raw.(map[string]any)
		verbs := stringSet(rule["verbs"])
		resources := stringSet(rule["resources"])
		apiGroups := stringSet(rule["apiGroups"])
		nonResourceURLs := stringSet(rule["nonResourceURLs"])
		if verbs["*"] || resources["*"] || apiGroups["*"] || nonResourceURLs["*"] {
			return true
		}
		for _, forbidden := range requiredForbiddenRuntimeChecks {
			resource, group := splitKubectlResource(forbidden.Resource)
			if verbs[forbidden.Verb] && resources[resource] && (group == "" || apiGroups[group]) {
				return true
			}
		}
	}
	return false
}

func stringSet(value any) map[string]bool {
	result := map[string]bool{}
	items, _ := value.([]any)
	for _, item := range items {
		if text, ok := item.(string); ok {
			result[text] = true
		}
	}
	return result
}

func splitKubectlResource(value string) (string, string) {
	if strings.Contains(value, "/") {
		return value, ""
	}
	parts := strings.SplitN(value, ".", 2)
	if len(parts) == 2 {
		return parts[0], parts[1]
	}
	return value, ""
}

func inventoryBodies(p permit, raw json.RawMessage) map[string]json.RawMessage {
	var list struct {
		Items []json.RawMessage `json:"items"`
	}
	_ = json.Unmarshal(raw, &list)
	result := map[string]json.RawMessage{}
	for _, item := range list.Items {
		var body map[string]any
		if json.Unmarshal(item, &body) != nil {
			continue
		}
		metadata, _ := body["metadata"].(map[string]any)
		name, _ := metadata["name"].(string)
		namespace, _ := metadata["namespace"].(string)
		result[(object{Permit: p, Namespace: namespace, Name: name}).key()] = item
	}
	return result
}

func validateInventoryDelta(pre, post map[string]json.RawMessage, desired []object) error {
	allowed := map[string]struct{}{}
	for _, item := range desired {
		allowed[item.key()] = struct{}{}
	}
	for key := range post {
		if _, existed := pre[key]; existed {
			continue
		}
		if _, expected := allowed[key]; !expected {
			return fmt.Errorf("unexpected object added in permitted GVR: %s", key)
		}
	}
	for key, before := range pre {
		if _, expected := allowed[key]; expected {
			continue
		}
		after, exists := post[key]
		if !exists {
			return fmt.Errorf("unrelated object removed from permitted GVR: %s", key)
		}
		if !sameCanonicalJSON(before, after) {
			return fmt.Errorf("unrelated object changed in permitted GVR: %s", key)
		}
	}
	return nil
}

func sameCanonicalJSON(left, right json.RawMessage) bool {
	var leftBody, rightBody map[string]any
	if json.Unmarshal(left, &leftBody) != nil || json.Unmarshal(right, &rightBody) != nil {
		return false
	}
	return reflect.DeepEqual(canonicalBody(leftBody), canonicalBody(rightBody))
}

func installedBodyMatchesSigned(desired, installed map[string]any) bool {
	desiredBody := canonicalBody(desired)
	installedBody := canonicalBody(installed)
	if desiredBody["apiVersion"] == "v1" && desiredBody["kind"] == "Service" {
		desiredSpec, desiredOK := desiredBody["spec"].(map[string]any)
		installedSpec, installedOK := installedBody["spec"].(map[string]any)
		if !desiredOK || !installedOK || !validSingleStackServiceAllocation(desiredSpec, installedSpec) {
			return false
		}
		for _, key := range []string{"clusterIP", "clusterIPs", "ipFamilies"} {
			delete(installedSpec, key)
		}
	}
	return reflect.DeepEqual(desiredBody, installedBody)
}

func validSingleStackServiceAllocation(desired, installed map[string]any) bool {
	for _, key := range []string{"clusterIP", "clusterIPs", "ipFamilies"} {
		if _, exists := desired[key]; exists {
			return false
		}
	}
	clusterIP, ok := installed["clusterIP"].(string)
	if !ok {
		return false
	}
	address, err := netip.ParseAddr(clusterIP)
	if err != nil || address.Is4In6() {
		return false
	}
	clusterIPs, ok := installed["clusterIPs"].([]any)
	if !ok || len(clusterIPs) != 1 || clusterIPs[0] != clusterIP {
		return false
	}
	ipFamilies, ok := installed["ipFamilies"].([]any)
	if !ok || len(ipFamilies) != 1 {
		return false
	}
	expectedFamily := "IPv6"
	if address.Is4() {
		expectedFamily = "IPv4"
	}
	return ipFamilies[0] == expectedFamily
}

func sameKeys(left, right map[string]json.RawMessage) bool {
	if len(left) != len(right) {
		return false
	}
	for key := range left {
		if _, exists := right[key]; !exists {
			return false
		}
	}
	return true
}

func canonicalBody(body map[string]any) map[string]any {
	// The normalization boundary is deliberately narrow. API-server metadata is
	// stripped and two non-pointer PodSpec booleans are materialized at their
	// serialized zero value below. All other spec, RBAC, pod security, volume,
	// and admission fields remain byte-semantically equal to the signed object.
	copyBody := deepCopy(body).(map[string]any)
	delete(copyBody, "status")
	if metadata, ok := copyBody["metadata"].(map[string]any); ok {
		for _, key := range []string{"creationTimestamp", "deletionTimestamp", "generation", "managedFields", "resourceVersion", "selfLink", "uid"} {
			delete(metadata, key)
		}
	}
	switch fmt.Sprint(copyBody["apiVersion"]) + "/" + fmt.Sprint(copyBody["kind"]) {
	case "apiextensions.k8s.io/v1/CustomResourceDefinition":
		if spec, ok := copyBody["spec"].(map[string]any); ok {
			if _, exists := spec["preserveUnknownFields"]; !exists {
				spec["preserveUnknownFields"] = false
			}
		}
	case "apiregistration.k8s.io/v1/APIService":
		if spec, ok := copyBody["spec"].(map[string]any); ok {
			if _, exists := spec["insecureSkipTLSVerify"]; !exists {
				spec["insecureSkipTLSVerify"] = false
			}
		}
	case "admissionregistration.k8s.io/v1/ValidatingWebhookConfiguration":
		webhooks, _ := copyBody["webhooks"].([]any)
		for _, raw := range webhooks {
			webhook, _ := raw.(map[string]any)
			for _, selector := range []string{"namespaceSelector", "objectSelector"} {
				if _, exists := webhook[selector]; !exists {
					webhook[selector] = map[string]any{}
				}
			}
		}
	case "apps/v1/Deployment", "apps/v1/DaemonSet":
		spec, _ := copyBody["spec"].(map[string]any)
		template, _ := spec["template"].(map[string]any)
		podSpec, _ := template["spec"].(map[string]any)
		// These non-pointer booleans are omitted by Kubernetes JSON readback
		// when false. Materialize only those exact zero values so true remains
		// observable and the rest of the signed PodSpec is still fully compared.
		for _, key := range []string{"hostNetwork", "hostPID"} {
			if _, exists := podSpec[key]; !exists {
				podSpec[key] = false
			}
		}
	}
	return copyBody
}

func deepCopy(value any) any {
	switch typed := value.(type) {
	case map[string]any:
		result := make(map[string]any, len(typed))
		for key, child := range typed {
			result[key] = deepCopy(child)
		}
		return result
	case []any:
		result := make([]any, len(typed))
		for index, child := range typed {
			result[index] = deepCopy(child)
		}
		return result
	default:
		return value
	}
}

type untrustedEvidenceMarker struct {
	SchemaVersion int    `json:"schemaVersion"`
	Outcome       string `json:"outcome"`
	Trusted       bool   `json:"trusted"`
	Error         string `json:"error"`
}

func writeUntrustedEvidenceMarker(path, reason string) error {
	data, err := json.MarshalIndent(untrustedEvidenceMarker{SchemaVersion: 2, Outcome: "failed", Trusted: false, Error: reason}, "", "  ")
	if err != nil {
		return err
	}
	data = append(data, '\n')
	return os.WriteFile(path, data, 0o600)
}

type catalogEntry struct {
	SchemaVersion  int            `json:"schemaVersion"`
	VersionCatalog versionCatalog `json:"versionCatalog"`
	BundleSHA256   string         `json:"bundleSHA256"`
	EvidenceSHA256 string         `json:"sealedEvidenceSHA256"`
	PermittedGVRs  []permit       `json:"permittedGVRs"`
}

func (i installer) writeFinalEvidence(ctx context.Context, opts options, policy trustPolicy, ev evidence) (resultErr error) {
	if ev.Outcome == "succeeded" {
		defer func() {
			if resultErr == nil {
				return
			}
			if err := os.Remove(opts.catalogPath); err != nil && !errors.Is(err, os.ErrNotExist) {
				resultErr = errors.Join(resultErr, fmt.Errorf("remove stale success catalog after finalization failure: %w", err))
			}
			if err := writeUntrustedEvidenceMarker(opts.evidencePath, "successful install evidence finalization failed"); err != nil {
				resultErr = errors.Join(resultErr, fmt.Errorf("write untrusted evidence marker after finalization failure: %w", err))
			}
		}()
	}
	if ev.Outcome == "succeeded" && (ev.InstallAttestation == nil || ev.RevocationReceipt == nil) {
		return errors.New("success evidence cannot be sealed without signed install and revocation artifacts")
	}
	if ev.Outcome != "succeeded" {
		if err := os.Remove(opts.catalogPath); err != nil && !errors.Is(err, os.ErrNotExist) {
			_ = writeUntrustedEvidenceMarker(opts.evidencePath, "failed to remove stale success catalog")
			return fmt.Errorf("remove stale success catalog: %w", err)
		}
	}
	payload, err := json.Marshal(ev)
	if err != nil {
		return err
	}
	bundle, err := i.exec.Run(ctx, payload, opts.sealCommand)
	if err != nil {
		_ = writeUntrustedEvidenceMarker(opts.evidencePath, "evidence sealing failed")
		return fmt.Errorf("seal evidence: %w", err)
	}
	if !json.Valid(bundle) {
		_ = writeUntrustedEvidenceMarker(opts.evidencePath, "evidence sealing returned invalid output")
		return errors.New("seal command did not return a Sigstore bundle JSON document")
	}
	envelope := signedEnvelope{
		SchemaVersion:  2,
		ArtifactType:   "install-evidence",
		PayloadBase64:  base64.StdEncoding.EncodeToString(payload),
		SigstoreBundle: json.RawMessage(bundle),
	}
	var verified evidence
	if err := i.verifyEnvelope(ctx, opts, envelope, policy.ReleaseSigner, &verified); err != nil {
		_ = writeUntrustedEvidenceMarker(opts.evidencePath, "sealed evidence verification failed")
		return fmt.Errorf("verify sealed evidence: %w", err)
	}
	sealed, err := json.MarshalIndent(envelope, "", "  ")
	if err != nil {
		return err
	}
	sealed = append(sealed, '\n')
	if err := os.WriteFile(opts.evidencePath, sealed, 0o600); err != nil {
		return err
	}
	if ev.Outcome != "succeeded" {
		return nil
	}
	entry := catalogEntry{
		SchemaVersion: 2, VersionCatalog: ev.VersionCatalog, BundleSHA256: ev.BundleSHA256,
		EvidenceSHA256: sha256String(sealed), PermittedGVRs: append([]permit(nil), requiredStoragePermits...),
	}
	catalogPayload, err := json.Marshal(entry)
	if err != nil {
		return err
	}
	catalogBundle, err := i.exec.Run(ctx, catalogPayload, opts.sealCommand)
	if err != nil {
		return fmt.Errorf("seal exact-version catalog: %w", err)
	}
	if !json.Valid(catalogBundle) {
		return errors.New("seal command did not return a catalog Sigstore bundle JSON document")
	}
	catalogEnvelope := signedEnvelope{
		SchemaVersion:  2,
		ArtifactType:   "version-catalog",
		PayloadBase64:  base64.StdEncoding.EncodeToString(catalogPayload),
		SigstoreBundle: json.RawMessage(catalogBundle),
	}
	var verifiedCatalog catalogEntry
	if err := i.verifyEnvelope(ctx, opts, catalogEnvelope, policy.ReleaseSigner, &verifiedCatalog); err != nil {
		return fmt.Errorf("verify sealed exact-version catalog: %w", err)
	}
	data, err := json.MarshalIndent(catalogEnvelope, "", "  ")
	if err != nil {
		return err
	}
	return os.WriteFile(opts.catalogPath, append(data, '\n'), 0o600)
}
