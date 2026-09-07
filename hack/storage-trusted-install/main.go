// Command storage-trusted-install applies the storage API bundle from an
// external, short-lived install plane. It never accepts or creates an
// in-cluster bootstrap credential.
package main

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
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
	bundle, digest, signatureBundle            string
	certificateIdentity, certificateOIDCIssuer string
	issuedAt, expiresAt                        time.Time
	evidencePath                               string
	revokeCommand, revocationReadbackCommand   string
	kubectl, cosign                            string
}

type permit struct {
	APIVersion string `json:"apiVersion"`
	Kind       string `json:"kind"`
	Resource   string `json:"resource"`
	Scope      string `json:"scope"`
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
		return nil, fmt.Errorf("%s: %w: %s", filepath.Base(name), err, strings.TrimSpace(string(output)))
	}
	return output, nil
}

type installer struct {
	exec commandExecutor
	now  func() time.Time
}

type evidence struct {
	SchemaVersion      int                        `json:"schemaVersion"`
	Status             string                     `json:"status"`
	BundleSHA256       string                     `json:"bundleSHA256"`
	CredentialIssued   string                     `json:"credentialIssuedAt"`
	CredentialExpires  string                     `json:"credentialExpiresAt"`
	SignatureVerified  bool                       `json:"signatureVerified"`
	PreInventory       map[string]json.RawMessage `json:"preInventory,omitempty"`
	PostInventory      map[string]json.RawMessage `json:"postInventory,omitempty"`
	Readbacks          map[string]json.RawMessage `json:"readbacks,omitempty"`
	Authorization      map[string]string          `json:"authorization,omitempty"`
	RollbackInventory  map[string]json.RawMessage `json:"rollbackInventory,omitempty"`
	CredentialRevoked  bool                       `json:"credentialRevoked"`
	RevocationReadback bool                       `json:"revocationReadback"`
	RollbackAttempted  bool                       `json:"rollbackAttempted"`
	Error              string                     `json:"error,omitempty"`
}

func main() {
	var rawIssued, rawExpires string
	opts := options{}
	flag.StringVar(&opts.bundle, "bundle", "", "rendered storage API manifest bundle")
	flag.StringVar(&opts.digest, "digest", "", "required sha256:<hex> digest pin")
	flag.StringVar(&opts.signatureBundle, "signature-bundle", "", "Sigstore bundle for cosign verify-blob")
	flag.StringVar(&opts.certificateIdentity, "certificate-identity", "", "exact signing certificate identity")
	flag.StringVar(&opts.certificateOIDCIssuer, "certificate-oidc-issuer", "", "exact signing certificate OIDC issuer")
	flag.StringVar(&rawIssued, "credential-issued-at", "", "external identity issue time (RFC3339)")
	flag.StringVar(&rawExpires, "credential-expires-at", "", "external identity expiry time (RFC3339; no more than 10m after issue)")
	flag.StringVar(&opts.evidencePath, "evidence", "", "external path for complete JSON evidence")
	flag.StringVar(&opts.revokeCommand, "revoke-command", "", "absolute external credential revocation executable")
	flag.StringVar(&opts.revocationReadbackCommand, "revocation-readback-command", "", "absolute external revocation readback executable")
	flag.StringVar(&opts.kubectl, "kubectl", "kubectl", "kubectl executable")
	flag.StringVar(&opts.cosign, "cosign", "cosign", "cosign executable")
	flag.Parse()
	var err error
	if opts.issuedAt, err = time.Parse(time.RFC3339, rawIssued); err != nil {
		fatal(fmt.Errorf("credential-issued-at: %w", err))
	}
	if opts.expiresAt, err = time.Parse(time.RFC3339, rawExpires); err != nil {
		fatal(fmt.Errorf("credential-expires-at: %w", err))
	}
	if err := (installer{exec: osExecutor{}, now: time.Now}).run(context.Background(), opts); err != nil {
		fatal(err)
	}
}

func fatal(err error) {
	fmt.Fprintln(os.Stderr, err)
	os.Exit(1)
}

func (i installer) run(ctx context.Context, opts options) (runErr error) {
	if err := validateOptions(i.now().UTC(), opts); err != nil {
		return err
	}
	ev := evidence{
		SchemaVersion: 1, Status: "failed",
		CredentialIssued: opts.issuedAt.UTC().Format(time.RFC3339), CredentialExpires: opts.expiresAt.UTC().Format(time.RFC3339),
		PreInventory: map[string]json.RawMessage{}, PostInventory: map[string]json.RawMessage{}, Readbacks: map[string]json.RawMessage{},
		RollbackInventory: map[string]json.RawMessage{}, Authorization: map[string]string{},
	}
	defer func() {
		if runErr == nil {
			ev.Status = "succeeded"
		} else {
			ev.Error = runErr.Error()
		}
		if err := writeEvidence(opts.evidencePath, ev); err != nil {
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
				_, err = i.exec.Run(ctx, restoreBody, opts.kubectl, "apply", "--server-side", "--field-manager=gpustack-storage-trusted-installer-rollback", "-f", "-")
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
			for _, desired := range objects {
				if desired.Permit.gvr() != permitted.gvr() {
					continue
				}
				previous, existed := before[desired.key()]
				if !existed {
					continue
				}
				var previousBody, restoredBody map[string]any
				if json.Unmarshal(previous, &previousBody) != nil || json.Unmarshal(after[desired.key()], &restoredBody) != nil ||
					!reflect.DeepEqual(canonicalBody(previousBody), canonicalBody(restoredBody)) {
					rollbackErr = errors.Join(rollbackErr, fmt.Errorf("rollback body mismatch for %s", desired.key()))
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
		if _, err := i.exec.Run(ctx, nil, opts.revokeCommand); err != nil {
			runErr = errors.Join(runErr, fmt.Errorf("revoke external credential: %w", err))
		} else {
			ev.CredentialRevoked = true
		}
		if _, err := i.exec.Run(ctx, nil, opts.revocationReadbackCommand); err != nil {
			runErr = errors.Join(runErr, fmt.Errorf("credential revocation readback: %w", err))
		} else {
			ev.RevocationReadback = true
		}
	}()
	bundle, err := os.ReadFile(opts.bundle)
	if err != nil {
		return err
	}
	actualDigest := sha256.Sum256(bundle)
	actualHex := hex.EncodeToString(actualDigest[:])
	ev.BundleSHA256 = "sha256:" + actualHex
	if err := writeEvidence(opts.evidencePath, ev); err != nil {
		return fmt.Errorf("initialize evidence: %w", err)
	}

	if opts.digest != "sha256:"+actualHex {
		return fmt.Errorf("bundle digest mismatch: got sha256:%s", actualHex)
	}
	parsedContract, objects, err = parseBundle(bundle)
	if err != nil {
		return err
	}
	if _, err := i.exec.Run(ctx, nil, opts.cosign, "verify-blob", "--bundle", opts.signatureBundle,
		"--certificate-identity", opts.certificateIdentity, "--certificate-oidc-issuer", opts.certificateOIDCIssuer, opts.bundle); err != nil {
		return fmt.Errorf("verify signed bundle: %w", err)
	}
	ev.SignatureVerified = true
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

	if _, err := i.exec.Run(ctx, nil, opts.kubectl, "apply", "--server-side", "--field-manager=gpustack-storage-trusted-installer", "-f", opts.bundle); err != nil {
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
	if err := rejectUnexpectedAdditions(preBodies, postBodies, objects); err != nil {
		return err
	}
	for _, desired := range objects {
		raw, exists := postBodies[desired.key()]
		if !exists {
			return fmt.Errorf("installed object missing from readback: %s", desired.key())
		}
		var installed map[string]any
		if err := json.Unmarshal(raw, &installed); err != nil {
			return err
		}
		if !isSubset(canonicalBody(desired.Body), canonicalBody(installed)) {
			return fmt.Errorf("installed body mismatch: %s", desired.key())
		}
		ev.Readbacks[desired.key()] = raw
	}
	return nil
}

func validateOptions(now time.Time, opts options) error {
	for name, value := range map[string]string{
		"bundle": opts.bundle, "digest": opts.digest, "signature-bundle": opts.signatureBundle,
		"certificate-identity": opts.certificateIdentity, "certificate-oidc-issuer": opts.certificateOIDCIssuer,
		"evidence": opts.evidencePath, "revoke-command": opts.revokeCommand,
		"revocation-readback-command": opts.revocationReadbackCommand,
	} {
		if strings.TrimSpace(value) == "" {
			return fmt.Errorf("%s is required", name)
		}
	}
	if !filepath.IsAbs(opts.revokeCommand) || !filepath.IsAbs(opts.revocationReadbackCommand) || !filepath.IsAbs(opts.evidencePath) {
		return errors.New("revocation commands and evidence path must be external absolute paths")
	}
	window := opts.expiresAt.Sub(opts.issuedAt)
	if window <= 0 || window > 10*time.Minute {
		return fmt.Errorf("external credential lifetime %s is not within (0,10m]", window)
	}
	if now.Before(opts.issuedAt) || !now.Before(opts.expiresAt) {
		return errors.New("external install credential is not currently valid")
	}
	if !strings.HasPrefix(opts.digest, "sha256:") || len(opts.digest) != len("sha256:")+64 {
		return errors.New("digest must be a sha256:<64 lowercase hex> pin")
	}
	if _, err := hex.DecodeString(strings.TrimPrefix(opts.digest, "sha256:")); err != nil || opts.digest != strings.ToLower(opts.digest) {
		return errors.New("digest must be a sha256:<64 lowercase hex> pin")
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

func (i installer) inventory(ctx context.Context, opts options, p permit) (json.RawMessage, error) {
	output, err := i.exec.Run(ctx, nil, opts.kubectl, "get", p.kubectlResource(), "--all-namespaces", "-o", "json")
	if err != nil {
		return nil, err
	}
	var list struct {
		Items []json.RawMessage `json:"items"`
	}
	if err := json.Unmarshal(output, &list); err != nil {
		return nil, fmt.Errorf("decode inventory: %w", err)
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

func rejectUnexpectedAdditions(pre, post map[string]json.RawMessage, desired []object) error {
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
	return nil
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
	copyBody := deepCopy(body).(map[string]any)
	delete(copyBody, "status")
	if metadata, ok := copyBody["metadata"].(map[string]any); ok {
		for _, key := range []string{"creationTimestamp", "deletionTimestamp", "generation", "managedFields", "resourceVersion", "selfLink", "uid"} {
			delete(metadata, key)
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

func isSubset(want, got any) bool {
	switch typedWant := want.(type) {
	case map[string]any:
		typedGot, ok := got.(map[string]any)
		if !ok {
			return false
		}
		for key, child := range typedWant {
			actual, exists := typedGot[key]
			if !exists || !isSubset(child, actual) {
				return false
			}
		}
		return true
	case []any:
		typedGot, ok := got.([]any)
		if !ok || len(typedWant) != len(typedGot) {
			return false
		}
		for index := range typedWant {
			if !isSubset(typedWant[index], typedGot[index]) {
				return false
			}
		}
		return true
	default:
		return reflect.DeepEqual(want, got)
	}
}

func writeEvidence(path string, ev evidence) error {
	data, err := json.MarshalIndent(ev, "", "  ")
	if err != nil {
		return err
	}
	data = append(data, '\n')
	return os.WriteFile(path, data, 0o600)
}
