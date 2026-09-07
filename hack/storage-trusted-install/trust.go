package main

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"reflect"
	"strings"
	"time"
)

type signerPolicy struct {
	Identity   string `json:"identity"`
	OIDCIssuer string `json:"oidcIssuer"`
}

type installIdentity struct {
	Audience        string `json:"audience"`
	Repository      string `json:"repository"`
	Workflow        string `json:"workflow"`
	WorkflowSHA     string `json:"workflowSHA"`
	Ref             string `json:"ref"`
	Environment     string `json:"environment"`
	ClusterPublicID string `json:"clusterPublicID"`
	Namespace       string `json:"namespace"`
	Operation       string `json:"operation"`
}

type probePolicy struct {
	Verb      string `json:"verb"`
	GVR       string `json:"gvr"`
	Namespace string `json:"namespace"`
	Name      string `json:"name"`
}

type runtimeIdentity struct {
	Namespace string `json:"namespace"`
	Name      string `json:"name"`
	Username  string `json:"username"`
}

type authorizationCheck struct {
	Verb      string `json:"verb"`
	Resource  string `json:"resource"`
	Namespace string `json:"namespace"`
}

func (check *authorizationCheck) UnmarshalJSON(data []byte) error {
	type plain authorizationCheck
	var fields map[string]json.RawMessage
	if err := json.Unmarshal(data, &fields); err != nil {
		return err
	}
	if len(fields) != 3 || fields["verb"] == nil || fields["resource"] == nil || fields["namespace"] == nil {
		return errors.New("authorization check requires exact verb, resource, and namespace keys")
	}
	return json.Unmarshal(data, (*plain)(check))
}

type trustPolicy struct {
	SchemaVersion                int                  `json:"schemaVersion"`
	ReleaseSigner                signerPolicy         `json:"releaseSigner"`
	RevocationSigner             signerPolicy         `json:"revocationSigner"`
	InstallIdentity              installIdentity      `json:"installIdentity"`
	PostRevokeProbe              probePolicy          `json:"postRevokeProbe"`
	RuntimeIdentities            []runtimeIdentity    `json:"runtimeIdentities"`
	ForbiddenAuthorizationMatrix []authorizationCheck `json:"forbiddenAuthorizationMatrix"`
}

type versionCatalog struct {
	ExactVersion        string `json:"exactVersion"`
	OperatorImageDigest string `json:"operatorImageDigest"`
	OpenAPISHA256       string `json:"openAPISHA256"`
	ClientSHA256        string `json:"clientSHA256"`
}

type installAttestation struct {
	SchemaVersion          int             `json:"schemaVersion"`
	BundleSHA256           string          `json:"bundleSHA256"`
	CredentialIDHash       string          `json:"credentialIDHash"`
	IssuedAt               string          `json:"issuedAt"`
	ExpiresAt              string          `json:"expiresAt"`
	Nonce                  string          `json:"nonce"`
	OperationID            string          `json:"operationID"`
	KubeSystemNamespaceUID string          `json:"kubeSystemNamespaceUID"`
	TrustPolicySHA256      string          `json:"trustPolicySHA256"`
	Identity               installIdentity `json:"identity"`
	VersionCatalog         versionCatalog  `json:"versionCatalog"`
}

type deniedProof struct {
	Probe          probePolicy `json:"probe"`
	ObservedAt     string      `json:"observedAt"`
	HTTPStatus     int         `json:"httpStatus"`
	Reason         string      `json:"reason"`
	RequestSHA256  string      `json:"requestSHA256"`
	ResponseSHA256 string      `json:"responseSHA256"`
}

type revocationReceipt struct {
	SchemaVersion       int         `json:"schemaVersion"`
	Provider            string      `json:"provider"`
	CredentialIDHash    string      `json:"credentialIDHash"`
	Nonce               string      `json:"nonce"`
	OperationID         string      `json:"operationID"`
	RevokeRequestSHA256 string      `json:"revokeRequestSHA256"`
	Status              string      `json:"status"`
	ReadbackStatus      string      `json:"readbackStatus"`
	RevokedAt           string      `json:"revokedAt"`
	ReadbackAt          string      `json:"readbackAt"`
	DeniedProof         deniedProof `json:"postRevokeDeniedProof"`
}

type signedEnvelope struct {
	SchemaVersion  int             `json:"schemaVersion"`
	ArtifactType   string          `json:"artifactType"`
	PayloadBase64  string          `json:"payloadBase64"`
	SigstoreBundle json.RawMessage `json:"sigstoreBundle"`
}

func artifactTypeFor(value any) string {
	switch value.(type) {
	case installAttestation, *installAttestation:
		return "install-attestation"
	case revocationReceipt, *revocationReceipt:
		return "revocation-receipt"
	case evidence, *evidence:
		return "install-evidence"
	case catalogEntry, *catalogEntry:
		return "version-catalog"
	default:
		return ""
	}
}

func readStrictJSON(path string, value any) error {
	data, err := os.ReadFile(path)
	if err != nil {
		return err
	}
	return decodeStrictJSON(data, value)
}

func decodeStrictJSON(data []byte, value any) error {
	decoder := json.NewDecoder(bytes.NewReader(data))
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(value); err != nil {
		return err
	}
	if err := decoder.Decode(&struct{}{}); !errors.Is(err, io.EOF) {
		return errors.New("JSON contains trailing data")
	}
	return nil
}

func validateTrustPolicy(policy trustPolicy) error {
	if policy.SchemaVersion != 1 || policy.ReleaseSigner.Identity == "" || policy.ReleaseSigner.OIDCIssuer == "" ||
		policy.RevocationSigner.Identity == "" || policy.RevocationSigner.OIDCIssuer == "" {
		return errors.New("trust policy is incomplete or unsupported")
	}
	identity := policy.InstallIdentity
	if identity.Audience == "" || identity.Repository == "" || identity.Workflow == "" || identity.WorkflowSHA == "" ||
		identity.Ref == "" || identity.Environment == "" || identity.ClusterPublicID == "" || identity.Namespace == "" || identity.Operation != "storage-install" {
		return errors.New("trust policy install identity is incomplete")
	}
	probe := policy.PostRevokeProbe
	if probe.Verb == "" || probe.GVR == "" || probe.Name == "" {
		return errors.New("trust policy post-revoke probe is incomplete")
	}
	if err := validateRuntimePolicy(policy.RuntimeIdentities, policy.ForbiddenAuthorizationMatrix); err != nil {
		return err
	}
	return nil
}

var requiredForbiddenRuntimeChecks = []authorizationCheck{
	{Verb: "create", Resource: "secrets", Namespace: "$runtime"},
	{Verb: "create", Resource: "jobs.batch", Namespace: "$runtime"},
	{Verb: "create", Resource: "serviceaccounts/token", Namespace: "$runtime"},
	{Verb: "create", Resource: "pods/exec", Namespace: "$runtime"},
	{Verb: "impersonate", Resource: "users", Namespace: "$cluster"},
	{Verb: "impersonate", Resource: "groups", Namespace: "$cluster"},
}

func validateRuntimePolicy(identities []runtimeIdentity, matrix []authorizationCheck) error {
	if len(identities) == 0 || len(matrix) != len(requiredForbiddenRuntimeChecks) {
		return errors.New("fixed trust policy requires runtime identities and the exact forbidden authorization matrix")
	}
	seen := map[string]struct{}{}
	for _, identity := range identities {
		if identity.Namespace == "" || identity.Name == "" || identity.Username != "system:serviceaccount:"+identity.Namespace+":"+identity.Name {
			return errors.New("runtime service-account identity is incomplete or non-canonical")
		}
		if _, exists := seen[identity.Username]; exists {
			return errors.New("runtime service-account identity is duplicated")
		}
		seen[identity.Username] = struct{}{}
	}
	want := map[string]struct{}{}
	for _, check := range requiredForbiddenRuntimeChecks {
		want[check.Verb+"\x00"+check.Resource+"\x00"+check.Namespace] = struct{}{}
	}
	for _, check := range matrix {
		key := check.Verb + "\x00" + check.Resource + "\x00" + check.Namespace
		if _, exists := want[key]; !exists {
			return errors.New("fixed trust policy forbidden authorization matrix is not exact")
		}
		delete(want, key)
	}
	if len(want) != 0 {
		return errors.New("fixed trust policy forbidden authorization matrix is not exact")
	}
	return nil
}

func (i installer) verifyEnvelope(ctx context.Context, opts options, envelope signedEnvelope, signer signerPolicy, out any) ([]byte, error) {
	if expected := artifactTypeFor(out); envelope.SchemaVersion != 2 || expected == "" || envelope.ArtifactType != expected {
		return nil, errors.New("signed envelope schema version or artifact type is invalid")
	}
	payload, err := base64.StdEncoding.DecodeString(envelope.PayloadBase64)
	if err != nil {
		return nil, fmt.Errorf("decode signed payload: %w", err)
	}
	if len(envelope.SigstoreBundle) == 0 || string(envelope.SigstoreBundle) == "null" {
		return nil, errors.New("signed payload has no Sigstore bundle")
	}
	if err := decodeStrictJSON(payload, out); err != nil {
		return nil, fmt.Errorf("parse signed payload: %w", err)
	}
	canonical, err := json.Marshal(out)
	if err != nil {
		return nil, err
	}
	if !bytes.Equal(payload, canonical) {
		return nil, errors.New("signed payload is not canonical JSON")
	}
	temp, err := os.CreateTemp("", "storage-trusted-install-sigstore-*.json")
	if err != nil {
		return nil, err
	}
	path := temp.Name()
	defer os.Remove(path)
	if err := temp.Chmod(0o600); err != nil {
		temp.Close()
		return nil, err
	}
	if _, err := temp.Write(envelope.SigstoreBundle); err != nil {
		temp.Close()
		return nil, err
	}
	if err := temp.Close(); err != nil {
		return nil, err
	}
	if _, err := i.exec.Run(ctx, payload, opts.cosign, "verify-blob", "--bundle", path,
		"--certificate-identity", signer.Identity, "--certificate-oidc-issuer", signer.OIDCIssuer, "-"); err != nil {
		return nil, fmt.Errorf("verify signed payload: %w", err)
	}
	return payload, nil
}

func validateAttestation(now time.Time, policy trustPolicy, att installAttestation, digest, policyDigest string) (time.Time, time.Time, error) {
	if att.SchemaVersion != 1 || att.BundleSHA256 != digest || att.CredentialIDHash == "" || att.Nonce == "" || att.OperationID == "" || att.KubeSystemNamespaceUID == "" ||
		att.TrustPolicySHA256 != policyDigest || !reflect.DeepEqual(att.Identity, policy.InstallIdentity) {
		return time.Time{}, time.Time{}, errors.New("signed install attestation claims do not match fixed trust policy and bundle")
	}
	issued, err := time.Parse(time.RFC3339, att.IssuedAt)
	if err != nil {
		return time.Time{}, time.Time{}, fmt.Errorf("signed issuedAt: %w", err)
	}
	expires, err := time.Parse(time.RFC3339, att.ExpiresAt)
	if err != nil {
		return time.Time{}, time.Time{}, fmt.Errorf("signed expiresAt: %w", err)
	}
	window := expires.Sub(issued)
	if window <= 0 || window > 10*time.Minute || now.Before(issued) || !now.Before(expires) {
		return time.Time{}, time.Time{}, errors.New("signed install credential is stale, future-dated, or exceeds 600 seconds")
	}
	if !validDigest(att.CredentialIDHash) || !validDigest(att.VersionCatalog.OperatorImageDigest) ||
		!validDigest(att.VersionCatalog.OpenAPISHA256) || !validDigest(att.VersionCatalog.ClientSHA256) || att.VersionCatalog.ExactVersion == "" {
		return time.Time{}, time.Time{}, errors.New("signed install attestation catalog or credential digest is invalid")
	}
	return issued, expires, nil
}

func validateRevocationReceipt(now time.Time, receipt revocationReceipt, policy trustPolicy, att installAttestation, requestDigest string) error {
	if receipt.SchemaVersion != 1 || receipt.Provider == "" || receipt.CredentialIDHash != att.CredentialIDHash ||
		receipt.Nonce != att.Nonce || receipt.OperationID != att.OperationID || receipt.RevokeRequestSHA256 != requestDigest ||
		receipt.Status != "revoked" || receipt.ReadbackStatus != "revoked" || !reflect.DeepEqual(receipt.DeniedProof.Probe, policy.PostRevokeProbe) {
		return errors.New("revocation receipt claims do not prove the expected credential was revoked")
	}
	revoked, err := time.Parse(time.RFC3339, receipt.RevokedAt)
	if err != nil {
		return fmt.Errorf("revokedAt: %w", err)
	}
	readback, err := time.Parse(time.RFC3339, receipt.ReadbackAt)
	if err != nil {
		return fmt.Errorf("readbackAt: %w", err)
	}
	observed, err := time.Parse(time.RFC3339, receipt.DeniedProof.ObservedAt)
	if err != nil {
		return fmt.Errorf("post-revoke observedAt: %w", err)
	}
	issued, _ := time.Parse(time.RFC3339, att.IssuedAt)
	expires, _ := time.Parse(time.RFC3339, att.ExpiresAt)
	if revoked.Before(issued) || observed.Before(revoked) || readback.Before(observed) || readback.After(now) ||
		revoked.After(expires) || observed.After(expires) || readback.After(expires) ||
		(receipt.DeniedProof.HTTPStatus != 401 && receipt.DeniedProof.HTTPStatus != 403) || strings.TrimSpace(receipt.DeniedProof.Reason) == "" ||
		!validDigest(receipt.DeniedProof.RequestSHA256) || !validDigest(receipt.DeniedProof.ResponseSHA256) {
		return errors.New("revocation receipt lacks a valid post-revoke mutation-denied proof")
	}
	return nil
}

func validDigest(value string) bool {
	if !strings.HasPrefix(value, "sha256:") || len(value) != 71 || value != strings.ToLower(value) {
		return false
	}
	_, err := hex.DecodeString(strings.TrimPrefix(value, "sha256:"))
	return err == nil
}

func sha256String(data []byte) string {
	sum := sha256.Sum256(data)
	return "sha256:" + hex.EncodeToString(sum[:])
}
