package main

import (
	"bytes"
	"context"
	"crypto/ed25519"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"reflect"
	"regexp"
	"strings"
	"time"
	"unicode/utf16"
)

type signerPolicy struct {
	Identity           string                    `json:"identity"`
	OIDCIssuer         string                    `json:"oidcIssuer"`
	IndependentReceipt *independentReceiptPolicy `json:"independentReceipt,omitempty"`
}

type independentReceiptPolicy struct {
	Algorithm       string `json:"algorithm"`
	KeyID           string `json:"keyID"`
	PublicKeyBase64 string `json:"publicKeyBase64"`
	Repository      string `json:"repository"`
	Revision        string `json:"revision"`
	ReleaseTag      string `json:"releaseTag"`
}

type independentReceiptPayload struct {
	SchemaVersion int    `json:"schemaVersion"`
	Domain        string `json:"domain"`
	Audience      string `json:"audience"`
	KeyID         string `json:"keyID"`
	Repository    string `json:"repository"`
	Revision      string `json:"revision"`
	ReleaseTag    string `json:"releaseTag"`
	OperationID   string `json:"operationID"`
	PayloadSHA256 string `json:"payloadSHA256"`
	ApprovedAt    string `json:"approvedAt"`
	NotBefore     string `json:"notBefore"`
	ExpiresAt     string `json:"expiresAt"`
}

type independentReceiptEnvelope struct {
	Payload         independentReceiptPayload `json:"payload"`
	SignatureBase64 string                    `json:"signatureBase64"`
}

const (
	independentReceiptDomain   = "krixvon-wave3-independent-final-receipt-v1"
	independentReceiptAudience = "krixvon-wave3-credential-authority"
)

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
	SchemaVersion               int         `json:"schemaVersion"`
	Provider                    string      `json:"provider"`
	CredentialIDHash            string      `json:"credentialIDHash"`
	Nonce                       string      `json:"nonce"`
	OperationID                 string      `json:"operationID"`
	AuthorityEpoch              int         `json:"authorityEpoch"`
	MintRequestSHA256           string      `json:"mintRequestSHA256"`
	RevokeRequestSHA256         string      `json:"revokeRequestSHA256"`
	Status                      string      `json:"status"`
	ReadbackStatus              string      `json:"readbackStatus"`
	RevokedAt                   string      `json:"revokedAt"`
	ReadbackAt                  string      `json:"readbackAt"`
	DeniedProof                 deniedProof `json:"postRevokeDeniedProof"`
	verifiedSignatureApprovedAt time.Time
	verifiedSignatureExpiresAt  time.Time
}

type signedEnvelope struct {
	SchemaVersion      int                         `json:"schemaVersion"`
	ArtifactType       string                      `json:"artifactType"`
	PayloadBase64      string                      `json:"payloadBase64"`
	SigstoreBundle     json.RawMessage             `json:"sigstoreBundle"`
	IndependentReceipt *independentReceiptEnvelope `json:"independentReceipt,omitempty"`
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
	if _, err := independentReceiptPublicKey(policy.RevocationSigner.IndependentReceipt); err != nil {
		return err
	}
	identity := policy.InstallIdentity
	if identity.Audience == "" || identity.Repository == "" || identity.Workflow == "" || identity.WorkflowSHA == "" ||
		identity.Ref == "" ||
		identity.Environment == "" ||
		identity.ClusterPublicID == "" ||
		identity.Namespace == "" ||
		identity.Operation != "storage-install" {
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

func (i installer) verifyEnvelope(ctx context.Context, opts options, envelope signedEnvelope, signer signerPolicy, out any) error {
	if expected := artifactTypeFor(out); envelope.SchemaVersion != 2 || expected == "" || envelope.ArtifactType != expected {
		return errors.New("signed envelope schema version or artifact type is invalid")
	}
	payload, err := base64.StdEncoding.DecodeString(envelope.PayloadBase64)
	if err != nil {
		return fmt.Errorf("decode signed payload: %w", err)
	}
	if len(envelope.SigstoreBundle) == 0 || string(envelope.SigstoreBundle) == "null" {
		return errors.New("signed payload has no Sigstore bundle")
	}
	if err := decodeStrictJSON(payload, out); err != nil {
		return fmt.Errorf("parse signed payload: %w", err)
	}
	canonical, err := json.Marshal(out)
	if _, receipt := out.(*revocationReceipt); receipt {
		canonical, err = canonicalReceiptJSON(out)
	}
	if err != nil {
		return err
	}
	if !bytes.Equal(payload, canonical) {
		return errors.New("signed payload is not canonical JSON")
	}
	if receipt, ok := out.(*revocationReceipt); ok {
		now := time.Now()
		if i.now != nil {
			now = i.now()
		}
		if err := verifyIndependentReceipt(payload, receipt, envelope.IndependentReceipt, signer.IndependentReceipt, now); err != nil {
			return err
		}
	} else if envelope.IndependentReceipt != nil {
		return errors.New("independent receipt proof is forbidden on another artifact type")
	}
	temp, err := os.CreateTemp("", "storage-trusted-install-sigstore-*.json")
	if err != nil {
		return err
	}
	path := temp.Name()
	defer os.Remove(path)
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
	if _, err := i.exec.Run(ctx, payload, opts.cosign, "verify-blob", "--bundle", path,
		"--certificate-identity", signer.Identity, "--certificate-oidc-issuer", signer.OIDCIssuer, "-"); err != nil {
		return fmt.Errorf("verify signed payload: %w", err)
	}
	return nil
}

func validateAttestation(now time.Time, policy trustPolicy, att installAttestation, digest, policyDigest string) (time.Time, time.Time, error) {
	if att.SchemaVersion != 1 ||
		att.BundleSHA256 != digest ||
		att.CredentialIDHash == "" ||
		att.Nonce == "" ||
		att.OperationID == "" ||
		att.KubeSystemNamespaceUID == "" ||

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
		receipt.Nonce != att.Nonce || receipt.OperationID != att.OperationID || receipt.AuthorityEpoch <= 0 ||
		!validDigest(receipt.MintRequestSHA256) || receipt.RevokeRequestSHA256 != requestDigest ||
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
	if receipt.verifiedSignatureApprovedAt.IsZero() || receipt.verifiedSignatureExpiresAt.IsZero() ||
		!receipt.verifiedSignatureApprovedAt.Before(expires) || receipt.verifiedSignatureExpiresAt.After(expires) {
		return errors.New("independent receipt signature is absent or exceeds the credential lifetime")
	}
	if revoked.Before(issued) || observed.Before(revoked) || readback.Before(observed) || readback.After(now) ||
		revoked.After(expires) || observed.After(expires) || !readback.Before(expires) ||
		(receipt.DeniedProof.HTTPStatus != 401 && receipt.DeniedProof.HTTPStatus != 403) || strings.TrimSpace(receipt.DeniedProof.Reason) == "" ||
		!validDigest(receipt.DeniedProof.RequestSHA256) || !validDigest(receipt.DeniedProof.ResponseSHA256) {
		return errors.New("revocation receipt lacks a valid post-revoke mutation-denied proof")
	}
	return nil
}

// Receipts are authored by Python using sorted keys and ensure_ascii=True.
// Other signed artifacts retain their existing struct-order encoding.
func canonicalReceiptJSON(value any) ([]byte, error) {
	raw, err := json.Marshal(value)
	if err != nil {
		return nil, err
	}
	var object any
	decoder := json.NewDecoder(bytes.NewReader(raw))
	decoder.UseNumber()
	if err := decoder.Decode(&object); err != nil {
		return nil, err
	}
	var encoded bytes.Buffer
	encoder := json.NewEncoder(&encoded)
	encoder.SetEscapeHTML(false)
	if err := encoder.Encode(object); err != nil {
		return nil, err
	}
	var ascii bytes.Buffer
	for _, character := range string(bytes.TrimSuffix(encoded.Bytes(), []byte("\n"))) {
		if character < 128 {
			ascii.WriteByte(byte(character))
			continue
		}
		if character <= 0xffff {
			fmt.Fprintf(&ascii, "\\u%04x", character)
			continue
		}
		high, low := utf16.EncodeRune(character)
		fmt.Fprintf(&ascii, "\\u%04x\\u%04x", high, low)
	}
	return ascii.Bytes(), nil
}

func independentReceiptPublicKey(policy *independentReceiptPolicy) (ed25519.PublicKey, error) {
	if policy == nil || policy.Algorithm != "Ed25519" || policy.Repository != "Krixvon/gpu-cloud" ||
		!regexp.MustCompile(`^[A-Za-z0-9][A-Za-z0-9._:-]{0,127}$`).MatchString(policy.KeyID) ||
		!regexp.MustCompile(`^[0-9a-f]{40}$`).MatchString(policy.Revision) ||
		!regexp.MustCompile(`^wave3-storage-v[0-9]+\.[0-9]+\.[0-9]+([-+][A-Za-z0-9.-]+)?$`).MatchString(policy.ReleaseTag) {
		return nil, errors.New("fixed independent receipt trust policy is required")
	}
	key, err := base64.StdEncoding.DecodeString(policy.PublicKeyBase64)
	if err != nil || len(key) != ed25519.PublicKeySize || base64.StdEncoding.EncodeToString(key) != policy.PublicKeyBase64 {
		return nil, errors.New("invalid independent receipt public key")
	}
	return ed25519.PublicKey(key), nil
}

func verifyIndependentReceipt(payload []byte,
	receipt *revocationReceipt,
	proof *independentReceiptEnvelope,
	policy *independentReceiptPolicy,
	now time.Time,
) error {
	key, err := independentReceiptPublicKey(policy)
	if err != nil {
		return err
	}
	if proof == nil {
		return errors.New("independent receipt signature is required")
	}
	claim := proof.Payload
	if claim.SchemaVersion != 1 || claim.Domain != independentReceiptDomain || claim.Audience != independentReceiptAudience ||
		claim.KeyID != policy.KeyID || claim.Repository != policy.Repository || claim.Revision != policy.Revision ||
		claim.ReleaseTag != policy.ReleaseTag || claim.OperationID != receipt.OperationID || claim.PayloadSHA256 != sha256String(payload) {
		return errors.New("independent receipt signature binding mismatch")
	}
	approved, err := time.Parse(time.RFC3339, claim.ApprovedAt)
	if err != nil {
		return err
	}
	notBefore, err := time.Parse(time.RFC3339, claim.NotBefore)
	if err != nil {
		return err
	}
	expires, err := time.Parse(time.RFC3339, claim.ExpiresAt)
	if err != nil {
		return err
	}
	readback, err := time.Parse(time.RFC3339, receipt.ReadbackAt)
	if err != nil {
		return err
	}
	if notBefore.After(approved) || !approved.Before(expires) || expires.Sub(notBefore) > 10*time.Minute ||
		approved.Before(readback) || approved.After(now) {
		return errors.New("independent receipt signature timeline mismatch")
	}
	message, err := canonicalReceiptJSON(claim)
	if err != nil {
		return err
	}
	signature, err := base64.StdEncoding.DecodeString(proof.SignatureBase64)
	if err != nil || len(signature) != ed25519.SignatureSize || base64.StdEncoding.EncodeToString(signature) != proof.SignatureBase64 ||
		!ed25519.Verify(key, append([]byte(independentReceiptDomain+"\x00"), message...), signature) {
		return errors.New("independent receipt signature invalid")
	}
	receipt.verifiedSignatureApprovedAt = approved
	receipt.verifiedSignatureExpiresAt = expires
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
