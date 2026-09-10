package main

import (
	"context"
	"crypto/ed25519"
	"encoding/base64"
	"encoding/json"
	"os"
	"os/exec"
	"strings"
	"testing"
	"time"
)

func independentReceiptFixture() revocationReceipt {
	return revocationReceipt{
		SchemaVersion: 1, Provider: "provider", CredentialIDHash: testDigest,
		Nonce: "nonce-a", OperationID: "operation-a", AuthorityEpoch: 1,
		MintRequestSHA256: testDigest, RevokeRequestSHA256: testDigest,
		Status: "revoked", ReadbackStatus: "revoked",
		RevokedAt:  testIssued.Add(20 * time.Second).Format(time.RFC3339),
		ReadbackAt: testIssued.Add(40 * time.Second).Format(time.RFC3339),
		DeniedProof: deniedProof{
			Probe:      testPolicy().PostRevokeProbe,
			ObservedAt: testIssued.Add(30 * time.Second).Format(time.RFC3339),
			HTTPStatus: 403, Reason: "已撤銷 <denied> \U0001f600", RequestSHA256: testDigest, ResponseSHA256: testDigest,
		},
	}
}

func TestIndependentReceiptRejectsGitHubOnlyAndForgedProofs(t *testing.T) {
	policy := testPolicy()
	cosign, githubKey := newHermeticCosign(t, policy)
	verifier := installer{exec: osExecutor{}, now: func() time.Time { return testIssued.Add(time.Minute) }}
	valid := envelopeFor(independentReceiptFixture(), policy.RevocationSigner, githubKey)
	for name, mutate := range map[string]func(*signedEnvelope, *signerPolicy){
		"valid":       func(_ *signedEnvelope, _ *signerPolicy) {},
		"github only": func(e *signedEnvelope, _ *signerPolicy) { e.IndependentReceipt = nil },
		"wrong independent key": func(_ *signedEnvelope, s *signerPolicy) {
			s.IndependentReceipt.PublicKeyBase64 = base64.StdEncoding.EncodeToString(githubKey.Public().(ed25519.PublicKey))
		},
		"wrong domain": func(e *signedEnvelope, _ *signerPolicy) { e.IndependentReceipt.Payload.Domain = "other-domain" },
		"wrong revision": func(e *signedEnvelope, _ *signerPolicy) {
			e.IndependentReceipt.Payload.Revision = strings.Repeat("b", 40)
		},
		"wrong operation": func(e *signedEnvelope, _ *signerPolicy) {
			e.IndependentReceipt.Payload.OperationID = "another-operation"
		},
		"bad signature": func(e *signedEnvelope, _ *signerPolicy) {
			e.IndependentReceipt.SignatureBase64 = base64.StdEncoding.EncodeToString(make([]byte, 64))
		},
		"github resigned payload": func(e *signedEnvelope, s *signerPolicy) {
			receipt := independentReceiptFixture()
			receipt.DeniedProof.Reason = "forged denial, signed only by GitHub"
			payload, _ := canonicalReceiptJSON(receipt)
			e.PayloadBase64 = base64.StdEncoding.EncodeToString(payload)
			e.SigstoreBundle = sigstoreBundleForPayload(payload, *s, githubKey)
		},
	} {
		t.Run(name, func(t *testing.T) {
			encoded, _ := json.Marshal(valid)
			var candidate signedEnvelope
			if err := json.Unmarshal(encoded, &candidate); err != nil {
				t.Fatal(err)
			}
			signer := testPolicy().RevocationSigner
			mutate(&candidate, &signer)
			err := verifier.verifyEnvelope(context.Background(), options{cosign: cosign}, candidate, signer, &revocationReceipt{})
			if (err == nil) != (name == "valid") {
				t.Fatalf("unexpected validation result: %v", err)
			}
		})
	}
}

func TestPythonCanonicalIndependentReceiptHandoff(t *testing.T) {
	python := os.Getenv("WAVE3_RECEIPT_PYTHON")
	client := os.Getenv("WAVE3_RECEIPT_CLIENT")
	if python == "" || client == "" {
		t.Skip("explicit Python/client paths required for cross-repository handoff")
	}
	policy := testPolicy()
	cosign, githubKey := newHermeticCosign(t, policy)
	fixture := envelopeFor(independentReceiptFixture(), policy.RevocationSigner, githubKey)
	input, _ := json.Marshal(fixture)
	// Use the actual Python receipt client's canonical encoder and real
	// independent Ed25519 crypto. The external signing service is not simulated
	// as deployed; this test proves only the cross-language byte contract.
	command := exec.Command(python, "-c", `
import base64, hashlib, importlib.util, json, sys
from cryptography.hazmat.primitives.asymmetric.ed25519 import Ed25519PrivateKey
from cryptography.hazmat.primitives.serialization import Encoding, PublicFormat
spec = importlib.util.spec_from_file_location("receipt_handoff", sys.argv[1])
module = importlib.util.module_from_spec(spec)
sys.modules[spec.name] = module
spec.loader.exec_module(module)
value = json.load(sys.stdin)
payload = module.canonical(json.loads(base64.b64decode(value["payloadBase64"])))
claim = value["independentReceipt"]["payload"]
claim["payloadSHA256"] = "sha256:" + hashlib.sha256(payload).hexdigest()
key = Ed25519PrivateKey.generate()
signature = key.sign(claim["domain"].encode("ascii") + b"\x00" + module.canonical(claim))
value["payloadBase64"] = base64.b64encode(payload).decode("ascii")
value["independentReceipt"]["signatureBase64"] = base64.b64encode(signature).decode("ascii")
print(json.dumps({"envelope":value,"publicKeyBase64":base64.b64encode(key.public_key().public_bytes(Encoding.Raw,PublicFormat.Raw)).decode("ascii")}))
`, client)
	command.Stdin = strings.NewReader(string(input))
	output, err := command.CombinedOutput()
	if err != nil {
		t.Fatalf("Python handoff: %v: %s", err, output)
	}
	var handoff struct {
		Envelope        signedEnvelope `json:"envelope"`
		PublicKeyBase64 string         `json:"publicKeyBase64"`
	}
	if err := json.Unmarshal(output, &handoff); err != nil {
		t.Fatal(err)
	}
	policy.RevocationSigner.IndependentReceipt.PublicKeyBase64 = handoff.PublicKeyBase64
	payload, err := base64.StdEncoding.DecodeString(handoff.Envelope.PayloadBase64)
	if err != nil {
		t.Fatal(err)
	}
	// Retain separate GitHub provenance verification of the exact Python bytes.
	handoff.Envelope.SigstoreBundle = sigstoreBundleForPayload(payload, policy.RevocationSigner, githubKey)
	verifier := installer{exec: osExecutor{}, now: func() time.Time { return testIssued.Add(time.Minute) }}
	var receipt revocationReceipt
	if err := verifier.verifyEnvelope(context.Background(), options{cosign: cosign}, handoff.Envelope, policy.RevocationSigner, &receipt); err != nil {
		t.Fatal(err)
	}
	if receipt.DeniedProof.Reason != independentReceiptFixture().DeniedProof.Reason {
		t.Fatal("Unicode receipt changed in transit")
	}
}
