package placementadmission

import (
	"context"
	"fmt"
	"strings"
	"testing"

	admreg "k8s.io/api/admissionregistration/v1"
	"k8s.io/utils/ptr"
)

func TestStrictPhaseFieldsAndScalarTypes(t *testing.T) {
	for _, phase := range []string{"Pending", "Active", "Terminal"} {
		h, _, req, _, _ := fixture(t, phase)
		original := asMap(t, req.Object.Raw)
		keys := original["spec"].(map[string]any)
		for key := range keys {
			t.Run(phase+"/missing-"+key, func(t *testing.T) {
				body := asMap(t, req.Object.Raw)
				delete(body["spec"].(map[string]any), key)
				request := req
				request.Object.Raw = mustJSON(t, body)
				if h.Handle(context.Background(), request).Allowed {
					t.Fatal("missing required field accepted")
				}
			})
		}
		for _, value := range []any{nil, true, 1.5, "1"} {
			t.Run(fmt.Sprintf("%s/version-%v", phase, value), func(t *testing.T) {
				body := asMap(t, req.Object.Raw)
				body["spec"].(map[string]any)["contractVersion"] = value
				request := req
				request.Object.Raw = mustJSON(t, body)
				if h.Handle(context.Background(), request).Allowed {
					t.Fatal("wrong scalar accepted")
				}
			})
		}
	}
}

func TestActiveNodesAndProofCalendarAreExact(t *testing.T) {
	for _, variant := range []string{"null-set", "empty-set", "duplicate", "unsorted", "duplicate-name", "label", "node-extra", "expired-equal", "ttl-fraction-over", "calendar", "offset", "comma-fraction", "non-utc", "null-pod", "pod-extra"} {
		t.Run(variant, func(t *testing.T) {
			_, _, req, _, _ := fixture(t, "Active")
			body := asMap(t, req.Object.Raw)
			spec := body["spec"].(map[string]any)
			nodes := spec["eligibleNodes"].([]any)
			node := nodes[0].(map[string]any)
			switch variant {
			case "null-set":
				spec["eligibleNodes"] = nil
			case "empty-set":
				spec["eligibleNodes"] = []any{}
			case "duplicate":
				spec["eligibleNodes"] = append(nodes, node)
			case "unsorted":
				second := asMap(t, mustJSON(t, node))
				second["publicID"] = "aaa"
				second["identityLabelValue"] = "aaa"
				second["name"] = "node-b"
				second["uid"] = "node-b-uid"
				spec["eligibleNodes"] = append(nodes, second)
			case "duplicate-name":
				second := asMap(t, mustJSON(t, node))
				second["publicID"] = "zzz"
				second["identityLabelValue"] = "zzz"
				second["uid"] = "node-b-uid"
				spec["eligibleNodes"] = append(nodes, second)
			case "label":
				node["identityLabelValue"] = "wrong"
			case "node-extra":
				node["proof"] = true
			case "expired-equal":
				node["proofExpiresAt"] = node["proofObservedAt"]
			case "ttl-fraction-over":
				node["proofExpiresAt"] = "2026-09-06T12:05:00.00000000000000000000001Z"
			case "calendar":
				node["proofObservedAt"] = "2026-02-30T12:00:00Z"
			case "offset":
				node["proofObservedAt"] = "2026-09-06T12:00:00+01:00"
			case "comma-fraction":
				node["proofObservedAt"] = "2026-09-06T12:00:00,1Z"
			case "non-utc":
				node["proofObservedAt"] = "2026-09-06T12:00:00-00:00"
			case "null-pod":
				spec["podBinding"] = nil
			case "pod-extra":
				spec["podBinding"].(map[string]any)["instanceUID"] = "pre-current-shell"
			}
			raw := mustJSON(t, spec)
			parsed, err := strictJSON(raw)
			if err != nil {
				t.Fatal(err)
			}
			if _, err := decodeSpec(parsed); err == nil {
				t.Fatal("malformed proof shape accepted")
			}
		})
	}
	for _, pair := range [][2]string{
		{"2026-09-06T12:00:00.0000000000000001Z", "2026-09-06T12:05:00.0000000000000001+00:00"},
		{"2026-09-06T12:00:00.9999999999999999Z", "2026-09-06T12:05:00.9999999999999998Z"},
	} {
		a, aOK := parseInstant(pair[0])
		b, bOK := parseInstant(pair[1])
		if !aOK || !bOK || !within(a, b, 300) {
			t.Fatal("valid arbitrary fractional bound rejected")
		}
	}
}

func TestStrictJSONAndMetadataCleanupProtection(t *testing.T) {
	for _, variant := range []string{"duplicate", "surrogate", "unknown-root", "status", "finalizers", "owner", "deleting", "phase-mix", "integer-exponent", "unicode-id"} {
		t.Run(variant, func(t *testing.T) {
			h, _, req, _, _ := fixture(t, "Pending")
			body := asMap(t, req.Object.Raw)
			metadata := body["metadata"].(map[string]any)
			switch variant {
			case "duplicate":
				req.Object.Raw = []byte(strings.Replace(string(req.Object.Raw), `"contractVersion":1`, `"contractVersion":1,"contractVersion":1`, 1))
			case "surrogate":
				req.Object.Raw = []byte(strings.Replace(string(req.Object.Raw), `"instance-a"`, `"\ud800"`, 1))
			case "integer-exponent":
				req.Object.Raw = []byte(strings.Replace(string(req.Object.Raw), `"contractVersion":1`, `"contractVersion":1e0`, 1))
			default:
				switch variant {
				case "unknown-root":
					body["unknown"] = 1
				case "status":
					body["status"] = map[string]any{}
				case "finalizers":
					metadata["finalizers"] = []any{"block"}
				case "owner":
					metadata["ownerReferences"] = []any{map[string]any{"uid": "owner"}}
				case "deleting":
					metadata["deletionTimestamp"] = "2026-09-06T12:00:00Z"
				case "phase-mix":
					body["spec"].(map[string]any)["eligibleNodes"] = []any{}
				case "unicode-id":
					body["spec"].(map[string]any)["instancePublicID"] = "instance-a\n"
				}
				req.Object.Raw = mustJSON(t, body)
			}
			if h.Handle(context.Background(), req).Allowed {
				t.Fatal("malformed carrier accepted")
			}
		})
	}
}

func TestDefaultOffAndInertFailClosedConfiguration(t *testing.T) {
	h, err := NewHandler(Config{}, Dependencies{})
	if err != nil || h != nil {
		t.Fatal("default enabled")
	}
	configuration, err := Configuration(Config{}, admreg.WebhookClientConfig{})
	if err != nil || configuration != nil {
		t.Fatal("default installed")
	}
	h, _, _, _, _ = fixture(t, "Pending")
	if h.HTTPWebhook() == nil {
		t.Fatal("missing inert real HTTP wrapper")
	}
	client := admreg.WebhookClientConfig{Service: &admreg.ServiceReference{Namespace: "release-a", Name: "admission", Path: ptr.To(WebhookPath)}, CABundle: []byte("explicit-ca")}
	configuration, err = Configuration(h.config, client)
	if err != nil {
		t.Fatal(err)
	}
	w := configuration.Webhooks[0]
	if *w.FailurePolicy != admreg.Fail || *w.MatchPolicy != admreg.Exact || w.NamespaceSelector != nil || w.ObjectSelector != nil ||
		len(w.Rules) != 1 || len(w.Rules[0].Resources) != 2 || w.Rules[0].Resources[1] != snapshotResource+"/*" || *w.TimeoutSeconds != 5 {
		t.Fatal("bypassable configuration")
	}
	client.CABundle = nil
	if _, err := Configuration(h.config, client); err == nil {
		t.Fatal("missing CA accepted")
	}
}
