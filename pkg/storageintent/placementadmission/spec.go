package placementadmission

import (
	"encoding/json"
	"math"
	"regexp"
	"strings"
	"time"
	"unicode"
	"unicode/utf8"

	"k8s.io/apimachinery/pkg/util/validation"

	storage "gpustack.ai/gpustack/api/storageintent/v1alpha1"
)

func validText(s string) bool {
	if s == "" || !utf8.ValidString(s) || strings.TrimFunc(s, unicode.IsSpace) != s {
		return false
	}
	for _, r := range s {
		if r < 32 || (r >= 0x7f && r <= 0x9f) {
			return false
		}
	}
	return true
}

var instantPattern = regexp.MustCompile(`^([0-9]{4}-[0-9]{2}-[0-9]{2}T[0-9]{2}:[0-9]{2}:[0-9]{2})(?:\.([0-9]+))?(?:Z|\+00:00)$`)

// instant compares arbitrary decimal precision without RFC3339Nano truncation.
type instant struct {
	second   int64
	fraction string
}

func parseInstant(s string) (instant, bool) {
	parts := instantPattern.FindStringSubmatch(s)
	if parts == nil {
		return instant{}, false
	}
	whole := parts[1] + "Z"
	t, err := time.Parse(time.RFC3339, whole)
	if err != nil || t.Year() < 1 || t.Format(time.RFC3339) != whole {
		return instant{}, false
	}
	return instant{t.Unix(), strings.TrimRight(parts[2], "0")}, true
}

func (a instant) compare(b instant) int {
	if a.second < b.second {
		return -1
	}
	if a.second > b.second {
		return 1
	}
	length := max(len(a.fraction), len(b.fraction))
	return strings.Compare(a.fraction+strings.Repeat("0", length-len(a.fraction)), b.fraction+strings.Repeat("0", length-len(b.fraction)))
}

func within(a, b instant, seconds int64) bool {
	return a.compare(b) <= 0 && b.compare(instant{a.second + seconds, a.fraction}) <= 0
}

func decodeSpec(value any) (storage.NFSPlacementSnapshotSpec, error) {
	var spec storage.NFSPlacementSnapshotSpec
	obj, ok := value.(map[string]any)
	if !ok {
		return spec, errWire
	}
	fields := []string{"contractVersion", "instancePublicID", "publicationGeneration", "phase", "placementRevision", "relationshipPublicID"}
	switch obj["phase"] {
	case "Pending":
		fields = append(fields, "candidatePlacementRevision", "candidateDigest")
	case "Active":
		fields = append(fields, "podBinding", "policyRef", "probeRef", "endpointFingerprint", "eligibleNodes")
	case "Terminal":
	default:
		return spec, errWire
	}
	if _, ok := exactShape(obj, fields...); !ok {
		return spec, errWire
	}
	version, versionOK := positiveInt(obj["contractVersion"])
	_, generationOK := positiveInt(obj["publicationGeneration"])
	revision, number := obj["placementRevision"].(json.Number)
	rev, revErr := revision.Int64()
	if !versionOK || version != 1 || !generationOK || !number || revErr != nil || rev < 0 ||
		!textFields(obj, "instancePublicID", "relationshipPublicID") {
		return spec, errWire
	}
	if obj["phase"] == "Pending" {
		candidate, ok := positiveInt(obj["candidatePlacementRevision"])
		if !ok || rev == math.MaxInt64 || candidate != rev+1 || !textFields(obj, "candidateDigest") {
			return spec, errWire
		}
	}
	if obj["phase"] == "Active" {
		pod, podOK := exactShape(obj["podBinding"], "namespace", "serviceAccountName", "schedulerName", "storageBindingDigest")
		policy, policyOK := exactShape(obj["policyRef"], "publicID", "revision")
		probe, probeOK := exactShape(obj["probeRef"], "name", "uid", "generation")
		_, policyRevOK := positiveInt(policy["revision"])
		_, probeGenOK := positiveInt(probe["generation"])
		if rev == 0 || !podOK || !policyOK || !probeOK || !policyRevOK || !probeGenOK ||
			!textFields(pod, "namespace", "serviceAccountName", "schedulerName", "storageBindingDigest") ||
			!textFields(policy, "publicID") || !textFields(probe, "name", "uid") || !textFields(obj, "endpointFingerprint") {
			return spec, errWire
		}
		if len(validation.IsDNS1123Label(pod["namespace"].(string))) != 0 ||
			len(validation.IsDNS1123Subdomain(pod["serviceAccountName"].(string))) != 0 ||
			len(validation.IsDNS1123Subdomain(pod["schedulerName"].(string))) != 0 ||
			len(validation.IsDNS1123Subdomain(probe["name"].(string))) != 0 {
			return spec, errWire
		}
		nodes, ok := obj["eligibleNodes"].([]any)
		if !ok || len(nodes) == 0 {
			return spec, errWire
		}
		previous := ""
		names, uids := make(map[string]bool), make(map[string]bool)
		for _, value := range nodes {
			node, ok := exactShape(value, "publicID", "name", "uid", "identityLabelValue", "proofObservedAt", "proofExpiresAt")
			if !ok || !textFields(node, "publicID", "name", "uid", "identityLabelValue", "proofObservedAt", "proofExpiresAt") {
				return spec, errWire
			}
			id, name, uid := node["publicID"].(string), node["name"].(string), node["uid"].(string)
			at, atOK := parseInstant(node["proofObservedAt"].(string))
			expiry, expOK := parseInstant(node["proofExpiresAt"].(string))
			if id <= previous || names[name] || uids[uid] || node["identityLabelValue"] != id || len(validation.IsDNS1123Subdomain(name)) != 0 ||
				!atOK || !expOK || at.compare(expiry) >= 0 || !within(at, expiry, 300) {
				return spec, errWire
			}
			previous, names[name], uids[uid] = id, true, true
		}
	}
	raw, err := json.Marshal(obj)
	if err != nil || json.Unmarshal(raw, &spec) != nil {
		return spec, errWire
	}
	return spec, nil
}
