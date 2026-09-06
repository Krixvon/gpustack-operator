package observation

import (
	"bytes"
	"encoding/json"
	"io"
	"strconv"
	"unicode/utf8"

	storage "gpustack.ai/gpustack/api/storageintent/v1alpha1"
)

// strictJSON rejects duplicate keys and invalid Unicode instead of silently
// choosing the last value or replacing malformed input. Kubernetes may already
// have normalized client JSON; this validates the bytes actually admitted.
func strictJSON(raw []byte) (map[string]any, error) {
	if !utf8.Valid(raw) || !validEscapedUnicode(raw) {
		return nil, errWire
	}
	d := json.NewDecoder(bytes.NewReader(raw))
	d.UseNumber()
	value, err := readValue(d, 0)
	if err != nil {
		return nil, errWire
	}
	if _, err := d.Token(); err != io.EOF {
		return nil, errWire
	}
	obj, ok := value.(map[string]any)
	if !ok {
		return nil, errWire
	}
	return obj, nil
}

func validEscapedUnicode(raw []byte) bool {
	inString := false
	for i := 0; i < len(raw); i++ {
		if raw[i] == '"' {
			inString = !inString
			continue
		}
		if !inString || raw[i] != '\\' {
			continue
		}
		i++
		if i >= len(raw) {
			return false
		}
		if raw[i] != 'u' {
			continue
		}
		if i+4 >= len(raw) {
			return false
		}
		r, err := strconv.ParseUint(string(raw[i+1:i+5]), 16, 16)
		if err != nil || (r >= 0xdc00 && r <= 0xdfff) {
			return false
		}
		i += 4
		if r < 0xd800 || r > 0xdbff {
			continue
		}
		if i+6 >= len(raw) || raw[i+1] != '\\' || raw[i+2] != 'u' {
			return false
		}
		low, err := strconv.ParseUint(string(raw[i+3:i+7]), 16, 16)
		if err != nil || low < 0xdc00 || low > 0xdfff {
			return false
		}
		i += 6
	}
	return !inString
}

func readValue(d *json.Decoder, depth int) (any, error) {
	if depth > 64 {
		return nil, errWire
	}
	token, err := d.Token()
	if err != nil {
		return nil, err
	}
	delimiter, compound := token.(json.Delim)
	if !compound {
		return token, nil
	}
	switch delimiter {
	case '{':
		obj := make(map[string]any)
		for d.More() {
			key, err := d.Token()
			if err != nil {
				return nil, err
			}
			name, ok := key.(string)
			if _, duplicate := obj[name]; !ok || duplicate {
				return nil, errWire
			}
			value, err := readValue(d, depth+1)
			if err != nil {
				return nil, err
			}
			obj[name] = value
		}
		end, err := d.Token()
		if err != nil || end != json.Delim('}') {
			return nil, errWire
		}
		return obj, nil
	case '[':
		var values []any
		for d.More() {
			value, err := readValue(d, depth+1)
			if err != nil {
				return nil, err
			}
			values = append(values, value)
		}
		end, err := d.Token()
		if err != nil || end != json.Delim(']') {
			return nil, errWire
		}
		return values, nil
	default:
		return nil, errWire
	}
}

func exactShape(value any, fields ...string) (map[string]any, bool) {
	obj, ok := value.(map[string]any)
	if !ok || len(obj) != len(fields) {
		return nil, false
	}
	for _, field := range fields {
		if _, found := obj[field]; !found {
			return nil, false
		}
	}
	return obj, true
}

func positiveInt(value any) (int64, bool) {
	number, ok := value.(json.Number)
	if !ok {
		return 0, false
	}
	i, err := number.Int64()
	return i, err == nil && i > 0
}

func textFields(obj map[string]any, names ...string) bool {
	for _, name := range names {
		s, ok := obj[name].(string)
		if !ok || !validText(s) {
			return false
		}
	}
	return true
}

func decodeSpec(value any) (storage.NFSReachabilityObservationSpec, error) {
	var spec storage.NFSReachabilityObservationSpec
	obj, ok := exactShape(value, "contractVersion", "probeRef", "policyRef", "clusterPublicID", "endpointFingerprint",
		"node", "intervalStartedAt", "observedAt", "outcome")
	if !ok {
		return spec, errWire
	}
	version, validVersion := positiveInt(obj["contractVersion"])
	probe, probeShape := exactShape(obj["probeRef"], "name", "uid", "generation")
	policy, policyShape := exactShape(obj["policyRef"], "publicID", "revision")
	node, nodeShape := exactShape(obj["node"], "publicID", "name", "uid")
	_, generationOK := positiveInt(probe["generation"])
	_, revisionOK := positiveInt(policy["revision"])
	if !validVersion || version != 1 || !probeShape || !policyShape || !nodeShape || !generationOK || !revisionOK ||
		!textFields(probe, "name", "uid") || !textFields(policy, "publicID") || !textFields(node, "publicID", "name", "uid") ||
		!textFields(obj, "clusterPublicID", "endpointFingerprint", "intervalStartedAt", "observedAt", "outcome") {
		return spec, errWire
	}
	// Shape and scalar types have been checked before typed decoding; no
	// case-insensitive field matching, ignored fields, or defaulted omissions.
	raw, err := json.Marshal(obj)
	if err != nil {
		return spec, errWire
	}
	if err := json.Unmarshal(raw, &spec); err != nil {
		return spec, errWire
	}
	if spec.Outcome != "success" && spec.Outcome != "failure" && spec.Outcome != "timeout" {
		return spec, errWire
	}
	return spec, nil
}
