package terminaladmission

import (
	"bytes"
	"encoding/json"
	"errors"
	"io"
	"strconv"
	"strings"
	"unicode"
	"unicode/utf8"

	storage "gpustack.ai/gpustack/api/storageintent/v1alpha1"
)

func validText(s string) bool {
	if s == "" || !utf8.ValidString(s) || strings.TrimFunc(s, unicode.IsSpace) != s || len(s) > 255 {
		return false
	}
	for _, r := range s {
		if r < 33 || r == 127 {
			return false
		}
	}
	return true
}

func strictJSON(raw []byte) (map[string]any, error) {
	if !utf8.Valid(raw) || !validEscapedUnicode(raw) {
		return nil, errUnavailable
	}
	d := json.NewDecoder(bytes.NewReader(raw))
	d.UseNumber()
	value, err := readValue(d, 0)
	if err != nil {
		return nil, errUnavailable
	}
	if _, err = d.Token(); !errors.Is(err, io.EOF) {
		return nil, errUnavailable
	}
	obj, ok := value.(map[string]any)
	if !ok {
		return nil, errUnavailable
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
		return nil, errUnavailable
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
				return nil, errUnavailable
			}
			value, err := readValue(d, depth+1)
			if err != nil {
				return nil, err
			}
			obj[name] = value
		}
		end, err := d.Token()
		if err != nil || end != json.Delim('}') {
			return nil, errUnavailable
		}
		return obj, nil
	case '[':
		values := make([]any, 0)
		for d.More() {
			value, err := readValue(d, depth+1)
			if err != nil {
				return nil, err
			}
			values = append(values, value)
		}
		end, err := d.Token()
		if err != nil || end != json.Delim(']') {
			return nil, errUnavailable
		}
		return values, nil
	default:
		return nil, errUnavailable
	}
}

func exactShape(value any, fields ...string) (map[string]any, bool) {
	obj, ok := value.(map[string]any)
	if !ok || len(obj) != len(fields) {
		return nil, false
	}
	for _, field := range fields {
		if _, ok = obj[field]; !ok {
			return nil, false
		}
	}
	return obj, true
}

func decodeBinding(value any) (storage.NFSTerminalBinding, error) {
	var binding storage.NFSTerminalBinding
	obj, ok := exactShape(value, "contractVersion", "publicationGeneration", "leaseUID", "leaseResourceVersion",
		"fenceEpoch", "holderIdentity", "instancePublicID", "instanceUID", "relationshipPublicID", "pvUID",
		"ownerPodUIDs", "nodePublicID", "nodeUID")
	if !ok {
		return binding, errUnavailable
	}
	version, versionOK := positive(obj["contractVersion"])
	generation, generationOK := positive(obj["publicationGeneration"])
	epoch, epochOK := positive(obj["fenceEpoch"])
	for _, key := range []string{
		"leaseUID", "leaseResourceVersion", "holderIdentity", "instancePublicID", "instanceUID",
		"relationshipPublicID", "pvUID", "nodePublicID", "nodeUID",
	} {
		text, ok := obj[key].(string)
		if !ok || !validText(text) {
			return binding, errUnavailable
		}
	}
	uids, ok := obj["ownerPodUIDs"].([]any)
	if !ok {
		return binding, errUnavailable
	}
	previous := ""
	for _, value := range uids {
		uid, ok := value.(string)
		if !ok || !validText(uid) || uid <= previous {
			return binding, errUnavailable
		}
		previous = uid
	}
	if !versionOK || version != 1 || !generationOK || !epochOK {
		return binding, errUnavailable
	}
	raw, err := json.Marshal(obj)
	if err != nil || json.Unmarshal(raw, &binding) != nil || binding.OwnerPodUIDs == nil {
		return storage.NFSTerminalBinding{}, errUnavailable
	}
	binding.PublicationGeneration, binding.FenceEpoch = generation, epoch
	return binding, nil
}

func positive(value any) (int64, bool) {
	number, ok := value.(json.Number)
	if !ok {
		return 0, false
	}
	parsed, err := strconv.ParseInt(string(number), 10, 64)
	return parsed, err == nil && parsed > 0
}

func decodeCarrier(raw []byte, kind, name, namespace string, stored bool) (storage.NFSTerminalBinding, string, error) {
	obj, err := strictJSON(raw)
	if err != nil {
		return storage.NFSTerminalBinding{}, "", err
	}
	object, ok := exactShape(obj, "apiVersion", "kind", "metadata", "spec")
	metadata, metadataOK := object["metadata"].(map[string]any)
	if !ok || !metadataOK || object["apiVersion"] != storage.GroupVersion.String() || object["kind"] != kind ||
		metadata["name"] != name || metadata["namespace"] != namespace {
		return storage.NFSTerminalBinding{}, "", errUnavailable
	}
	for _, key := range []string{"finalizers", "ownerReferences"} {
		if value := metadata[key]; value != nil {
			values, ok := value.([]any)
			if !ok || len(values) != 0 {
				return storage.NFSTerminalBinding{}, "", errUnavailable
			}
		}
	}
	if metadata["deletionTimestamp"] != nil || metadata["deletionGracePeriodSeconds"] != nil || metadata["generateName"] != nil {
		return storage.NFSTerminalBinding{}, "", errUnavailable
	}
	uid, uidOK := metadata["uid"].(string)
	rv, rvOK := metadata["resourceVersion"].(string)
	if (stored && (!uidOK || !validText(uid) || !rvOK || !validText(rv))) ||
		(!stored && ((uidOK && uid != "") || (rvOK && rv != ""))) {
		return storage.NFSTerminalBinding{}, "", errUnavailable
	}
	if kind == intentKind {
		binding, err := decodeBinding(object["spec"])
		return binding, "", err
	}
	spec, ok := object["spec"].(map[string]any)
	if !ok || len(spec) != 14 {
		return storage.NFSTerminalBinding{}, "", errUnavailable
	}
	intentUID, ok := spec["intentUID"].(string)
	if !ok || !validText(intentUID) {
		return storage.NFSTerminalBinding{}, "", errUnavailable
	}
	delete(spec, "intentUID")
	binding, err := decodeBinding(spec)
	return binding, intentUID, err
}
