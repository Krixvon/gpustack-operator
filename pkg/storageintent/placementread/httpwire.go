package placementread

import (
	"bytes"
	"encoding/json"
	"io"
	"reflect"
	"regexp"
	"strconv"
	"strings"
	"unicode/utf8"

	storage "gpustack.ai/gpustack/api/storageintent/v1alpha1"
	"gpustack.ai/gpustack/pkg/storageintent/placementadmission"
)

// validateWireShape is case-sensitive and presence-sensitive, unlike encoding/json
// struct matching. It never converts JSON numbers through float64. The concrete
// transport types and existing storage types define the allowed keys.
func validateWireShape(value any, typ reflect.Type) bool {
	if typ.Kind() == reflect.Pointer {
		return value == nil || validateWireShape(value, typ.Elem())
	}
	switch typ.Kind() {
	case reflect.Struct:
		obj, ok := value.(map[string]any)
		if !ok {
			return false
		}
		fields := make(map[string]reflect.Type)
		for i := 0; i < typ.NumField(); i++ {
			f := typ.Field(i)
			tag := strings.Split(f.Tag.Get("json"), ",")
			if tag[0] == "-" || tag[0] == "" {
				continue
			}
			fields[tag[0]] = f.Type
			v, exists := obj[tag[0]]
			optional := len(tag) > 1 && tag[1] == "omitempty"
			if (!exists && !optional) || (exists && !validateWireShape(v, f.Type)) {
				return false
			}
		}
		for name := range obj {
			if _, ok := fields[name]; !ok {
				return false
			}
		}
		return true
	case reflect.Slice:
		values, ok := value.([]any)
		if !ok {
			return false
		}
		for _, v := range values {
			if !validateWireShape(v, typ.Elem()) {
				return false
			}
		}
		return true
	case reflect.String:
		_, ok := value.(string)
		return ok
	case reflect.Int32, reflect.Int64:
		v, ok := value.(json.Number)
		if !ok {
			return false
		}
		n, err := strconv.ParseInt(string(v), 10, typ.Bits())
		return err == nil && n >= 0 && strconv.FormatInt(n, 10) == string(v)
	default:
		return false
	}
}

func decodeWire(raw []byte, target any) (map[string]any, error) {
	obj, err := strictJSON(raw)
	if err != nil || !validateWireShape(obj, reflect.TypeOf(target).Elem()) || json.Unmarshal(raw, target) != nil {
		return nil, ErrUnavailable
	}
	return obj, nil
}

func decodeBinding(raw []byte) (*CurrentInstanceBinding, error) {
	var binding CurrentInstanceBinding
	if _, err := decodeWire(raw, &binding); err != nil || !lookupText(binding.InstancePublicID) || !lookupText(binding.RelationshipPublicID) ||
		!lookupText(binding.Namespace) || !lookupText(binding.Name) || !lookupText(binding.UID) || !lookupText(binding.ResourceVersion) ||
		binding.ReservationState != "current" || binding.PublicationGeneration <= 0 {
		return nil, ErrUnavailable
	}
	return &binding, nil
}

// Wire types deliberately spell every JSON key; the authority interfaces have
// no transport tags and must not rely on case-insensitive Go field matching.
type publicationWire struct {
	InstancePublicID      string         `json:"instancePublicID"`
	RelationshipPublicID  string         `json:"relationshipPublicID"`
	ReservationState      string         `json:"reservationState"`
	PublicationGeneration int64          `json:"publicationGeneration"`
	Pending               *pendingWire   `json:"pending"`
	Committed             *committedWire `json:"committed"`
	Effective             *effectiveWire `json:"effective"`
}
type pendingWire struct {
	PriorRevision     int64  `json:"priorRevision"`
	PriorDigest       string `json:"priorDigest"`
	CandidateRevision int64  `json:"candidateRevision"`
	CandidateDigest   string `json:"candidateDigest"`
}
type committedWire struct {
	Spec            storage.NFSPlacementSnapshotSpec `json:"spec"`
	CandidateDigest string                           `json:"candidateDigest"`
}
type effectiveWire struct {
	Now                 string                     `json:"now"`
	ClusterPublicID     string                     `json:"clusterPublicID"`
	PodBinding          storage.NFSPodBinding      `json:"podBinding"`
	PolicyRef           storage.NFSPolicyReference `json:"policyRef"`
	ProbeRef            storage.NFSProbeReference  `json:"probeRef"`
	EndpointFingerprint string                     `json:"endpointFingerprint"`
	EligibleNodes       []storage.NFSEligibleNode  `json:"eligibleNodes"`
}

var candidateDigestPattern = regexp.MustCompile(`^[0-9a-f]{64}$`)

func decodePublication(raw []byte) (placementadmission.PublicationReadback, error) {
	var wire publicationWire
	var out placementadmission.PublicationReadback
	obj, err := decodeWire(raw, &wire)
	if err != nil || !lookupText(wire.InstancePublicID) || !lookupText(wire.RelationshipPublicID) {
		return out, ErrUnavailable
	}
	switch wire.ReservationState {
	case "reserved", "current", "aborted", "terminal":
	default:
		return out, ErrUnavailable
	}
	// A newly reserved durable identity has generation zero before its first
	// publication. This cannot be returned as a current Instance binding.
	out.InstancePublicID, out.RelationshipPublicID = wire.InstancePublicID, wire.RelationshipPublicID
	out.ReservationState, out.PublicationGeneration = wire.ReservationState, wire.PublicationGeneration
	if p := wire.Pending; p != nil {
		if p.CandidateRevision <= p.PriorRevision || p.CandidateRevision-p.PriorRevision != 1 || !candidateDigestPattern.MatchString(p.CandidateDigest) ||
			(p.PriorRevision == 0 && p.PriorDigest != "") || (p.PriorRevision > 0 && !candidateDigestPattern.MatchString(p.PriorDigest)) {
			return placementadmission.PublicationReadback{}, ErrUnavailable
		}
		out.Pending = &placementadmission.PendingRecord{
			PriorRevision: p.PriorRevision, PriorDigest: p.PriorDigest,
			CandidateRevision: p.CandidateRevision, CandidateDigest: p.CandidateDigest,
		}
	}
	if c := wire.Committed; c != nil {
		spec := obj["committed"].(map[string]any)["spec"].(map[string]any)
		base := []string{"contractVersion", "instancePublicID", "relationshipPublicID", "publicationGeneration", "placementRevision", "phase"}
		if c.Spec.Phase == "Active" {
			base = append(base, "podBinding", "policyRef", "probeRef", "endpointFingerprint", "eligibleNodes")
		}
		if c.Spec.Phase != "Active" && c.Spec.Phase != "Terminal" {
			return placementadmission.PublicationReadback{}, ErrUnavailable
		}
		if len(spec) != len(base) || c.Spec.ContractVersion != 1 || c.Spec.PublicationGeneration <= 0 ||
			c.Spec.InstancePublicID != wire.InstancePublicID || c.Spec.RelationshipPublicID != wire.RelationshipPublicID ||
			!candidateDigestPattern.MatchString(c.CandidateDigest) {
			return placementadmission.PublicationReadback{}, ErrUnavailable
		}
		for _, name := range base {
			if _, ok := spec[name]; !ok {
				return placementadmission.PublicationReadback{}, ErrUnavailable
			}
		}
		out.Committed = &placementadmission.CommittedRecord{Spec: c.Spec, CandidateDigest: c.CandidateDigest}
	}
	if e := wire.Effective; e != nil {
		if !lookupText(e.Now) || !lookupText(e.ClusterPublicID) || len(e.EligibleNodes) == 0 || e.PolicyRef.Revision <= 0 || e.ProbeRef.Generation <= 0 {
			return placementadmission.PublicationReadback{}, ErrUnavailable
		}
		out.Effective = &placementadmission.EffectiveReadback{
			Now: e.Now, ClusterPublicID: e.ClusterPublicID, PodBinding: e.PodBinding, PolicyRef: e.PolicyRef, ProbeRef: e.ProbeRef,
			EndpointFingerprint: e.EndpointFingerprint, EligibleNodes: e.EligibleNodes,
		}
	}
	return out, nil
}

// strictJSON rejects duplicate keys and invalid Unicode instead of silently
// choosing the last value or replacing malformed bytes from the remote server.
func strictJSON(raw []byte) (map[string]any, error) {
	if !utf8.Valid(raw) || !validEscapedUnicode(raw) {
		return nil, ErrUnavailable
	}
	d := json.NewDecoder(bytes.NewReader(raw))
	d.UseNumber()
	value, err := readValue(d, 0)
	if err != nil {
		return nil, ErrUnavailable
	}
	if _, err := d.Token(); err != io.EOF {
		return nil, ErrUnavailable
	}
	obj, ok := value.(map[string]any)
	if !ok {
		return nil, ErrUnavailable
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
		return nil, ErrUnavailable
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
				return nil, ErrUnavailable
			}
			value, err := readValue(d, depth+1)
			if err != nil {
				return nil, err
			}
			obj[name] = value
		}
		end, err := d.Token()
		if err != nil || end != json.Delim('}') {
			return nil, ErrUnavailable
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
			return nil, ErrUnavailable
		}
		return values, nil
	default:
		return nil, ErrUnavailable
	}
}
