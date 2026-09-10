// Package placementlease implements the default-off placement Lease protocol.
// Wire data alone never establishes live holder, leader or drain authority.
package placementlease

import (
	"encoding/json"
	"errors"
	"strconv"
	"strings"
	"unicode"
	"unicode/utf8"
)

const (
	EpochKey      = "storage.gpustack.ai/fence-epoch"
	RequestIDKey  = "storage.gpustack.ai/drain-request-id"
	GenerationKey = "storage.gpustack.ai/target-publication-generation"
	AckKey        = "storage.gpustack.ai/drain-ack"
)

var errUnavailable = errors.New("placement Lease authority unavailable")

type Acknowledgement struct {
	BackendHolderIdentity       string `json:"backendHolderIdentity"`
	FenceEpoch                  int64  `json:"fenceEpoch"`
	LeaseUID                    string `json:"leaseUID"`
	OperatorPodUID              string `json:"operatorPodUID"`
	RequestID                   string `json:"requestID"`
	RequestResourceVersion      string `json:"requestResourceVersion"`
	TargetPublicationGeneration int64  `json:"targetPublicationGeneration"`
}

type Request struct {
	FenceEpoch, TargetPublicationGeneration int64
	RequestID                               string
}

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
func quote(s string) string { return `"` + strings.NewReplacer(`\`, `\\`, `"`, `\"`).Replace(s) + `"` }

func EncodeAcknowledgement(a Acknowledgement) (string, error) {
	if !strings.HasPrefix(a.BackendHolderIdentity, "backend-publisher/") ||
		!validText(strings.TrimPrefix(a.BackendHolderIdentity, "backend-publisher/")) ||
		!validText(a.BackendHolderIdentity) || !validText(a.LeaseUID) || !validText(a.OperatorPodUID) ||
		!validText(a.RequestID) || !validText(a.RequestResourceVersion) ||
		a.FenceEpoch < 1 || a.TargetPublicationGeneration < 1 {
		return "", errUnavailable
	}
	return `{"backendHolderIdentity":` + quote(a.BackendHolderIdentity) + `,"fenceEpoch":` + strconv.FormatInt(a.FenceEpoch, 10) +
		`,"leaseUID":` + quote(a.LeaseUID) + `,"operatorPodUID":` + quote(a.OperatorPodUID) + `,"requestID":` + quote(a.RequestID) +
		`,"requestResourceVersion":` + quote(a.RequestResourceVersion) +
		`,"targetPublicationGeneration":` + strconv.FormatInt(a.TargetPublicationGeneration, 10) + `}`, nil
}

func DecodeAcknowledgement(raw string) (Acknowledgement, error) {
	var a Acknowledgement
	if json.Unmarshal([]byte(raw), &a) != nil {
		return a, errUnavailable
	}
	canonical, err := EncodeAcknowledgement(a)
	// Canonical equality also rejects duplicates, unknown/case-folded keys,
	// escaped Unicode/slashes, invalid Unicode replacement and alternate JSON.
	if err != nil || canonical != raw {
		return Acknowledgement{}, errUnavailable
	}
	return a, nil
}

func RequestAnnotations(r Request) (map[string]string, error) {
	if r.FenceEpoch < 1 || r.TargetPublicationGeneration < 1 || !validText(r.RequestID) {
		return nil, errUnavailable
	}
	return map[string]string{
		EpochKey:      strconv.FormatInt(r.FenceEpoch, 10),
		GenerationKey: strconv.FormatInt(r.TargetPublicationGeneration, 10), RequestIDKey: r.RequestID,
	}, nil
}

func ParseRequestAnnotations(m map[string]string) (Request, error) {
	if len(m) != 3 {
		return Request{}, errUnavailable
	}
	epoch, e := strconv.ParseInt(m[EpochKey], 10, 64)
	generation, g := strconv.ParseInt(m[GenerationKey], 10, 64)
	r := Request{epoch, generation, m[RequestIDKey]}
	canonical, err := RequestAnnotations(r)
	if e != nil || g != nil || err != nil {
		return Request{}, errUnavailable
	}
	for k, v := range canonical {
		if m[k] != v {
			return Request{}, errUnavailable
		}
	}
	return r, nil
}

func selectedRequest(annotations map[string]string) (Request, error) {
	return ParseRequestAnnotations(map[string]string{
		EpochKey:      annotations[EpochKey],
		GenerationKey: annotations[GenerationKey], RequestIDKey: annotations[RequestIDKey],
	})
}
