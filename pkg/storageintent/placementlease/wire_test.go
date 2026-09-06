package placementlease

import (
	"encoding/json"
	"os"
	"strings"
	"testing"
)

func TestSharedLeaseWireVectors(t *testing.T) {
	raw, err := os.ReadFile("testdata/nfs-placement-lease-v1.json")
	if err != nil {
		t.Fatal(err)
	}
	var fixture struct {
		Cases []struct {
			RequestResourceVersion string            `json:"requestResourceVersion"`
			RequestAnnotations     map[string]string `json:"requestAnnotations"`
			Acknowledgement        string            `json:"acknowledgement"`
		} `json:"cases"`
	}
	if err := json.Unmarshal(raw, &fixture); err != nil {
		t.Fatal(err)
	}
	if len(fixture.Cases) != 2 {
		t.Fatal("missing vectors")
	}
	for _, v := range fixture.Cases {
		t.Run(v.RequestResourceVersion, func(t *testing.T) {
			request, err := ParseRequestAnnotations(v.RequestAnnotations)
			if err != nil {
				t.Fatal(err)
			}
			ack, err := DecodeAcknowledgement(v.Acknowledgement)
			if err != nil {
				t.Fatal(err)
			}
			if ack.RequestResourceVersion != v.RequestResourceVersion || ack.FenceEpoch != request.FenceEpoch || ack.RequestID != request.RequestID || ack.TargetPublicationGeneration != request.TargetPublicationGeneration {
				t.Fatal("vector lost exact bytes/integers")
			}
			got, err := EncodeAcknowledgement(ack)
			if err != nil || got != v.Acknowledgement {
				t.Fatal("wire drift")
			}
		})
	}
}

func TestWireRejectsNoncanonicalInputs(t *testing.T) {
	a := Acknowledgement{"backend-publisher/id", 1, "lease", "pod", "request", "0042", 1}
	raw, err := EncodeAcknowledgement(a)
	if err != nil {
		t.Fatal(err)
	}
	for _, bad := range []string{
		raw + " ", strings.Replace(raw, `"fenceEpoch":1`, `"fenceEpoch":1.0`, 1), strings.Replace(raw, `"fenceEpoch":1`, `"fenceEpoch":true`, 1),
		strings.Replace(raw, `"fenceEpoch":1`, `"fenceEpoch":9223372036854775808`, 1), strings.Replace(raw, `"fenceEpoch":1`, `"fenceEpoch":1,"fenceEpoch":1`, 1),
		strings.Replace(raw, `"leaseUID"`, `"leaseUid"`, 1), strings.Replace(raw, `"request"`, `"\u0072equest"`, 1), strings.Replace(raw, `"lease"`, `"\ud800"`, 1),
		strings.Replace(raw, `"fenceEpoch":1`, `"unknown":1,"fenceEpoch":1`, 1),
	} {
		if _, err := DecodeAcknowledgement(bad); err == nil {
			t.Fatal("accepted alternate tuple")
		}
	}
	for _, bad := range []string{"0", "01", "+1", "1.0", "9223372036854775808"} {
		if _, err := ParseRequestAnnotations(map[string]string{EpochKey: bad, GenerationKey: "1", RequestIDKey: "request"}); err == nil {
			t.Fatal("accepted noncanonical version")
		}
	}
	a.RequestID = "請求<&>/\u2028\u2029/end"
	raw, err = EncodeAcknowledgement(a)
	if err != nil || strings.Contains(raw, `\u`) || strings.Contains(raw, `\/`) {
		t.Fatal("escaped wire")
	}
}
