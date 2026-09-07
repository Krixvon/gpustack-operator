package main

import (
	"bytes"
	"encoding/json"
	"regexp"
	"testing"
)

func TestDocumentIsCanonicalStorageOpenAPIJSON(t *testing.T) {
	first, err := documentBytes("v3.0.0")
	if err != nil {
		t.Fatal(err)
	}
	second, err := documentBytes("v3.0.0")
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(first, second) || !bytes.HasSuffix(first, []byte("\n")) {
		t.Fatal("OpenAPI output is not deterministic canonical JSON")
	}
	var document openAPIDocument
	if err := json.Unmarshal(first, &document); err != nil {
		t.Fatal(err)
	}
	if document.OpenAPI != "3.0.3" || document.Info.Version != "v3.0.0" || len(document.Paths) != 0 {
		t.Fatalf("unexpected OpenAPI envelope: %#v", document)
	}
	want := map[string]bool{
		"storage.gpustack.ai.v1alpha1.NFSDetachIntent":            true,
		"storage.gpustack.ai.v1alpha1.NFSPlacementSnapshot":       true,
		"storage.gpustack.ai.v1alpha1.NFSReachabilityObservation": true,
		"storage.gpustack.ai.v1alpha1.NFSReachabilityProbe":       true,
		"storage.gpustack.ai.v1alpha1.NFSUnmountReceipt":          true,
	}
	if len(document.Components.Schemas) != len(want) {
		t.Fatalf("got %d schemas, want %d", len(document.Components.Schemas), len(want))
	}
	for name, schema := range document.Components.Schemas {
		if !regexp.MustCompile(`^[A-Za-z0-9._-]+$`).MatchString(name) || !want[name] || schema == nil || schema.Type != "object" {
			t.Fatalf("unexpected storage schema %q: %#v", name, schema)
		}
	}
}

func TestDocumentRejectsNoncanonicalVersion(t *testing.T) {
	if _, err := documentBytes("version with spaces"); err == nil {
		t.Fatal("noncanonical version was accepted")
	}
}
