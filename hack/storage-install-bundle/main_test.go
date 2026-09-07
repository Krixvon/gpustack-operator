package main

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"

	"sigs.k8s.io/yaml"
)

func TestGeneratedBundleContainsExactStorageCRDs(t *testing.T) {
	root := filepath.Clean(filepath.Join("..", ".."))
	output := filepath.Join(t.TempDir(), "storage-api-crds.yaml")
	command := exec.Command("go", "run", "./hack/storage-install-bundle", "-output", output)
	command.Dir = root
	if data, err := command.CombinedOutput(); err != nil {
		t.Fatalf("generate bundle: %v\n%s", err, data)
	}
	data, err := os.ReadFile(output)
	if err != nil {
		t.Fatal(err)
	}
	committed, err := os.ReadFile(filepath.Join(root, "deploy/gpustack-operator/chart/files/storage-api-crds.yaml"))
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(data, committed) {
		t.Fatal("committed storage API CRDs are not generator-exact")
	}
	digest := sha256.Sum256(data)
	if got, want := hex.EncodeToString(digest[:]), "8df5ada78ed673b7d8f3b51f94b5fc09a2bcac515e794d95ebc29e86c01ee30f"; got != want {
		t.Fatalf("canonical storage API digest %s, want %s", got, want)
	}
	parts := strings.Split(string(data), "---\n")
	if len(parts) != 5 {
		t.Fatalf("got %d CRDs", len(parts))
	}
	want := map[string]string{
		"nfsdetachintents.storage.gpustack.ai":            "Namespaced",
		"nfsreachabilityprobes.storage.gpustack.ai":       "Cluster",
		"nfsreachabilityobservations.storage.gpustack.ai": "Namespaced",
		"nfsplacementsnapshots.storage.gpustack.ai":       "Namespaced",
		"nfsunmountreceipts.storage.gpustack.ai":          "Namespaced",
	}
	for _, part := range parts {
		var object struct {
			Kind     string `yaml:"kind"`
			Metadata struct {
				Name string `yaml:"name"`
			} `yaml:"metadata"`
			Spec struct {
				Group string `yaml:"group"`
				Scope string `yaml:"scope"`
			} `yaml:"spec"`
		}
		if err := yaml.Unmarshal([]byte(part), &object); err != nil {
			t.Fatal(err)
		}
		if object.Kind != "CustomResourceDefinition" || object.Spec.Group != "storage.gpustack.ai" || want[object.Metadata.Name] != object.Spec.Scope {
			t.Fatalf("unexpected CRD %#v", object)
		}
		delete(want, object.Metadata.Name)
	}
	if len(want) != 0 {
		t.Fatalf("missing CRDs: %v", want)
	}
}
