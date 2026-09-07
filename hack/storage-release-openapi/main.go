// Command storage-release-openapi emits the canonical storage CRD OpenAPI document.
package main

import (
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"os"
	"path/filepath"
	"regexp"

	apiextv1 "k8s.io/apiextensions-apiserver/pkg/apis/apiextensions/v1"

	storage "gpustack.ai/gpustack/api/storageintent/v1alpha1"
)

var canonicalVersion = regexp.MustCompile(`^[A-Za-z0-9][A-Za-z0-9._+-]{0,127}$`)

type openAPIDocument struct {
	OpenAPI    string            `json:"openapi"`
	Info       openAPIInfo       `json:"info"`
	Paths      map[string]any    `json:"paths"`
	Components openAPIComponents `json:"components"`
}

type openAPIInfo struct {
	Title   string `json:"title"`
	Version string `json:"version"`
}

type openAPIComponents struct {
	Schemas map[string]*apiextv1.JSONSchemaProps `json:"schemas"`
}

func documentBytes(version string) ([]byte, error) {
	if !canonicalVersion.MatchString(version) {
		return nil, errors.New("version is not canonical")
	}
	schemas := make(map[string]*apiextv1.JSONSchemaProps)
	for _, crd := range storage.GetCustomResourceDefinitions() {
		for _, apiVersion := range crd.Spec.Versions {
			if apiVersion.Schema == nil || apiVersion.Schema.OpenAPIV3Schema == nil {
				return nil, fmt.Errorf("%s/%s has no OpenAPI schema", crd.Name, apiVersion.Name)
			}
			// OpenAPI 3.0 component keys may only contain letters, digits,
			// periods, underscores and hyphens. Keep the group/version/kind
			// identity while using a standards-compliant separator.
			name := crd.Spec.Group + "." + apiVersion.Name + "." + crd.Spec.Names.Kind
			if _, exists := schemas[name]; exists {
				return nil, fmt.Errorf("duplicate OpenAPI schema %s", name)
			}
			schemas[name] = apiVersion.Schema.OpenAPIV3Schema.DeepCopy()
		}
	}
	document := openAPIDocument{
		OpenAPI: "3.0.3",
		Info: openAPIInfo{
			Title:   "GPUStack storage.gpustack.ai",
			Version: version,
		},
		Paths: map[string]any{},
		Components: openAPIComponents{
			Schemas: schemas,
		},
	}
	data, err := json.Marshal(document)
	if err != nil {
		return nil, err
	}
	return append(data, '\n'), nil
}

func writeAtomic(path string, data []byte) error {
	directory := filepath.Dir(path)
	file, err := os.CreateTemp(directory, ".storage-openapi-*")
	if err != nil {
		return err
	}
	temporary := file.Name()
	defer os.Remove(temporary)
	if err := file.Chmod(0o644); err != nil {
		file.Close()
		return err
	}
	if _, err := file.Write(data); err != nil {
		file.Close()
		return err
	}
	if err := file.Sync(); err != nil {
		file.Close()
		return err
	}
	if err := file.Close(); err != nil {
		return err
	}
	return os.Rename(temporary, path)
}

func main() {
	output := flag.String("output", "", "write canonical OpenAPI JSON to this path")
	version := flag.String("version", "", "exact paired release version")
	flag.Parse()
	if *output == "" || *version == "" {
		fmt.Fprintln(os.Stderr, "-output and -version are required")
		os.Exit(2)
	}
	data, err := documentBytes(*version)
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
	if err := writeAtomic(*output, data); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}
