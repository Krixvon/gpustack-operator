// Command storage-install-bundle materializes the generated storage CRDs as a
// deterministic YAML bundle for external installers.
package main

import (
	"bytes"
	"encoding/json"
	"flag"
	"fmt"
	"os"
	"sort"

	"sigs.k8s.io/yaml"

	storage "gpustack.ai/gpustack/api/storageintent/v1alpha1"
)

func main() {
	output := flag.String("output", "", "write the generated bundle to this path")
	flag.Parse()
	if *output == "" {
		fmt.Fprintln(os.Stderr, "-output is required")
		os.Exit(2)
	}

	definitions := storage.GetCustomResourceDefinitions()
	keys := make([]string, 0, len(definitions))
	for key := range definitions {
		keys = append(keys, key)
	}
	sort.Strings(keys)

	var bundle bytes.Buffer
	bundle.WriteString("# Code generated from api/storageintent/v1alpha1; DO NOT EDIT.\n")
	for index, key := range keys {
		if index > 0 {
			bundle.WriteString("---\n")
		}
		jsonData, err := json.Marshal(definitions[key])
		if err != nil {
			fmt.Fprintf(os.Stderr, "encode %s: %v\n", key, err)
			os.Exit(1)
		}
		var manifest map[string]any
		if err := json.Unmarshal(jsonData, &manifest); err != nil {
			fmt.Fprintf(os.Stderr, "decode %s: %v\n", key, err)
			os.Exit(1)
		}
		// Status is API-server-owned and is never part of an install request.
		delete(manifest, "status")
		// Sign the deterministic API-server defaults explicitly, so direct
		// readback can compare the entire spec without ignoring these fields.
		spec, ok := manifest["spec"].(map[string]any)
		if !ok {
			fmt.Fprintf(os.Stderr, "CRD %s has no spec object\n", key)
			os.Exit(1)
		}
		if _, exists := spec["conversion"]; !exists {
			spec["conversion"] = map[string]any{"strategy": "None"}
		}
		if _, exists := spec["preserveUnknownFields"]; !exists {
			spec["preserveUnknownFields"] = false
		}
		data, err := yaml.Marshal(manifest)
		if err != nil {
			fmt.Fprintf(os.Stderr, "marshal %s: %v\n", key, err)
			os.Exit(1)
		}
		bundle.Write(data)
	}
	if err := os.WriteFile(*output, bundle.Bytes(), 0o600); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}
