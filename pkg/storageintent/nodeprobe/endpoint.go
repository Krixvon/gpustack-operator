package nodeprobe

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"strings"
	"unicode"
	"unicode/utf8"

	meta "k8s.io/apimachinery/pkg/apis/meta/v1"

	workerclient "gpustack.ai/gpustack/pkg/kubeclients/kubernetes/typed/worker/v1"
)

var errUnavailable = errors.New("node probe capability unavailable")

// Endpoint retains exact projected options, including nil versus an empty list.
// It is private execution input and must never enter conditions/Observations.
type Endpoint struct {
	Server           string
	Share            string
	SubDirectory     *string
	MountPermissions *string
	MountOptions     []string
}

type PVTReadback struct {
	Name            string
	UID             string
	ResourceVersion string
	Fingerprint     string
	Endpoint        Endpoint
}

// PVTReader must directly read current worker API state, not cached intent.
type PVTReader interface {
	Read(context.Context, string) (PVTReadback, error)
}

// WorkerPVTReader uses the existing worker typed client's raw REST response to
// retain optional missing/null values and detect unknown NFS fields before the
// typed NFS struct can silently discard them. It adds no endpoint lookup route.
type WorkerPVTReader struct {
	Client workerclient.WorkerV1Interface
}

func (r WorkerPVTReader) Read(ctx context.Context, name string) (PVTReadback, error) {
	if r.Client == nil || r.Client.RESTClient() == nil {
		return PVTReadback{}, errUnavailable
	}
	raw, err := r.Client.RESTClient().Get().Resource("instancepersistentvolumetypes").Name(name).Do(ctx).Raw()
	if err != nil {
		return PVTReadback{}, errUnavailable
	}
	var body struct {
		APIVersion string          `json:"apiVersion"`
		Kind       string          `json:"kind"`
		Metadata   meta.ObjectMeta `json:"metadata"`
		Spec       struct {
			NFS json.RawMessage `json:"nfs"`
			S3  json.RawMessage `json:"s3"`
		} `json:"spec"`
	}
	if json.Unmarshal(raw, &body) != nil || body.APIVersion != "worker.gpustack.ai/v1" || body.Kind != "InstancePersistentVolumeType" ||
		body.Metadata.Name != name || body.Metadata.Namespace != "" || body.Metadata.UID == "" || body.Metadata.ResourceVersion == "" ||
		body.Metadata.DeletionTimestamp != nil || (len(body.Spec.S3) != 0 && !bytes.Equal(body.Spec.S3, []byte("null"))) {
		return PVTReadback{}, errUnavailable
	}
	endpoint, fingerprint, err := decodeEndpoint(body.Spec.NFS)
	if err != nil {
		return PVTReadback{}, err
	}
	return PVTReadback{
		Name: name, UID: string(body.Metadata.UID), ResourceVersion: body.Metadata.ResourceVersion,
		Endpoint: endpoint, Fingerprint: fingerprint,
	}, nil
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

func canonicalText(s string) string {
	return `"` + strings.NewReplacer(`\`, `\\`, `"`, `\"`).Replace(s) + `"`
}

func optionalText(value *string) string {
	if value == nil {
		return "null"
	}
	return canonicalText(*value)
}

func decodeEndpoint(raw []byte) (Endpoint, string, error) {
	var endpoint Endpoint
	var fields map[string]json.RawMessage
	if !utf8.Valid(raw) || json.Unmarshal(raw, &fields) != nil || fields == nil {
		return endpoint, "", errUnavailable
	}
	for name := range fields {
		if name != "server" && name != "share" && name != "subDirectory" && name != "mountPermissions" && name != "mountOptions" {
			return endpoint, "", errUnavailable
		}
	}
	for _, item := range []struct {
		name string
		dest *string
	}{{"server", &endpoint.Server}, {"share", &endpoint.Share}} {
		if json.Unmarshal(fields[item.name], item.dest) != nil || !validText(*item.dest) {
			return Endpoint{}, "", errUnavailable
		}
	}
	for _, item := range []struct {
		name string
		dest **string
	}{{"subDirectory", &endpoint.SubDirectory}, {"mountPermissions", &endpoint.MountPermissions}} {
		if value, found := fields[item.name]; found {
			if json.Unmarshal(value, item.dest) != nil || (*item.dest != nil && !validText(**item.dest)) {
				return Endpoint{}, "", errUnavailable
			}
		}
	}
	if value, found := fields["mountOptions"]; found {
		if json.Unmarshal(value, &endpoint.MountOptions) != nil {
			return Endpoint{}, "", errUnavailable
		}
	}
	options := "null"
	if endpoint.MountOptions != nil {
		parts := make([]string, len(endpoint.MountOptions))
		for i, option := range endpoint.MountOptions {
			if !validText(option) {
				return Endpoint{}, "", errUnavailable
			}
			parts[i] = canonicalText(option)
		}
		options = "[" + strings.Join(parts, ",") + "]"
	}
	canonical := `{"mountOptions":` + options + `,"mountPermissions":` + optionalText(endpoint.MountPermissions) +
		`,"server":` + canonicalText(endpoint.Server) + `,"share":` + canonicalText(endpoint.Share) +
		`,"subDirectory":` + optionalText(endpoint.SubDirectory) + `}`
	digest := sha256.Sum256([]byte("storage.gpustack.ai/NFSEndpoint/v1\x00" + canonical))
	return endpoint, "sha256:" + hex.EncodeToString(digest[:]), nil
}
