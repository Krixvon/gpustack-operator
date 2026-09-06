package nodeprobe

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"testing"

	"k8s.io/client-go/rest"

	workerclient "gpustack.ai/gpustack/pkg/kubeclients/kubernetes/typed/worker/v1"
)

func TestSharedEndpointFingerprint(t *testing.T) {
	data, err := os.ReadFile("testdata/nfs-endpoint-v1.json")
	if err != nil {
		t.Fatal(err)
	}
	var fixture struct {
		Domain  string `json:"domain"`
		Vectors []struct {
			ProjectedNFS  json.RawMessage `json:"projectedNFS"`
			CanonicalJSON string          `json:"canonicalJSON"`
			Fingerprint   string          `json:"fingerprint"`
		} `json:"vectors"`
	}
	if err := json.Unmarshal(data, &fixture); err != nil {
		t.Fatal(err)
	}
	if len(fixture.Vectors) != 2 {
		t.Fatal("missing vectors")
	}
	for i, vector := range fixture.Vectors {
		t.Run(fmt.Sprint(i), func(t *testing.T) {
			_, got, err := decodeEndpoint(vector.ProjectedNFS)
			digest := sha256.Sum256([]byte(fixture.Domain + vector.CanonicalJSON))
			if err != nil || got != vector.Fingerprint || got != "sha256:"+hex.EncodeToString(digest[:]) {
				t.Fatalf("fingerprint mismatch: %v", err)
			}
		})
	}
	_, missing, err := decodeEndpoint([]byte(`{"server":"nfs","share":"/a"}`))
	if err != nil {
		t.Fatal(err)
	}
	_, explicitNull, _ := decodeEndpoint([]byte(`{"server":"nfs","share":"/a","mountOptions":null}`))
	_, empty, _ := decodeEndpoint([]byte(`{"server":"nfs","share":"/a","mountOptions":[]}`))
	_, ab, _ := decodeEndpoint([]byte(`{"server":"nfs","share":"/a","mountOptions":["a","b"]}`))
	_, ba, _ := decodeEndpoint([]byte(`{"server":"nfs","share":"/a","mountOptions":["b","a"]}`))
	if missing != explicitNull || empty == missing || ab == ba {
		t.Fatal("lost exact optional/ordered semantics")
	}
	if canonicalText("<&>\u2028\u2029") != "\"<&>\u2028\u2029\"" {
		t.Fatal("HTML/Unicode escaping changed wire")
	}
}

func TestEndpointRejectsUnsupportedOrInvalidFields(t *testing.T) {
	for i, raw := range []string{
		`null`, `{}`, `{"server":"nfs","share":"/a","password":"secret"}`,
		`{"server":null,"share":"/a"}`, `{"server":" nfs","share":"/a"}`,
		`{"server":"nfs","share":"/a","subDirectory":""}`,
		`{"server":"nfs","share":"/a","mountOptions":[null]}`,
		`{"server":"nfs","share":"/a","mountOptions":["hard\n"]}`,
		`{"server":"nfs","share":"/a","mountPermissions":7}`,
	} {
		t.Run(fmt.Sprint(i), func(t *testing.T) {
			if _, _, err := decodeEndpoint([]byte(raw)); err == nil {
				t.Fatal("accepted invalid projection")
			}
		})
	}
}

func TestWorkerPVTReaderUsesActualTypedRouteAndCurrentMetadata(t *testing.T) {
	valid := `{"apiVersion":"worker.gpustack.ai/v1","kind":"InstancePersistentVolumeType","metadata":{"name":"pvt-a","uid":"uid-a","resourceVersion":"7"},"spec":{"nfs":{"server":"nfs","share":"/a"}}}`
	for _, scenario := range []string{"valid", "wrong-kind", "uid-missing", "unknown-nfs", "s3", "api-error"} {
		t.Run(scenario, func(t *testing.T) {
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, request *http.Request) {
				if request.Method != http.MethodGet || request.URL.Path != "/apis/worker.gpustack.ai/v1/instancepersistentvolumetypes/pvt-a" || request.URL.RawQuery != "" {
					t.Errorf("wrong direct route %s", request.URL)
				}
				body := valid
				switch scenario {
				case "wrong-kind":
					body = strings.ReplaceAll(body, "InstancePersistentVolumeType", "Other")
				case "uid-missing":
					body = strings.ReplaceAll(body, `"uid":"uid-a",`, "")
				case "unknown-nfs":
					body = strings.ReplaceAll(body, `"server":"nfs"`, `"server":"nfs","password":"secret"`)
				case "s3":
					body = strings.ReplaceAll(body, `"nfs":`, `"s3":{},"nfs":`)
				case "api-error":
					w.WriteHeader(http.StatusServiceUnavailable)
					return
				}
				w.Header().Set("Content-Type", "application/json")
				_, _ = w.Write([]byte(body))
			}))
			defer server.Close()
			client, err := workerclient.NewForConfig(&rest.Config{Host: server.URL})
			if err != nil {
				t.Fatal(err)
			}
			got, err := (WorkerPVTReader{Client: client}).Read(context.Background(), "pvt-a")
			if scenario == "valid" {
				if err != nil || got.UID != "uid-a" || got.ResourceVersion != "7" || got.Endpoint.MountOptions != nil {
					t.Fatalf("bad readback: %v", err)
				}
			} else if err == nil || err.Error() != "node probe capability unavailable" {
				t.Fatal("failure must be closed and redacted")
			}
		})
	}
}
