package placementread_test

import (
	"context"
	"encoding/json"
	"net/http"
	"os"
	"reflect"
	"testing"

	"gpustack.ai/gpustack/pkg/storageintent/placementread"
)

// Only the integration test knows a test token. Production credentials belong
// to the caller's preexisting authenticated transport, never this adapter.
type integrationBearerTransport struct {
	base  http.RoundTripper
	token string
}

func (t integrationBearerTransport) RoundTrip(req *http.Request) (*http.Response, error) {
	authenticated := req.Clone(req.Context())
	authenticated.Header.Set("Authorization", "Bearer "+t.token)
	return t.base.RoundTrip(authenticated)
}

func TestHTTPBackendReaderPythonIntegration(t *testing.T) {
	endpoint := os.Getenv("KRIXVON_READER_INTEGRATION_URL")
	if endpoint == "" {
		t.Skip("requires task-local real Python/PG/auth server; skipped is not cross-process evidence")
	}
	token := os.Getenv("KRIXVON_READER_INTEGRATION_TOKEN")
	var want placementread.CurrentInstanceBinding
	if token == "" || json.Unmarshal([]byte(os.Getenv("KRIXVON_READER_INTEGRATION_BINDING")), &want) != nil || want.InstancePublicID == "" || want.UID == "" {
		t.Fatal("incomplete task-local integration configuration")
	}
	client := &http.Client{Transport: integrationBearerTransport{base: http.DefaultTransport, token: token}}
	reader, err := placementread.NewHTTPBackendReader(placementread.HTTPBackendConfig{Enabled: true, BaseURL: endpoint, Client: client, AllowLoopbackHTTP: true})
	if err != nil {
		t.Fatal("integration client configuration rejected")
	}
	ctx := context.Background()
	byID, err := reader.ReadInstance(ctx, want.InstancePublicID)
	if err != nil {
		t.Fatalf("real Python current binding transport/decode error: %v", err)
	}
	if byID == nil {
		t.Fatal("real Python current binding returned HTTP 404")
	}
	if !reflect.DeepEqual(byID, &want) {
		actual, expected := reflect.ValueOf(*byID), reflect.ValueOf(want)
		for i := 0; i < actual.NumField(); i++ {
			if !reflect.DeepEqual(actual.Field(i).Interface(), expected.Field(i).Interface()) {
				t.Errorf("real Python current binding differs in field %s", actual.Type().Field(i).Name)
			}
		}
		t.FailNow()
	}
	byOwner, err := reader.ResolveInstance(ctx, want.Namespace, want.Name, want.UID)
	if err != nil || !reflect.DeepEqual(byOwner, &want) {
		t.Fatal("real Python reverse binding mismatch")
	}
	publication, err := reader.ReadPublication(ctx, want.InstancePublicID)
	if err != nil || publication.InstancePublicID != want.InstancePublicID || publication.RelationshipPublicID != want.RelationshipPublicID ||
		publication.ReservationState != "current" || publication.PublicationGeneration != want.PublicationGeneration || publication.Committed == nil ||
		publication.Committed.Spec.Phase != "Active" || publication.Effective == nil {
		t.Fatal("real Python current publication unavailable or inconsistent")
	}
	wrong, err := reader.ResolveInstance(ctx, want.Namespace, want.Name, want.UID+"-wrong")
	if err != nil || wrong != nil {
		t.Fatal("real Python wrong UID did not return absence")
	}
}
