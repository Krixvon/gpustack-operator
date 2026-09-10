package placementread_test

import (
	"compress/gzip"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"math"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"gpustack.ai/gpustack/pkg/storageintent/placementread"
)

const currentBindingJSON = `{"instancePublicID":"instance","relationshipPublicID":"relationship","namespace":"tenant","name":"instance","uid":"immutable-uid","resourceVersion":"opaque:β/0007","reservationState":"current","publicationGeneration":9223372036854775807}`

func TestHTTPBackendCurrentBinding(t *testing.T) {
	server := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodGet || r.URL.Path != "/v2/internal/nfs-placement/instances/instance" || r.URL.RawQuery != "" {
			t.Errorf("unexpected request: %s %s", r.Method, r.URL)
		}
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(currentBindingJSON))
	}))
	defer server.Close()
	reader, err := placementread.NewHTTPBackendReader(placementread.HTTPBackendConfig{
		Enabled: true, BaseURL: server.URL, Client: server.Client(),
	})
	if err != nil {
		t.Fatal(err)
	}
	got, err := reader.ReadInstance(context.Background(), "instance")
	if err != nil || got == nil || got.PublicationGeneration != math.MaxInt64 || got.ResourceVersion != "opaque:β/0007" {
		t.Fatalf("binding: %#v, %v", got, err)
	}
}

func TestHTTPBackendPublicationAndResolve(t *testing.T) {
	const publication = `{"instancePublicID":"instance","relationshipPublicID":"relationship","reservationState":"reserved","publicationGeneration":1,"pending":{"priorRevision":0,"priorDigest":"","candidateRevision":1,"candidateDigest":"aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"},"committed":null,"effective":null}`
	server := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		switch r.URL.Path {
		case "/v2/internal/nfs-placement/publications/instance":
			if r.Method != http.MethodGet {
				t.Error("publication must GET")
			}
			_, _ = w.Write([]byte(publication))
		case "/v2/internal/nfs-placement/instances/resolve":
			if r.Method != http.MethodPost {
				t.Error("resolve must POST")
			}
			var request map[string]string
			if json.NewDecoder(r.Body).Decode(&request) != nil || len(request) != 3 || request["namespace"] != "tenant" || request["name"] != "instance" || request["uid"] != "immutable-uid" {
				t.Errorf("unexpected lookup: %#v", request)
			}
			_, _ = w.Write([]byte(currentBindingJSON))
		default:
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	defer server.Close()
	reader, err := placementread.NewHTTPBackendReader(placementread.HTTPBackendConfig{Enabled: true, BaseURL: server.URL, Client: server.Client()})
	if err != nil {
		t.Fatal(err)
	}
	var contract placementread.BackendReader = reader
	got, err := contract.ReadPublication(context.Background(), "instance")
	if err != nil || got.Pending == nil || got.Pending.PriorRevision != 0 || got.Pending.PriorDigest != "" || got.Committed != nil || got.Effective != nil {
		t.Fatalf("reserved readback: %#v, %v", got, err)
	}
	binding, err := contract.ResolveInstance(context.Background(), "tenant", "instance", "immutable-uid")
	if err != nil || binding == nil || binding.UID != "immutable-uid" {
		t.Fatal(binding, err)
	}
	if got, err := contract.ReadInstance(context.Background(), "absent"); got != nil || err != nil {
		t.Fatal("binding 404", got, err)
	}
	if _, err := contract.ReadPublication(context.Background(), "absent"); err == nil {
		t.Fatal("publication 404 authorized")
	}
}

func TestHTTPBackendRejectsAmbiguousBinding(t *testing.T) {
	server := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(strings.Replace(currentBindingJSON, `"uid":"immutable-uid"`, `"uid":"other","uid":"immutable-uid"`, 1)))
	}))
	defer server.Close()
	reader, err := placementread.NewHTTPBackendReader(placementread.HTTPBackendConfig{Enabled: true, BaseURL: server.URL, Client: server.Client()})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := reader.ReadInstance(context.Background(), "instance"); err == nil {
		t.Fatal("duplicate authority fields accepted")
	}
}

func TestHTTPBackendWireDenials(t *testing.T) {
	cases := map[string]string{
		"duplicate":          strings.Replace(currentBindingJSON, `"uid":"immutable-uid"`, `"uid":"other","uid":"immutable-uid"`, 1),
		"unknown":            strings.Replace(currentBindingJSON, `{"instancePublicID"`, `{"approved":true,"instancePublicID"`, 1),
		"case folded":        strings.Replace(currentBindingJSON, `"uid":`, `"UID":`, 1),
		"missing":            strings.Replace(currentBindingJSON, `"uid":"immutable-uid",`, ``, 1),
		"numeric RV":         strings.Replace(currentBindingJSON, `"opaque:β/0007"`, `42`, 1),
		"overflow":           strings.Replace(currentBindingJSON, `9223372036854775807`, `9223372036854775808`, 1),
		"float":              strings.Replace(currentBindingJSON, `9223372036854775807`, `1.0`, 1),
		"bool":               strings.Replace(currentBindingJSON, `9223372036854775807`, `true`, 1),
		"zero":               strings.Replace(currentBindingJSON, `9223372036854775807`, `0`, 1),
		"negative":           strings.Replace(currentBindingJSON, `9223372036854775807`, `-1`, 1),
		"null":               strings.Replace(currentBindingJSON, `"immutable-uid"`, `null`, 1),
		"unpaired surrogate": strings.Replace(currentBindingJSON, `"immutable-uid"`, `"\ud800"`, 1),
		"control":            strings.Replace(currentBindingJSON, `"immutable-uid"`, `"a\u0000b"`, 1),
		"invalid UTF8":       strings.Replace(currentBindingJSON, `immutable-uid`, string([]byte{0xff}), 1),
		"wrong identity":     strings.Replace(currentBindingJSON, `"instancePublicID":"instance"`, `"instancePublicID":"different"`, 1),
		"trailing document":  currentBindingJSON + `{}`,
		"root null":          `null`,
	}
	for name, body := range cases {
		t.Run(name, func(t *testing.T) {
			server := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
				w.Header().Set("Content-Type", "application/json")
				_, _ = w.Write([]byte(body))
			}))
			defer server.Close()
			reader, err := placementread.NewHTTPBackendReader(placementread.HTTPBackendConfig{Enabled: true, BaseURL: server.URL, Client: server.Client()})
			if err != nil {
				t.Fatal(err)
			}
			if _, err := reader.ReadInstance(context.Background(), "instance"); err == nil {
				t.Fatal("malformed authority accepted")
			}
		})
	}
}

func TestHTTPBackendTransportDenials(t *testing.T) {
	for _, mode := range []string{"unauthorized", "forbidden", "unavailable", "redirect", "wrong content", "oversize", "gzip oversize", "slow headers", "slow body", "broken body"} {
		t.Run(mode, func(t *testing.T) {
			var calls atomic.Int32
			server := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				calls.Add(1)
				w.Header().Set("Content-Type", "application/json")
				switch mode {
				case "unauthorized":
					w.WriteHeader(http.StatusUnauthorized)
				case "forbidden":
					w.WriteHeader(http.StatusForbidden)
				case "unavailable":
					w.WriteHeader(http.StatusServiceUnavailable)
				case "redirect":
					http.Redirect(w, r, "/elsewhere", http.StatusTemporaryRedirect)
				case "wrong content":
					w.Header().Set("Content-Type", "text/html")
					_, _ = io.WriteString(w, currentBindingJSON)
				case "oversize":
					_, _ = io.WriteString(w, strings.Repeat(" ", placementread.HTTPBackendMaxResponseBytes+1))
				case "gzip oversize":
					w.Header().Set("Content-Encoding", "gzip")
					compressed := gzip.NewWriter(w)
					_, _ = io.WriteString(compressed, strings.Repeat(" ", placementread.HTTPBackendMaxResponseBytes+1))
					_ = compressed.Close()
				case "slow headers":
					<-r.Context().Done()
				case "slow body":
					w.WriteHeader(http.StatusOK)
					w.(http.Flusher).Flush()
					<-r.Context().Done()
				case "broken body":
					w.Header().Set("Content-Length", "2000")
					_, _ = io.WriteString(w, "{")
				}
			}))
			defer server.Close()
			reader, err := placementread.NewHTTPBackendReader(placementread.HTTPBackendConfig{Enabled: true, BaseURL: server.URL, Client: server.Client()})
			if err != nil {
				t.Fatal(err)
			}
			ctx, cancel := context.WithTimeout(context.Background(), 150*time.Millisecond)
			defer cancel()
			started := time.Now()
			if _, err := reader.ReadInstance(ctx, "instance"); err == nil {
				t.Fatal("transport failure accepted")
			}
			if calls.Load() != 1 {
				t.Fatalf("request retried/redirected: %d", calls.Load())
			}
			if time.Since(started) > time.Second {
				t.Fatal("caller deadline not enforced")
			}
		})
	}
}

func TestHTTPBackendFreshTransportAndLookupDenials(t *testing.T) {
	var calls atomic.Int32
	server := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		calls.Add(1)
		if r.Header.Get("Authorization") != "Bearer task-test-only" || r.Header.Get("Cookie") != "" {
			t.Error("configured transport authentication not preserved")
		}
		w.Header().Set("Content-Type", "application/json")
		_, _ = io.WriteString(w, currentBindingJSON)
	}))
	defer server.Close()
	client := server.Client()
	client.Transport = integrationBearerTransport{base: client.Transport, token: "task-test-only"}
	reader, err := placementread.NewHTTPBackendReader(placementread.HTTPBackendConfig{Enabled: true, BaseURL: server.URL, Client: client})
	if err != nil {
		t.Fatal(err)
	}
	for range 2 {
		if _, err = reader.ReadInstance(context.Background(), "instance"); err != nil {
			t.Fatal(err)
		}
	}
	if calls.Load() != 2 {
		t.Fatal("readback was cached")
	}
	for _, id := range []string{"", "..", "../other", "a?cluster=other", "a#b", "bad\n", "\xff"} {
		if _, err = reader.ReadInstance(context.Background(), id); err == nil {
			t.Fatal("unsafe lookup accepted")
		}
	}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if _, err = reader.ReadInstance(ctx, "instance"); err == nil {
		t.Fatal("cancellation ignored")
	}
	if calls.Load() != 2 {
		t.Fatal("invalid lookup made network request")
	}
	if _, err = reader.ResolveInstance(context.Background(), "tenant", "instance", "wrong-uid"); err == nil {
		t.Fatal("mismatched reverse binding accepted")
	}
	untrusted, err := placementread.NewHTTPBackendReader(placementread.HTTPBackendConfig{Enabled: true, BaseURL: server.URL, Client: &http.Client{Transport: http.DefaultTransport}})
	if err != nil {
		t.Fatal(err)
	}
	if _, err = untrusted.ReadInstance(context.Background(), "instance"); err == nil {
		t.Fatal("untrusted TLS server accepted")
	}
}

func TestHTTPBackendPublicationWireDenials(t *testing.T) {
	const terminal = `{"instancePublicID":"instance","relationshipPublicID":"relationship","reservationState":"terminal","publicationGeneration":2,"pending":null,"committed":{"spec":{"contractVersion":1,"instancePublicID":"instance","relationshipPublicID":"relationship","publicationGeneration":2,"placementRevision":2,"phase":"Terminal"},"candidateDigest":"aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"},"effective":null}`
	cases := map[string]string{
		"unknown committed":           strings.Replace(terminal, `"spec":`, `"approved":true,"spec":`, 1),
		"unknown nested":              strings.Replace(terminal, `"contractVersion":`, `"approved":true,"contractVersion":`, 1),
		"duplicate nested":            strings.Replace(terminal, `"contractVersion":1`, `"contractVersion":2,"contractVersion":1`, 1),
		"case nested":                 strings.Replace(terminal, `"contractVersion":`, `"ContractVersion":`, 1),
		"terminal Active fields":      strings.Replace(terminal, `"phase":"Terminal"`, `"phase":"Terminal","eligibleNodes":[]`, 1),
		"missing nullable":            strings.Replace(terminal, `,"effective":null`, ``, 1),
		"numeric nullable":            strings.Replace(terminal, `"effective":null`, `"effective":0`, 1),
		"nested overflow":             strings.Replace(terminal, `"placementRevision":2`, `"placementRevision":9223372036854775808`, 1),
		"wire prefix mismatch":        strings.Replace(terminal, `"candidateDigest":"a`, `"candidateDigest":"sha256:a`, 1),
		"committed identity mismatch": strings.Replace(terminal, `"contractVersion":1,"instancePublicID":"instance"`, `"contractVersion":1,"instancePublicID":"different"`, 1),
	}
	for name, body := range cases {
		t.Run(name, func(t *testing.T) {
			server := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
				w.Header().Set("Content-Type", "application/json")
				_, _ = io.WriteString(w, body)
			}))
			defer server.Close()
			reader, err := placementread.NewHTTPBackendReader(placementread.HTTPBackendConfig{Enabled: true, BaseURL: server.URL, Client: server.Client()})
			if err != nil {
				t.Fatal(err)
			}
			if _, err = reader.ReadPublication(context.Background(), "instance"); err == nil {
				t.Fatal("malformed publication accepted")
			}
		})
	}
	for _, body := range []string{terminal, `{"instancePublicID":"instance","relationshipPublicID":"relationship","reservationState":"reserved","publicationGeneration":0,"pending":null,"committed":null,"effective":null}`} {
		server := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			w.Header().Set("Content-Type", "application/json")
			_, _ = io.WriteString(w, body)
		}))
		reader, err := placementread.NewHTTPBackendReader(placementread.HTTPBackendConfig{Enabled: true, BaseURL: server.URL, Client: server.Client()})
		if err != nil {
			server.Close()
			t.Fatal(err)
		}
		_, err = reader.ReadPublication(context.Background(), "instance")
		server.Close()
		if err != nil {
			t.Fatal("safe non-Active readback refused", err)
		}
	}
}

func TestHTTPBackendTotalDeadline(t *testing.T) {
	var calls atomic.Int32
	server := httptest.NewTLSServer(http.HandlerFunc(func(_ http.ResponseWriter, r *http.Request) { calls.Add(1); <-r.Context().Done() }))
	defer server.Close()
	client := server.Client()
	client.Timeout = time.Minute
	reader, err := placementread.NewHTTPBackendReader(placementread.HTTPBackendConfig{Enabled: true, BaseURL: server.URL, Client: client})
	if err != nil {
		t.Fatal(err)
	}
	started := time.Now()
	if _, err = reader.ReadInstance(context.Background(), "instance"); err == nil {
		t.Fatal("unresponsive server accepted")
	}
	elapsed := time.Since(started)
	if elapsed < placementread.HTTPBackendTimeout-time.Second || elapsed > placementread.HTTPBackendTimeout+2*time.Second || calls.Load() != 1 {
		t.Fatalf("total deadline/retry bound violated: %v, calls=%d", elapsed, calls.Load())
	}
}

func TestHTTPBackendConfiguration(t *testing.T) {
	if got, err := placementread.NewHTTPBackendReader(placementread.HTTPBackendConfig{}); got != nil || err != nil {
		t.Fatal("default must remain off")
	}
	client := &http.Client{Transport: http.DefaultTransport}
	for _, base := range []string{"http://example.org", "https://user:secret@example.org", "https://example.org/path", "https://example.org?cluster=other", "https://example.org#fragment", "https://example.org?", "//example.org"} {
		if _, err := placementread.NewHTTPBackendReader(placementread.HTTPBackendConfig{Enabled: true, BaseURL: base, Client: client}); err == nil {
			t.Errorf("untrusted URL accepted: %s", base)
		}
	}
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_, _ = fmt.Fprint(w, currentBindingJSON)
	}))
	defer server.Close()
	if _, err := placementread.NewHTTPBackendReader(placementread.HTTPBackendConfig{Enabled: true, BaseURL: server.URL, Client: client}); err == nil {
		t.Fatal("loopback HTTP must be explicitly test-enabled")
	}
	r, err := placementread.NewHTTPBackendReader(placementread.HTTPBackendConfig{Enabled: true, BaseURL: server.URL, Client: client, AllowLoopbackHTTP: true})
	if err != nil {
		t.Fatal(err)
	}
	if _, err = r.ReadInstance(context.Background(), "instance"); err != nil {
		t.Fatal(err)
	}
	if client.CheckRedirect != nil || client.Timeout != 0 {
		t.Fatal("caller client mutated")
	}
}
