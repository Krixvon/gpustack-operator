package topologyidentity

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"unicode"
)

const credentialMaxBytes = 4096

type BackendClient struct {
	base       *url.URL
	credential string
	client     *http.Client
}

func NewBackendClient(baseURL, credentialFile string, client *http.Client) (*BackendClient, error) {
	base, err := url.Parse(baseURL)
	if err != nil || base.Scheme != "https" || base.Host == "" || base.User != nil || base.RawQuery != "" || base.Fragment != "" || base.Path != "" {
		return nil, errors.New("topology Backend origin unavailable")
	}
	if !filepath.IsAbs(credentialFile) || filepath.Clean(credentialFile) != credentialFile {
		return nil, errors.New("topology Backend credential unavailable")
	}
	if _, err := readCredential(credentialFile); err != nil {
		return nil, err
	}
	if client == nil {
		return nil, errors.New("topology Backend client unavailable")
	}
	transport := *client
	transport.CheckRedirect = func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }
	return &BackendClient{base: base, credential: credentialFile, client: &transport}, nil
}

func readCredential(path string) (string, error) {
	raw, err := os.ReadFile(path)
	value := strings.TrimSpace(string(raw))
	if err != nil || len(raw) == 0 || len(raw) > credentialMaxBytes || value == "" ||
		(value != string(raw) && value+"\n" != string(raw)) ||
		strings.IndexFunc(value, func(r rune) bool { return unicode.IsControl(r) || unicode.IsSpace(r) }) >= 0 {
		return "", errors.New("topology Backend credential unavailable")
	}
	return value, nil
}

func (c *BackendClient) call(ctx context.Context, path string, request, response any) error {
	if c == nil || c.base == nil || c.client == nil {
		return errors.New("topology Backend unavailable")
	}
	payload, err := json.Marshal(request)
	if err != nil {
		return errors.New("topology Backend request unavailable")
	}
	token, err := readCredential(c.credential)
	if err != nil {
		return err
	}
	target := *c.base
	target.Path = path
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, target.String(), bytes.NewReader(payload))
	if err != nil {
		return errors.New("topology Backend request unavailable")
	}
	req.Header.Set("Authorization", "Bearer "+token)
	req.Header.Set("Content-Type", "application/json")
	result, err := c.client.Do(req)
	if err != nil {
		return errors.New("topology Backend unavailable")
	}
	defer result.Body.Close()
	if result.StatusCode != http.StatusOK {
		_, _ = io.Copy(io.Discard, io.LimitReader(result.Body, 4096))
		return fmt.Errorf("topology Backend rejected request: HTTP %d", result.StatusCode)
	}
	body, err := io.ReadAll(io.LimitReader(result.Body, (1<<20)+1))
	if err != nil || len(body) > 1<<20 {
		return errors.New("topology Backend response unavailable")
	}
	decoder := json.NewDecoder(bytes.NewReader(body))
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(response); err != nil {
		return errors.New("topology Backend response unavailable")
	}
	if err := decoder.Decode(&struct{}{}); err != io.EOF {
		return errors.New("topology Backend response unavailable")
	}
	return nil
}

func (c *BackendClient) AdmitNodeName(ctx context.Context, value NodeTuple) (AdmissionDecision, error) {
	var result AdmissionDecision
	err := c.call(ctx, backendAdmissionPath, value, &result)
	if err == nil && (result.SchemaVersion != 1 || result.NodeTuple != value || result.LedgerRevision < 0) {
		err = errors.New("topology Backend admission response mismatch")
	}
	return result, err
}

func (c *BackendClient) Bind(ctx context.Context, value NodeTuple) (Binding, error) {
	var result Binding
	err := c.call(ctx, backendBindPath, value, &result)
	if err == nil &&
		(result.SchemaVersion != 1 ||
			result.NodeTuple != value ||
			!result.Active ||
			result.NodePublicID == "" ||
			result.LedgerRevision <= 0) {
		err = errors.New("topology Backend binding response mismatch")
	}
	return result, err
}

func (c *BackendClient) Retire(ctx context.Context, value ExactNodeTuple) (Binding, error) {
	var result Binding
	err := c.call(ctx, backendRetirePath, value, &result)
	if err == nil && (result.SchemaVersion != 1 || result.ExactNodeTuple != value || result.Active || result.RemovedAt == "") {
		err = errors.New("topology Backend retirement response mismatch")
	}
	return result, err
}

func (c *BackendClient) Bindings(ctx context.Context, cluster string) (BindingInventory, error) {
	var result BindingInventory
	err := c.call(ctx, backendBindingsPath, struct {
		ClusterPublicID string `json:"clusterPublicID"`
	}{cluster}, &result)
	if err == nil && (result.SchemaVersion != 1 || result.ClusterPublicID != cluster || result.LedgerRevision < 0) {
		err = errors.New("topology Backend inventory response mismatch")
	}
	return result, err
}
