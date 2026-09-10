package placementread

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"mime"
	"net"
	"net/http"
	"net/url"
	"strings"
	"time"
	"unicode"
	"unicode/utf8"

	"gpustack.ai/gpustack/pkg/storageintent/placementadmission"
)

const (
	readerPath = "/v2/internal/nfs-placement"
	// HTTPBackendTimeout caps each read including credential injection and body I/O.
	HTTPBackendTimeout = 4 * time.Second
	// HTTPBackendMaxResponseBytes caps the decoded HTTP entity, including gzip.
	HTTPBackendMaxResponseBytes = 4 << 20
)

// HTTPBackendConfig is supplied only by trusted process construction. Client's
// transport owns existing credentials and TLS trust; this module neither issues
// credentials nor reads a global token. Never populate it from a tenant request.
// AllowLoopbackHTTP is an explicit local-test accommodation, not remote enablement.
type HTTPBackendConfig struct {
	Enabled           bool
	BaseURL           string
	Client            *http.Client
	AllowLoopbackHTTP bool
}

// HTTPBackendReader is an uncached, no-retry adapter. A successfully decoded
// response remains a readback, not permission: callers still require current
// raw Instance, Snapshot, Probe/Node and Lease checks. No bootstrap installs it.
type HTTPBackendReader struct {
	base   string
	client http.Client
}

func NewHTTPBackendReader(config HTTPBackendConfig) (*HTTPBackendReader, error) {
	if !config.Enabled {
		return nil, nil
	}
	u, err := url.Parse(config.BaseURL)
	if err != nil || u.Host == "" || u.User != nil || u.Opaque != "" || u.RawQuery != "" || u.ForceQuery ||
		u.Fragment != "" || (u.Path != "" && u.Path != "/") || u.RawPath != "" || config.Client == nil || config.Client.Transport == nil {
		return nil, ErrUnavailable
	}
	if u.Scheme != "https" {
		ip := net.ParseIP(u.Hostname())
		if u.Scheme != "http" || !config.AllowLoopbackHTTP || ip == nil || !ip.IsLoopback() {
			return nil, ErrUnavailable
		}
	}
	c := *config.Client
	c.CheckRedirect = func(_ *http.Request, _ []*http.Request) error { return http.ErrUseLastResponse }
	c.Jar = nil // Never merge ambient browser/session credentials into this adapter.
	if c.Timeout <= 0 || c.Timeout > HTTPBackendTimeout {
		c.Timeout = HTTPBackendTimeout
	}
	u.Path = ""
	return &HTTPBackendReader{base: u.String(), client: c}, nil
}

func lookupText(value string) bool {
	if value == "" || !utf8.ValidString(value) || strings.TrimSpace(value) != value {
		return false
	}
	for _, r := range value {
		if unicode.IsControl(r) {
			return false
		}
	}
	return true
}

func (r *HTTPBackendReader) request(ctx context.Context, method, path string, body []byte) ([]byte, bool, error) {
	if r == nil {
		return nil, false, ErrUnavailable
	}
	ctx, cancel := context.WithTimeout(ctx, HTTPBackendTimeout)
	defer cancel()
	req, err := http.NewRequestWithContext(ctx, method, r.base+readerPath+path, bytes.NewReader(body))
	if err != nil {
		return nil, false, ErrUnavailable
	}
	req.Header.Set("Accept", "application/json")
	req.Header.Set("Cache-Control", "no-store")
	if body != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	resp, err := r.client.Do(req)
	if err != nil {
		return nil, false, ErrUnavailable // Never surface URLs, bodies or credential errors.
	}
	defer resp.Body.Close()
	if resp.StatusCode == http.StatusNotFound {
		return nil, true, nil
	}
	media, _, err := mime.ParseMediaType(resp.Header.Get("Content-Type"))
	if resp.StatusCode != http.StatusOK || err != nil || media != "application/json" {
		return nil, false, ErrUnavailable
	}
	raw, err := io.ReadAll(io.LimitReader(resp.Body, HTTPBackendMaxResponseBytes+1))
	if err != nil || len(raw) > HTTPBackendMaxResponseBytes || ctx.Err() != nil {
		return nil, false, ErrUnavailable
	}
	return raw, false, nil
}

func (r *HTTPBackendReader) ReadInstance(ctx context.Context, id string) (*CurrentInstanceBinding, error) {
	if !lookupID(id) {
		return nil, ErrUnavailable
	}
	raw, missing, err := r.request(ctx, http.MethodGet, "/instances/"+url.PathEscape(id), nil)
	if err != nil || missing {
		return nil, err
	}
	binding, err := decodeBinding(raw)
	if err != nil || binding.InstancePublicID != id {
		return nil, ErrUnavailable
	}
	return binding, nil
}

func lookupID(id string) bool {
	return lookupText(id) && !strings.ContainsAny(id, "/?#\\") && id != "." && id != ".."
}

func (r *HTTPBackendReader) ResolveInstance(ctx context.Context, namespace, name, uid string) (*CurrentInstanceBinding, error) {
	if !lookupText(namespace) || !lookupText(name) || !lookupText(uid) {
		return nil, ErrUnavailable
	}
	body, err := json.Marshal(struct {
		Namespace string `json:"namespace"`
		Name      string `json:"name"`
		UID       string `json:"uid"`
	}{namespace, name, uid})
	if err != nil {
		return nil, ErrUnavailable
	}
	raw, missing, err := r.request(ctx, http.MethodPost, "/instances/resolve", body)
	if err != nil || missing {
		return nil, err
	}
	binding, err := decodeBinding(raw)
	if err != nil || binding.Namespace != namespace || binding.Name != name || binding.UID != uid {
		return nil, ErrUnavailable
	}
	return binding, nil
}

func (r *HTTPBackendReader) ReadPublication(ctx context.Context, id string) (placementadmission.PublicationReadback, error) {
	if !lookupID(id) {
		return placementadmission.PublicationReadback{}, ErrUnavailable
	}
	raw, missing, err := r.request(ctx, http.MethodGet, "/publications/"+url.PathEscape(id), nil)
	if err != nil || missing {
		return placementadmission.PublicationReadback{}, ErrUnavailable
	}
	publication, err := decodePublication(raw)
	if err != nil || publication.InstancePublicID != id {
		return placementadmission.PublicationReadback{}, ErrUnavailable
	}
	return publication, nil
}

var _ BackendReader = (*HTTPBackendReader)(nil)
