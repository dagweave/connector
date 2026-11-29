// Package archive reads Argo's workflow archive. Argo keeps it in its own database
// and serves it only through argo-server, so this is an HTTP client for the two
// read endpoints the connector needs.
package archive

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"os"
	"strconv"
	"strings"
	"time"

	wfv1 "github.com/argoproj/argo-workflows/v4/pkg/apis/workflow/v1alpha1"
)

// maxBody bounds one response, so a runaway archive cannot take the stream down.
const maxBody = 16 << 20

// Client reads archived workflows from one argo-server.
type Client struct {
	base  string
	token string
	http  *http.Client
}

// New builds a client for the argo-server at rawURL. caFile, when set, is a PEM
// bundle added to the system roots. token, when set, is sent as a bearer.
func New(rawURL, caFile, token string) (*Client, error) {
	u, err := url.Parse(rawURL)
	if err != nil || (u.Scheme != "http" && u.Scheme != "https") || u.Host == "" {
		return nil, fmt.Errorf("archive: argo-server URL %q is not an http or https URL", rawURL)
	}
	tr := &http.Transport{Proxy: http.ProxyFromEnvironment}
	if caFile != "" {
		pem, err := os.ReadFile(caFile) //nolint:gosec // the operator's own configured CA path
		if err != nil {
			return nil, fmt.Errorf("archive: read CA bundle: %w", err)
		}
		pool, err := x509.SystemCertPool()
		if err != nil || pool == nil {
			pool = x509.NewCertPool()
		}
		if !pool.AppendCertsFromPEM(pem) {
			return nil, fmt.Errorf("archive: CA bundle %s holds no certificate", caFile)
		}
		tr.TLSClientConfig = &tls.Config{RootCAs: pool, MinVersion: tls.VersionTLS12}
	}
	return &Client{
		base:  strings.TrimRight(rawURL, "/"),
		token: strings.TrimSpace(token),
		http:  &http.Client{Transport: tr, Timeout: 30 * time.Second},
	}, nil
}

func (c *Client) get(ctx context.Context, path string, q url.Values, out any) error {
	u := c.base + path
	if len(q) > 0 {
		u += "?" + q.Encode()
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, u, nil)
	if err != nil {
		return err
	}
	if c.token != "" {
		req.Header.Set("Authorization", "Bearer "+c.token)
	}
	resp, err := c.http.Do(req)
	if err != nil {
		return fmt.Errorf("archive: reach argo-server: %w", err)
	}
	defer func() { _ = resp.Body.Close() }()
	body, err := io.ReadAll(io.LimitReader(resp.Body, maxBody))
	if err != nil {
		return fmt.Errorf("archive: read argo-server reply: %w", err)
	}
	if resp.StatusCode != http.StatusOK {
		return fmt.Errorf("archive: argo-server answered %d on %s", resp.StatusCode, path)
	}
	if err := json.Unmarshal(body, out); err != nil {
		return fmt.Errorf("archive: decode argo-server reply: %w", err)
	}
	return nil
}

// List returns up to limit archived workflows in namespace (all namespaces when
// empty) whose names start with prefix, each read whole so its nodes are there.
func (c *Client) List(ctx context.Context, namespace, prefix string, limit int) ([]*wfv1.Workflow, error) {
	q := url.Values{}
	if namespace != "" {
		q.Set("namespace", namespace)
	}
	if prefix != "" {
		q.Set("namePrefix", prefix)
	}
	q.Set("listOptions.limit", strconv.Itoa(limit))
	var list struct {
		Items []wfv1.Workflow `json:"items"`
	}
	if err := c.get(ctx, "/api/v1/archived-workflows", q, &list); err != nil {
		return nil, err
	}
	out := make([]*wfv1.Workflow, 0, len(list.Items))
	for i := range list.Items {
		uid := string(list.Items[i].UID)
		if uid == "" {
			continue
		}
		var wf wfv1.Workflow
		if err := c.get(ctx, "/api/v1/archived-workflows/"+url.PathEscape(uid), nil, &wf); err != nil {
			return nil, err
		}
		out = append(out, &wf)
	}
	return out, nil
}
