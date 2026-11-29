package node

import (
	"context"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"net"
	"net/http"
	"net/url"
	"strconv"
	"time"
)

type Client struct {
	endpoint *url.URL
	token    string
	http     *http.Client
}

var nodeHTTP = &http.Client{
	Timeout: 2 * time.Minute,
	Transport: &http.Transport{
		DialContext:           (&net.Dialer{Timeout: 3 * time.Second, KeepAlive: 30 * time.Second}).DialContext,
		ForceAttemptHTTP2:     true,
		TLSHandshakeTimeout:   5 * time.Second,
		ResponseHeaderTimeout: 20 * time.Second,
		ExpectContinueTimeout: time.Second,
		IdleConnTimeout:       60 * time.Second,
		MaxIdleConns:          64,
		MaxIdleConnsPerHost:   16,
	},
	CheckRedirect: func(*http.Request, []*http.Request) error {
		return http.ErrUseLastResponse
	},
}

func NewClient(endpoint, token string) (*Client, error) {
	parsed, err := parseEndpoint(endpoint)
	if err != nil {
		return nil, err
	}
	if err := validateToken(token); err != nil {
		return nil, err
	}
	return &Client{endpoint: parsed, token: token, http: nodeHTTP}, nil
}

func Origin(endpoint string) (string, error) {
	parsed, err := parseEndpoint(endpoint)
	if err != nil {
		return "", err
	}
	return parsed.String(), nil
}

func parseEndpoint(endpoint string) (*url.URL, error) {
	parsed, err := url.Parse(endpoint)
	if err != nil || parsed.Hostname() == "" || parsed.User != nil || parsed.RawQuery != "" || parsed.ForceQuery || parsed.Fragment != "" ||
		(parsed.EscapedPath() != "" && parsed.EscapedPath() != "/") {
		return nil, errors.New("node endpoint must be an HTTP origin")
	}
	if parsed.Scheme != "https" && (parsed.Scheme != "http" || !net.ParseIP(parsed.Hostname()).IsLoopback()) {
		return nil, errors.New("node endpoint must use HTTPS or literal loopback HTTP")
	}
	parsed.Path, parsed.RawPath = "", ""
	return parsed, nil
}

func (c *Client) Put(ctx context.Context, blob Blob, size int64, body io.Reader) error {
	if size < 0 || size > MaxBlobSize {
		return ErrLength
	}
	if size == 0 {
		body = http.NoBody
	}
	response, err := c.send(ctx, http.MethodPut, blob, "", size, body, http.StatusNoContent)
	if err != nil {
		return err
	}
	return response.Body.Close()
}

// Read opens a replica transfer. The caller owns the body and checks the
// digest before using these bytes to serve an object or repair another node.
func (c *Client) Read(ctx context.Context, blob Blob, expectedSize int64) (io.ReadCloser, error) {
	response, err := c.send(ctx, http.MethodGet, blob, "", 0, nil, http.StatusOK)
	if err != nil {
		return nil, err
	}
	if response.ContentLength != expectedSize {
		return nil, errors.Join(ErrLength, response.Body.Close())
	}
	return response.Body, nil
}

func (c *Client) Verify(ctx context.Context, blob Blob, expectedSize int64) error {
	response, err := c.send(ctx, http.MethodPost, blob, "verify", 0, nil, http.StatusNoContent)
	if err != nil {
		return err
	}
	size, err := strconv.ParseInt(response.Header.Get("X-Blob-Size"), 10, 64)
	if err != nil || size != expectedSize {
		return errors.Join(ErrLength, response.Body.Close())
	}
	return response.Body.Close()
}

func (c *Client) Delete(ctx context.Context, blob Blob) error {
	response, err := c.send(ctx, http.MethodDelete, blob, "", 0, nil, http.StatusNoContent)
	if err != nil {
		return err
	}
	return response.Body.Close()
}

func (c *Client) send(ctx context.Context, method string, blob Blob, query string, size int64, body io.Reader, wantStatus int) (*http.Response, error) {
	if blob.Tenant == 0 || blob.Generation == 0 {
		return nil, ErrInvalidBlob
	}
	endpoint := *c.endpoint
	endpoint.Path = fmt.Sprintf("/v1/blobs/%d/%x/%d", blob.Tenant, blob.Digest, blob.Generation)
	endpoint.RawPath, endpoint.RawQuery = "", query
	request, err := http.NewRequestWithContext(ctx, method, endpoint.String(), body)
	if err != nil {
		return nil, err
	}
	request.ContentLength = size
	request.Header.Set("Authorization", "Bearer "+c.token)
	response, err := c.http.Do(request)
	if err != nil {
		return nil, fmt.Errorf("node %s: %w", method, err)
	}
	if response.StatusCode == wantStatus {
		return response, nil
	}
	defer response.Body.Close()
	switch response.StatusCode {
	case http.StatusNotFound:
		return nil, fs.ErrNotExist
	case http.StatusUnprocessableEntity:
		if method == http.MethodPost && query == "verify" {
			var mismatch ChecksumMismatch
			actual := response.Header.Get(observedDigestHeader)
			if len(actual) == hex.EncodedLen(len(mismatch.Actual)) {
				if _, err := hex.Decode(mismatch.Actual[:], []byte(actual)); err == nil && mismatch.Actual != blob.Digest {
					return nil, &mismatch
				}
			}
		}
		return nil, ErrChecksum
	case http.StatusGone:
		return nil, ErrRetiredBlob
	default:
		return nil, fmt.Errorf("node %s returned HTTP %d", method, response.StatusCode)
	}
}

func validateToken(token string) error {
	if len(token) != 64 {
		return errors.New("node token must contain 64 hexadecimal characters")
	}
	if _, err := hex.DecodeString(token); err != nil {
		return errors.New("node token must contain 64 hexadecimal characters")
	}
	return nil
}
