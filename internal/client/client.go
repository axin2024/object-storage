package client

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"time"

	"github.com/axin2024/object-storage/internal/metadata"
	"github.com/axin2024/object-storage/internal/node"
)

const DefaultPartSize = 4 << 20

type Client struct {
	origin string
	token  string
	http   *http.Client
}

func New(address, token string) (*Client, error) {
	origin, err := node.Origin(address)
	if err != nil {
		return nil, err
	}
	if token == "" || strings.ContainsAny(token, "\r\n") {
		return nil, errors.New("valid gateway access token required")
	}
	return &Client{origin: origin, token: token, http: &http.Client{
		Timeout: 30 * time.Minute,
		CheckRedirect: func(*http.Request, []*http.Request) error {
			return http.ErrUseLastResponse
		},
	}}, nil
}

type UploadOptions struct {
	Session         string
	ExpectedVersion *uint64
	PartSize        int64
	WriteEpoch      uint64
	OnSession       func(string)
}

func (c *Client) Upload(ctx context.Context, bucket, key string, file io.ReaderAt, size int64, options UploadOptions) (metadata.Version, error) {
	if size < 0 || size > node.MaxBlobSize*10000 {
		return metadata.Version{}, errors.New("file size exceeds the multipart limits")
	}
	partSize := options.PartSize
	if partSize == 0 {
		partSize = max(DefaultPartSize, (size+9999)/10000)
	}
	if partSize < 1 || partSize > node.MaxBlobSize || size > partSize*10000 {
		return metadata.Version{}, errors.New("file and part size exceed the multipart limits")
	}
	session := options.Session
	var upload metadata.Upload
	if session == "" {
		path := bucketPath(bucket) + "/uploads"
		input := map[string]any{"object_key": key, "planned_bytes": size}
		headers := http.Header{}
		if options.WriteEpoch != 0 {
			headers.Set("X-Write-Epoch", strconv.FormatUint(options.WriteEpoch, 10))
		}
		if err := c.jsonHeaders(ctx, http.MethodPost, path, input, &upload, headers); err != nil {
			return metadata.Version{}, err
		}
		session = upload.Key
	} else {
		if err := c.json(ctx, http.MethodGet, "/v1/uploads/"+url.PathEscape(session), nil, &upload); err != nil {
			return metadata.Version{}, err
		}
		if upload.ObjectKey != key || (upload.PlannedBytes != nil && *upload.PlannedBytes != size) {
			return metadata.Version{}, errors.New("file length or object key differs from the upload session")
		}
		bucketID, err := c.bucketID(ctx, bucket)
		if err != nil || upload.BucketID != bucketID {
			return metadata.Version{}, errors.Join(errors.New("upload session is outside the selected bucket"), err)
		}
	}
	if options.OnSession != nil {
		options.OnSession(session)
	}
	if upload.Expired || (upload.State != "open" && upload.State != "published") {
		return metadata.Version{}, fmt.Errorf("upload session %s is %s", session, upload.State)
	}
	path := "/v1/uploads/" + url.PathEscape(session)
	known, err := c.parts(ctx, path)
	if err != nil {
		return metadata.Version{}, err
	}
	count := max(1, int((size+partSize-1)/partSize))
	manifest := metadata.CompletionRequest{ExpectedVersion: options.ExpectedVersion, Parts: make([]metadata.CompletionPart, 0, count)}
	for number := 1; number <= count; number++ {
		if err := ctx.Err(); err != nil {
			return metadata.Version{}, err
		}
		offset := int64(number-1) * partSize
		length := min(partSize, size-offset)
		payload := io.NewSectionReader(file, offset, length)
		digest, err := Digest(payload)
		read, positionErr := payload.Seek(0, io.SeekCurrent)
		if err != nil || positionErr != nil || read != length {
			return metadata.Version{}, errors.Join(fmt.Errorf("cannot hash complete upload part %d", number), err, positionErr)
		}
		if prior, ok := known[number]; ok {
			if prior.SHA256 != digest || prior.Size != length {
				return metadata.Version{}, fmt.Errorf("part %d differs from the durable session receipt", number)
			}
		} else if upload.State == "open" {
			payload := io.NewSectionReader(file, offset, length)
			headers := http.Header{"X-Checksum-Sha256": {digest}}
			response, err := c.send(ctx, http.MethodPut, path+"/parts/"+strconv.Itoa(number), length, payload, headers)
			if err != nil {
				return metadata.Version{}, err
			}
			response.Body.Close()
		}
		manifest.Parts = append(manifest.Parts, metadata.CompletionPart{Number: number, SHA256: digest})
	}
	var version metadata.Version
	err = c.json(ctx, http.MethodPost, path+"/complete", manifest, &version)
	return version, err
}

func (c *Client) bucketID(ctx context.Context, name string) (uint64, error) {
	var after string
	for {
		var buckets []metadata.Bucket
		values := url.Values{"limit": {"1000"}, "after": {after}}
		if err := c.json(ctx, http.MethodGet, "/v1/buckets?"+values.Encode(), nil, &buckets); err != nil {
			return 0, err
		}
		for _, bucket := range buckets {
			if bucket.Name == name {
				return bucket.ID, nil
			}
		}
		if len(buckets) < 1000 {
			return 0, errors.New("no authorized bucket with that name")
		}
		after = buckets[len(buckets)-1].Name
	}
}

func (c *Client) parts(ctx context.Context, path string) (map[int]metadata.Part, error) {
	known := make(map[int]metadata.Part)
	var after int
	for {
		var page []metadata.Part
		query := url.Values{"after": {strconv.Itoa(after)}, "limit": {"1000"}}
		if err := c.json(ctx, http.MethodGet, path+"/parts?"+query.Encode(), nil, &page); err != nil {
			return nil, err
		}
		for _, part := range page {
			known[part.Number] = part
		}
		if len(page) < 1000 {
			return known, nil
		}
		after = page[len(page)-1].Number
	}
}

func (c *Client) Download(ctx context.Context, bucket, key string, version uint64, target io.Writer) (string, int64, error) {
	query := url.Values{"key": {key}}
	if version != 0 {
		query.Set("version_id", strconv.FormatUint(version, 10))
	}
	path := bucketPath(bucket) + "/object?" + query.Encode()
	response, err := c.send(ctx, http.MethodGet, path, 0, nil, nil)
	if err != nil {
		return "", 0, err
	}
	defer response.Body.Close()
	expected := strings.Trim(response.Header.Get("ETag"), `"`)
	if _, err := hex.DecodeString(expected); err != nil || len(expected) != 64 || response.StatusCode != http.StatusOK || response.ContentLength < 0 {
		return "", 0, errors.New("download response has no valid full-content digest or length")
	}
	hash := sha256.New()
	written, err := io.Copy(io.MultiWriter(target, hash), response.Body)
	if err != nil {
		return "", written, err
	}
	actual := hex.EncodeToString(hash.Sum(nil))
	if actual != expected || written != response.ContentLength {
		return actual, written, errors.New("download did not match the published SHA-256 or length")
	}
	return actual, written, nil
}

func (c *Client) List(ctx context.Context, bucket, prefix, cursor string, history bool) (metadata.ObjectPage, error) {
	values := url.Values{"prefix": {prefix}, "cursor": {cursor}, "versions": {strconv.FormatBool(history)}}
	var page metadata.ObjectPage
	err := c.json(ctx, http.MethodGet, bucketPath(bucket)+"/objects?"+values.Encode(), nil, &page)
	return page, err
}

func (c *Client) CreateBucket(ctx context.Context, name string, policy metadata.BucketPolicy) (metadata.Bucket, error) {
	var bucket metadata.Bucket
	err := c.json(ctx, http.MethodPost, "/v1/buckets", map[string]any{"name": name, "policy": policy}, &bucket)
	return bucket, err
}

func bucketPath(bucket string) string {
	return "/v1/buckets/" + url.PathEscape(bucket)
}

func Digest(source io.Reader) (string, error) {
	hash := sha256.New()
	if _, err := io.Copy(hash, source); err != nil {
		return "", err
	}
	return hex.EncodeToString(hash.Sum(nil)), nil
}

func (c *Client) json(ctx context.Context, method, path string, input, output any) error {
	return c.jsonHeaders(ctx, method, path, input, output, http.Header{})
}

func (c *Client) jsonHeaders(ctx context.Context, method, path string, input, output any, headers http.Header) error {
	var body []byte
	if input != nil {
		encoded, err := json.Marshal(input)
		if err != nil {
			return err
		}
		body = encoded
	}
	headers.Set("Content-Type", "application/json")
	response, err := c.send(ctx, method, path, int64(len(body)), bytes.NewReader(body), headers)
	if err != nil {
		return err
	}
	defer response.Body.Close()
	return json.NewDecoder(io.LimitReader(response.Body, 16<<20)).Decode(output)
}

func (c *Client) send(ctx context.Context, method, path string, length int64, content io.Reader, headers http.Header) (*http.Response, error) {
	if length == 0 {
		content = http.NoBody
	}
	request, err := http.NewRequestWithContext(ctx, method, c.origin+path, content)
	if err != nil {
		return nil, err
	}
	request.ContentLength = length
	for name, values := range headers {
		request.Header[name] = values
	}
	request.Header.Set("Authorization", "Bearer "+c.token)
	response, err := c.http.Do(request)
	if err != nil {
		return nil, err
	}
	if response.StatusCode < 200 || response.StatusCode >= 300 {
		defer response.Body.Close()
		var body struct {
			Code    string `json:"code"`
			Missing []int  `json:"missing_parts"`
		}
		json.NewDecoder(io.LimitReader(response.Body, 64<<10)).Decode(&body)
		if len(body.Missing) > 0 {
			return nil, fmt.Errorf("HTTP %d %s: %v", response.StatusCode, body.Code, body.Missing)
		}
		return nil, fmt.Errorf("HTTP %d %s", response.StatusCode, body.Code)
	}
	return response, nil
}
