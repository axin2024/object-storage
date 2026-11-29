package cluster

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"strconv"
	"time"

	"github.com/axin2024/object-storage/internal/metadata"
)

type ReplicationSender struct {
	controller *Controller
	origin     string
	http       *http.Client
}

func NewReplicationSender(controller *Controller, peerOrigin string) (*ReplicationSender, error) {
	peer, err := url.Parse(peerOrigin)
	if err != nil || peer.Hostname() == "" || peer.User != nil || peer.Opaque != "" ||
		(peer.Path != "" && peer.Path != "/") || peer.RawPath != "" || peer.RawQuery != "" || peer.ForceQuery || peer.Fragment != "" {
		return nil, errors.New("peer origin must be an HTTP origin without credentials, path, query or fragment")
	}
	if peer.Scheme != "https" && (peer.Scheme != "http" || !net.ParseIP(peer.Hostname()).IsLoopback()) {
		return nil, errors.New("peer origin requires HTTPS except on loopback")
	}
	transport := &http.Transport{ForceAttemptHTTP2: true, DialContext: (&net.Dialer{Timeout: 10 * time.Second, KeepAlive: 30 * time.Second}).DialContext,
		IdleConnTimeout: 90 * time.Second, TLSHandshakeTimeout: 10 * time.Second, MaxIdleConnsPerHost: 8}
	client := &http.Client{
		Transport:     transport,
		Timeout:       5 * time.Minute,
		CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse },
	}
	return &ReplicationSender{controller: controller, origin: peer.Scheme + "://" + peer.Host, http: client}, nil
}

func (s *ReplicationSender) Close() {
	s.http.CloseIdleConnections()
}

func (s *ReplicationSender) PeerOrigin() string {
	return s.origin
}

func (s *ReplicationSender) Copy(ctx context.Context, principal metadata.Principal, bucket string, limit int) (metadata.ReplicationRule, error) {
	return s.copy(ctx, principal, bucket, limit, 0)
}

func (s *ReplicationSender) Retry(ctx context.Context, principal metadata.Principal, bucket string, sequence uint64) (metadata.ReplicationRule, error) {
	if sequence == 0 {
		return metadata.ReplicationRule{}, metadata.ErrInvalid
	}
	return s.copy(ctx, principal, bucket, 1, sequence)
}

func (s *ReplicationSender) copy(ctx context.Context, principal metadata.Principal, bucket string, limit int, required uint64) (_ metadata.ReplicationRule, failure error) {
	store := s.controller.store
	rule, err := store.ReplicationRule(ctx, principal, bucket)
	if err != nil {
		return rule, err
	}
	if !principal.CanAdmin(rule.BucketID) {
		return rule, metadata.ErrForbidden
	}
	initial := rule
	defer func() {
		if initial.Role != "primary" || ctx.Err() != nil || errors.Is(failure, metadata.ErrReplicaSequence) {
			return
		}
		var status *string
		if failure != nil {
			reason := "PEER_COPY_FAILED"
			if errors.Is(failure, ErrNoReadableReplica) {
				reason = "SOURCE_DATA_UNAVAILABLE"
			}
			status = &reason
		}
		if status == nil && initial.LastError == nil {
			return
		}
		recordCtx, cancel := context.WithTimeout(ctx, 2*time.Second)
		defer cancel()
		failure = errors.Join(failure, store.SetReplicationError(recordCtx, principal, bucket, initial.WriteEpoch, status))
	}()
	prefix := "/v1/replication/" + rule.ID
	receipt, err := s.exchange(ctx, principal, bucket, metadata.ReplicaRequest{Operation: "checkpoint"}, http.MethodGet, prefix+"/checkpoint", nil, 0)
	if err != nil {
		return rule, err
	}
	rule, err = store.ApplyReplicaAcknowledgement(ctx, principal, bucket, receipt.Ack)
	if err != nil {
		return rule, err
	}
	if required != 0 && required != rule.Acknowledged+1 {
		if required <= rule.Acknowledged {
			return rule, nil
		}
		return rule, metadata.ErrReplicaSequence
	}
	if required > rule.LocalSequence {
		return rule, metadata.ErrReplicaSequence
	}
	for range limit {
		if rule.Acknowledged >= rule.LocalSequence {
			break
		}
		sequence := rule.Acknowledged + 1
		signature, err := s.copyVersion(ctx, principal, bucket, prefix, sequence)
		if err != nil {
			return rule, fmt.Errorf("replicate sequence %d: %w", sequence, err)
		}
		updated, err := store.ApplyReplicaAcknowledgement(ctx, principal, bucket, signature)
		if err != nil {
			return rule, err
		}
		rule = updated
		if rule.Acknowledged < sequence {
			return rule, metadata.ErrReplicaSequence
		}
	}
	return rule, nil
}

func (s *ReplicationSender) copyVersion(ctx context.Context, principal metadata.Principal, bucket, prefix string, sequence uint64) (string, error) {
	version, err := s.controller.store.SourceReplicaVersion(ctx, principal, bucket, sequence)
	if err != nil {
		return "", err
	}
	body, err := json.Marshal(version.Manifest)
	if err != nil {
		return "", err
	}
	digest, err := version.Manifest.Digest()
	if err != nil {
		return "", err
	}
	path := prefix + "/versions/" + strconv.FormatUint(sequence, 10)
	receipt, err := s.exchange(ctx, principal, bucket, metadata.ReplicaRequest{Operation: "prepare", Sequence: sequence, Digest: digest},
		http.MethodPost, path, bytes.NewReader(body), int64(len(body)))
	if err != nil {
		return "", err
	}
	if receipt.Sequence != sequence || len(receipt.Missing) > len(version.Blocks) {
		return "", metadata.ErrManifest
	}
	for _, number := range receipt.Missing {
		if number < 1 || number > len(version.Blocks) {
			return "", metadata.ErrManifest
		}
		part := version.Manifest.Parts[number-1]
		if err := s.controller.WithReplicaPart(ctx, version.Blocks[number-1].Block, func(body io.Reader) error {
			_, err := s.exchange(ctx, principal, bucket,
				metadata.ReplicaRequest{Operation: "part", Sequence: sequence, Part: number, Digest: part.SHA256},
				http.MethodPut, path+"/parts/"+strconv.Itoa(number), body, part.Size)
			return err
		}); err != nil {
			return "", fmt.Errorf("part %d: %w", number, err)
		}
	}
	receipt, err = s.exchange(ctx, principal, bucket, metadata.ReplicaRequest{Operation: "commit", Sequence: sequence},
		http.MethodPost, path+"/commit", nil, 0)
	return receipt.Ack, err
}

func (s *ReplicationSender) exchange(ctx context.Context, principal metadata.Principal, bucket string, input metadata.ReplicaRequest,
	method, path string, body io.Reader, length int64) (metadata.ReplicaReceipt, error) {
	signed, err := s.controller.store.SignReplicaRequest(ctx, principal, bucket, input)
	if err != nil {
		return metadata.ReplicaReceipt{}, err
	}
	if length == 0 {
		body = http.NoBody
	}
	request, err := http.NewRequestWithContext(ctx, method, s.origin+path, body)
	if err != nil {
		return metadata.ReplicaReceipt{}, err
	}
	request.ContentLength = length
	request.Header.Set("X-Replication-Signature", signed)
	if input.Operation == "part" {
		request.Header.Set("X-Content-SHA256", input.Digest)
		request.Header.Set("Content-Type", "application/octet-stream")
	} else if input.Operation == "prepare" {
		request.Header.Set("Content-Type", "application/json")
	}
	response, err := s.http.Do(request)
	if err != nil {
		return metadata.ReplicaReceipt{}, err
	}
	defer response.Body.Close()
	if input.Operation == "part" && response.StatusCode == http.StatusNoContent {
		return metadata.ReplicaReceipt{}, nil
	}
	if response.StatusCode != http.StatusOK && response.StatusCode != http.StatusAccepted {
		io.Copy(io.Discard, io.LimitReader(response.Body, 4096))
		return metadata.ReplicaReceipt{}, fmt.Errorf("peer %s returned HTTP %d", input.Operation, response.StatusCode)
	}
	var receipt metadata.ReplicaReceipt
	err = json.NewDecoder(io.LimitReader(response.Body, 256<<10)).Decode(&receipt)
	return receipt, err
}
