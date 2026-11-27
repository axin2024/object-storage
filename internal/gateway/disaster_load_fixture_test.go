package gateway

import (
	"context"
	"database/sql"
	"fmt"
	"io"
	"net"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/axin2024/object-storage/internal/metadata"
)

// seedEmptyHistory extends the accepted zero-byte version through a valid
// baseline history. Large payloads always cross the real source and peer APIs.
func seedEmptyHistory(ctx context.Context, dsn string, versionCount uint64, base metadata.ReplicationRule, empty metadata.Version) error {
	db, err := sql.Open("mysql", dsn)
	if err != nil {
		return err
	}
	defer db.Close()
	tx, err := db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	var head, block uint64
	var digest []byte
	if err := tx.QueryRowContext(ctx, `SELECT v.head_id,v.digest,p.block_id FROM object_versions v
		JOIN manifest_parts p ON p.version_id=v.id WHERE v.id=? AND v.tenant_id=? AND v.bucket_id=? AND v.bytes=0 AND v.revision=1`,
		empty.ID, base.TenantID, base.BucketID).Scan(&head, &digest, &block); err != nil {
		return err
	}
	for first := base.LocalSequence + 1; first <= versionCount; first += 500 {
		last := min(first+499, versionCount)
		values := make([]string, 0, last-first+1)
		args := make([]any, 0, 7*(last-first+1))
		for seq := first; seq <= last; seq++ {
			values = append(values, "(?,?,?,?,?,'object',0,?,?)")
			args = append(args, head, base.TenantID, base.BucketID, seq-base.LocalSequence+1, seq, digest, empty.CreatedAt.Add(time.Duration(seq-base.LocalSequence)*time.Microsecond))
		}
		if _, err := tx.ExecContext(ctx, `INSERT INTO object_versions
			(head_id,tenant_id,bucket_id,revision,bucket_sequence,kind,bytes,digest,created_at) VALUES `+strings.Join(values, ","), args...); err != nil {
			return err
		}
	}
	if _, err := tx.ExecContext(ctx, `INSERT INTO manifest_parts (version_id,tenant_id,part_number,block_id,byte_offset)
		SELECT id,tenant_id,1,?,0 FROM object_versions WHERE head_id=? AND bucket_sequence>?`, block, head, base.LocalSequence); err != nil {
		return err
	}
	if _, err := tx.ExecContext(ctx, `UPDATE object_heads h JOIN object_versions v ON v.head_id=h.id AND v.bucket_sequence=?
		SET h.revision=v.revision,h.current_version_id=v.id WHERE h.id=?`, versionCount, head); err != nil {
		return err
	}
	if _, err := tx.ExecContext(ctx, "UPDATE bucket_timelines SET sequence=? WHERE bucket_id=?", versionCount, base.BucketID); err != nil {
		return err
	}
	if _, err := tx.ExecContext(ctx, `UPDATE storage_replication_rules SET
		acknowledged_seq=IF(role='primary',?,acknowledged_seq),checkpoint_seq=IF(role='standby',?,checkpoint_seq)
		WHERE bucket_id=?`, versionCount, versionCount, base.BucketID); err != nil {
		return err
	}
	return tx.Commit()
}

type pacedLink struct {
	listener net.Listener
	forward  *wirePacer
	backward *wirePacer
}

type wirePacer struct {
	rate int64
	ctx  context.Context
	mu   sync.Mutex
	next time.Time
	size atomic.Int64
}

type pacedWriter struct {
	pacer *wirePacer
	wire  io.Writer
}

func (writer pacedWriter) Write(data []byte) (int, error) {
	p := writer.pacer
	p.mu.Lock()
	start := time.Now()
	if p.next.After(start) {
		start = p.next
	}
	p.next = start.Add(time.Duration(int64(len(data)) * int64(time.Second) / p.rate))
	p.mu.Unlock()
	if wait := time.Until(start); wait > 0 {
		timer := time.NewTimer(wait)
		select {
		case <-timer.C:
		case <-p.ctx.Done():
			timer.Stop()
			return 0, p.ctx.Err()
		}
	}
	n, err := writer.wire.Write(data)
	p.size.Add(int64(n))
	return n, err
}

func newPacedLink(t *testing.T, target net.Addr, bytesPerSecond int64) *pacedLink {
	t.Helper()
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(t.Context())
	link := &pacedLink{listener: listener, forward: &wirePacer{ctx: ctx, rate: bytesPerSecond}, backward: &wirePacer{ctx: ctx, rate: bytesPerSecond}}
	var connections sync.WaitGroup
	stopped := make(chan struct{})
	go func() {
		defer close(stopped)
		for {
			from, err := listener.Accept()
			if err != nil {
				break
			}
			connections.Go(func() {
				defer from.Close()
				to, err := (&net.Dialer{}).DialContext(ctx, "tcp", target.String())
				if err != nil {
					return
				}
				defer to.Close()
				closeWire := context.AfterFunc(ctx, func() { from.Close(); to.Close() })
				defer closeWire()
				sent := make(chan struct{})
				go func() {
					defer close(sent)
					_, _ = io.CopyBuffer(pacedWriter{link.forward, to}, struct{ io.Reader }{from}, make([]byte, 1<<20))
					_ = to.(*net.TCPConn).CloseWrite()
				}()
				_, _ = io.CopyBuffer(pacedWriter{link.backward, from}, struct{ io.Reader }{to}, make([]byte, 1<<20))
				_ = from.(*net.TCPConn).CloseWrite()
				<-sent
			})
		}
		connections.Wait()
	}()
	t.Cleanup(func() {
		cancel()
		listener.Close()
		select {
		case <-stopped:
		case <-time.After(5 * time.Second):
			t.Errorf("lab link did not close: %s", listener.Addr())
		}
	})
	return link
}

func (l *pacedLink) Origin() string { return fmt.Sprintf("http://%s", l.listener.Addr()) }
