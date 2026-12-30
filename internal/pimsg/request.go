package pimsg

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sync"
	"syscall"
	"time"
)

// Keep the queue and receipts outside the XMPP reconnect loop. Nothing here
// is a chat turn; not even the owner can invoke chat controls in this mode.
type requestQueue struct {
	account  ResolvedAccount
	jobs     chan requestJob
	failures chan requestFailure
	mu       sync.Mutex
	pending  map[string]string
	admitted map[string]int
	window   time.Time
	// Only work() touches the ledger, never the connection's read loop.
	path      string
	lock      *os.File
	ledger    map[string]requestReceipt
	run       func(context.Context, string, string) ([]byte, error)
	upload    func(context.Context, string, string, string) (string, error)
	resend    func(InboundMessage, string) error
	sendError func(InboundMessage, string)
}

type requestJob struct {
	msg       InboundMessage
	key, hash string
}
type requestFailure struct {
	msg  InboundMessage
	code string
}
type requestReceipt struct {
	Started      time.Time
	Sender, Hash string
	// Link/error cached only in memory. A restart leaves a tombstone, never
	// permission to repeat a possibly completed provider call.
	url, code string
}

func requestDigest(s string) string { return fmt.Sprintf("%x", sha256.Sum256([]byte(s))) }

func newRequestQueue(a ResolvedAccount) (*requestQueue, error) {
	path := filepath.Join(filepath.Dir(configPath()), "requests-"+requestDigest(canonicalPeerJID(a.JID))+".json")
	lock, err := os.OpenFile(path+".lock", os.O_CREATE|os.O_RDWR, 0600)
	if err != nil {
		return nil, err
	}
	if err = syscall.Flock(int(lock.Fd()), syscall.LOCK_EX|syscall.LOCK_NB); err != nil {
		lock.Close()
		return nil, fmt.Errorf("lock request ledger: %w", err)
	}
	q := &requestQueue{
		account: a, path: path, lock: lock, run: runRequestPi,
		jobs: make(chan requestJob, a.Request.maxQueued), failures: make(chan requestFailure, 16),
		pending: map[string]string{}, ledger: map[string]requestReceipt{},
	}
	data, err := os.ReadFile(path)
	if !os.IsNotExist(err) {
		if err != nil || json.Unmarshal(data, &q.ledger) != nil || q.ledger == nil {
			q.close()
			return nil, errors.New("unreadable request ledger")
		}
		for key, r := range q.ledger {
			if len(key) != 64 || len(r.Hash) != 64 || len(r.Sender) != 64 || r.Started.IsZero() {
				q.close()
				return nil, errors.New("invalid request receipt")
			}
		}
	}
	return q, nil
}
func (q *requestQueue) close() { q.lock.Close() }

// Called by the XMPP reader: never block it waiting for model runs, replies
// or upload IQs. Bound even the error path when a sender floods the account.
func (q *requestQueue) accept(m InboundMessage) {
	q.mu.Lock()
	defer q.mu.Unlock()
	// Also bound invalid messages and cached retries before they occupy the
	// public FIFO. Send at most one rate-limit notice per sender per window.
	if q.account.Request.public {
		if time.Since(q.window) >= time.Minute {
			q.window, q.admitted = time.Now(), make(map[string]int)
		}
		n := q.admitted[m.RealJID]
		if n == 0 && len(q.admitted) >= 256 || n > 6 {
			return
		}
		q.admitted[m.RealJID]++
		if n == 6 {
			q.fail(m, "rate_limited")
			return
		}
	}
	if len(m.Body) > maxRequestBytes {
		q.fail(m, "too_large")
		return
	}
	j := requestJob{m, requestDigest(m.RealJID + "\x00" + m.ThreadID), requestDigest(m.Body)}
	if hash, ok := q.pending[j.key]; ok {
		if hash != j.hash {
			q.fail(m, "conflict")
		}
		return
	}
	select {
	case q.jobs <- j:
		q.pending[j.key] = j.hash
	default:
		q.fail(m, "busy")
	}
}
func (q *requestQueue) fail(m InboundMessage, code string) {
	m.Body = ""
	select {
	case q.failures <- requestFailure{m, code}:
	default:
	}
}
func (q *requestQueue) errors(ctx context.Context) {
	for {
		select {
		case <-ctx.Done():
			return
		case f := <-q.failures:
			q.sendError(f.msg, f.code)
		}
	}
}
func (q *requestQueue) work(ctx context.Context) {
	for {
		select {
		case <-ctx.Done():
			return
		case j := <-q.jobs:
			if ctx.Err() != nil {
				return
			}
			code := q.process(ctx, j)
			q.mu.Lock()
			delete(q.pending, j.key)
			q.mu.Unlock()
			if code != "" && ctx.Err() == nil {
				// Terminal errors never compete with the overload notification queue.
				q.sendError(j.msg, code)
			}
		}
	}
}

// Bound provider calls across reconnects AND restarts. Record the reservation
// durably before launching Pi, even for jobs that ultimately time out.
func (q *requestQueue) process(ctx context.Context, j requestJob) string {
	now := time.Now()
	m := j.msg
	sender := requestDigest(m.RealJID)
	recent := 0
	for k, r := range q.ledger {
		age := now.Sub(r.Started)
		if age >= 24*time.Hour {
			delete(q.ledger, k)
			continue
		}
		if r.Sender == sender && age < time.Minute {
			recent++
		}
	}
	if r, ok := q.ledger[j.key]; ok {
		if r.Hash != j.hash {
			return "conflict"
		}
		if r.url != "" {
			if q.resend(m, r.url) != nil {
				return "delivery_failed"
			}
			return ""
		}
		if r.code != "" {
			return r.code
		}
		return "already_started"
	}
	capDay, capMinute := 1000, 10
	if q.account.Request.public {
		capDay, capMinute = 100, 3
	}
	if recent >= capMinute || len(q.ledger) >= capDay {
		return "rate_limited"
	}
	sch, code := requestSchema(m.Body)
	if code != "" {
		return code
	}
	r := requestReceipt{Started: now, Sender: sender, Hash: j.hash}
	q.ledger[j.key] = r
	data, err := json.Marshal(q.ledger)
	if err != nil || durableWritePrivate(q.path, data) != nil {
		return "storage_failed"
	}
	runCtx, cancel := context.WithTimeout(ctx, q.account.Request.timeout)
	defer cancel()
	output, err := q.run(runCtx, q.account.Model, m.Body)
	if runCtx.Err() != nil {
		r.code = "timeout"
	} else if err != nil {
		r.code = "model_failed"
	} else if len(output) > maxResultBytes {
		r.code = "invalid_result"
	} else if v, e := strictJSON(output); e != nil || sch.Validate(v) != nil {
		r.code = "invalid_result"
	} else {
		r.url, r.code = q.deliver(ctx, m, output)
	}
	q.ledger[j.key] = r
	return r.code
}

func (q *requestQueue) deliver(ctx context.Context, m InboundMessage, output []byte) (string, string) {
	dir, err := os.MkdirTemp("", "pi-result-*")
	if err != nil {
		return "", "storage_failed"
	}
	defer os.RemoveAll(dir)
	path := filepath.Join(dir, "result.json")
	if os.WriteFile(path, output, 0600) != nil {
		return "", "storage_failed"
	}
	ctx, cancel := context.WithTimeout(ctx, 120*time.Second)
	defer cancel()
	url, err := q.upload(ctx, m.From, path, m.ThreadID)
	if err != nil {
		if url != "" {
			return url, "delivery_failed"
		}
		return "", "upload_failed"
	}
	return url, ""
}
