package pimsg

import (
	"context"
	"encoding/json"
	"encoding/xml"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

const exampleRequest = `{"prompt":"Trim labels","input":["  First "],"responseSchema":{"type":"object","properties":{"labels":{"type":"array","items":{"type":"string"}}},"required":["labels"],"additionalProperties":false}}`
const exampleResult = `{"labels":["First"]}`

func testRequestAccount(t *testing.T, options string) ResolvedAccount {
	t.Helper()
	var cfg Config
	err := json.Unmarshal([]byte(`{"accounts":{"ai":{"jid":"bot@example.org","owner":"owner@example.org","password":"test","mode":"request"`+options+`}}}`), &cfg)
	if err != nil {
		t.Fatal(err)
	}
	a, err := resolveAccount(&cfg, "ai")
	if err != nil {
		t.Fatal(err)
	}
	return a
}

func TestRequestPolicy(t *testing.T) {
	a := testRequestAccount(t, "")
	p := a.Request
	if p.public || !p.senders[a.Owner] || len(p.senders) != 1 || p.timeout != 120*time.Second || p.maxQueued != 10 || a.MAM {
		t.Fatal("unsafe defaults")
	}
	p = testRequestAccount(t, `,"allowedSenders":"*","timeoutSeconds":5,"maxQueued":2`).Request
	if !p.public || p.timeout != 5*time.Second || p.maxQueued != 2 {
		t.Fatal("explicit settings ignored")
	}
	for _, fields := range []string{
		`"mode":"other"`, `"mode":null`, `"mode":""`, `"mode":"request","mode":"chat"`, `"allowedSenders":"*"`,
		`"mode":"request","rooms":[{"jid":"x@conference.example.org"}]`, `"mode":"request","mam":true`,
		`"mode":"request","allowArbitraryJid":true`, `"mode":"request","maxQueued":0`, `"mode":"request","timeoutSeconds":601`,
		`"mode":"request","allowedSenders":[]`, `"mode":"request","allowedSenders":["*"]`, `"mode":"request","allowedSenders":null`,
		`"mode":"request","allowedSenders":["a@x/r"]`, `"mode":"request","allowedSenders":["a@x","A@x"]`,
		`"mode":"request","allowedSenders":["bot@example.org"]`, `"mode":"request","allowedSenders":"*","allowedSenders":[]`,
		`"mode":"request","allowedSenders":["a@x"],"allowedSenderſ":"*"`,
	} {
		var a Account
		if err := json.Unmarshal([]byte(`{"jid":"bot@example.org","password":"test","owner":"o@x",`+fields+`}`), &a); err != nil {
			continue
		}
		if _, err := resolveAccount(&Config{Accounts: map[string]Account{"ai": a}}, "ai"); err == nil {
			t.Errorf("accepted %s", fields)
		}
	}
}

func TestRequestIngress(t *testing.T) {
	var got []InboundMessage
	a := testRequestAccount(t, `,"allowedSenders":["Pen@example.org"]`)
	b := NewXMPPBridge(a, func(m InboundMessage) { got = append(got, m) }, nil)
	const dm = `<message xmlns="jabber:client" type="chat" from="pen@example.org/App"><thread>abc</thread><body>one&amp;<![CDATA[two]]></body></message>`
	send := func(s string) {
		dec := xml.NewDecoder(strings.NewReader(s))
		tok, err := dec.Token()
		if err != nil {
			t.Fatal(err)
		}
		start := tok.(xml.StartElement)
		stream := struct {
			*xml.Decoder
			*xml.Encoder
		}{dec, xml.NewEncoder(io.Discard)}
		if err = b.handle(stream, &start); err != nil {
			t.Fatal(err)
		}
	}
	for _, change := range [][2]string{{"pen@", "other@"}, {"pen@", "owner@"}, {"pen@", "bot@"}, {`type="chat"`, `type="groupchat"`}, {`type="chat"`, `type="normal"`}, {`from=`, `xmlns:x="test" x:from=`}, {"<thread>abc</thread>", ""}, {"<thread>", `<thread xmlns="wrong">`}, {"<body>", "<thread>extra</thread><body>"}, {"<body>", "<body>extra</body><body>"}, {"<body>", `<result xmlns="urn:xmpp:mam:2"/><body>`}, {"<body>", `<x xmlns="jabber:x:oob"/><body>`}, {"<body>", `<delay xmlns="urn:xmpp:delay" stamp="2001-01-01T00:00:00Z"/><body>`}, {"<body>", `<x xmlns="http://jabber.org/protocol/muc#user"/><body>`}, {"abc", strings.Repeat("x", 129)}} {
		send(strings.Replace(dm, change[0], change[1], 1))
		if len(got) != 0 {
			t.Fatalf("admitted %q", change)
		}
	}
	send(dm)
	if len(got) != 1 || got[0].RealJID != "pen@example.org" || got[0].From != "pen@example.org/App" || got[0].Body != "one&two" || got[0].ThreadID != "abc" || got[0].FromOwner {
		t.Fatal(got)
	}
	b.acct.Request.public = true
	send(`<presence xmlns="jabber:client" from="other@example.org/device"/>`)
	send(`<presence xmlns="jabber:client" type="subscribe" from="other@example.org"/>`)
	if len(b.peerPresence) != 0 {
		t.Fatal("tracked unsolicited presence")
	}
	send(strings.Replace(dm, "pen@", "other@", 1))
	if len(got) != 2 {
		t.Fatal("public not open")
	}
}

func TestRequestJSON(t *testing.T) {
	sch, code := requestSchema(exampleRequest)
	if code != "" {
		t.Fatal(code)
	}
	v, err := strictJSON([]byte(exampleResult))
	if err != nil || sch.Validate(v) != nil {
		t.Fatal("valid output rejected")
	}
	for _, body := range []string{`/new`, `{"prompt":"x","prompt":"x","input":0,"responseSchema":{"type":"number"}}`, exampleRequest + " {}", strings.Repeat("x", maxRequestBytes+1), strings.Replace(exampleRequest, `"input"`, `"to"`, 1)} {
		if _, code := requestSchema(body); code == "" {
			t.Error("accepted invalid envelope")
		}
	}
	for _, s := range []string{`{"type":"object","$ref":"file:///no"}`, `{"type":"array","items":{"type":"string","pattern":".*"}}`, `{"type":"unknown"}`, `{"type":"object","properties":{"a":{"$ref":"https://example.org/"}}}`, `{"type":"integer","minimum":1e99999}`, `{"type":"object","anyOf":[]}`, `{"type":"string","minLength":18446744073709551616}`} {
		if _, code := requestSchema(`{"prompt":"x","input":0,"responseSchema":` + s + `}`); code == "" {
			t.Error("accepted", s)
		}
	}
	for _, out := range []string{`{"labels":[0]}`, `{"labels":[],"labels":[]}`, `{"labels":[],"more":1}`, `{}`, exampleResult + " null", strings.Repeat("[", 64) + strings.Repeat("]", 64)} {
		if v, err := strictJSON([]byte(out)); err == nil && sch.Validate(v) == nil {
			t.Error("accepted", out)
		}
	}
}

func requestTestQueue(t *testing.T, options string) *requestQueue {
	t.Helper()
	t.Setenv("PI_MSG_CONFIG", filepath.Join(t.TempDir(), "test.json"))
	q, err := newRequestQueue(testRequestAccount(t, options))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(q.close)
	return q
}
func testRequestMessage(who, thread string) InboundMessage {
	return InboundMessage{RealJID: who, From: who + "/App", Direct: true, ThreadID: thread, Body: exampleRequest}
}

func TestRequestLedger(t *testing.T) {
	q := requestTestQueue(t, `,"allowedSenders":"*"`)
	if other, err := newRequestQueue(q.account); err == nil {
		other.close()
		t.Fatal("second worker got ledger lock")
	}
	calls, resends := 0, 0
	q.run = func(ctx context.Context, model, body string) ([]byte, error) {
		calls++
		if body != exampleRequest {
			t.Error("not a standalone request")
		}
		return []byte(exampleResult), nil
	}
	var paths []string
	q.upload = func(ctx context.Context, to, path, thread string) (string, error) {
		paths = append(paths, path)
		data, err := os.ReadFile(path)
		if err != nil || string(data) != exampleResult || filepath.Base(path) != "result.json" || thread != "same" {
			t.Fatal("bad upload")
		}
		return "https://example.org/" + to, nil
	}
	q.resend = func(m InboundMessage, url string) error {
		resends++
		if url != "https://example.org/"+m.From {
			t.Fatal("wrong destination")
		}
		return nil
	}
	process := func(q *requestQueue, m InboundMessage) string {
		q.accept(m)
		j := <-q.jobs
		delete(q.pending, j.key)
		return q.process(t.Context(), j)
	}
	a, b := testRequestMessage("pen@x", "same"), testRequestMessage("stash@x", "same")
	for _, m := range []InboundMessage{a, b, a, b} {
		if code := process(q, m); code != "" {
			t.Fatal(code)
		}
	}
	if calls != 2 || resends != 2 {
		t.Fatal(calls, resends)
	}
	for _, path := range paths {
		if _, err := os.Stat(path); !os.IsNotExist(err) {
			t.Fatal("temporary result retained")
		}
	}
	changed := a
	changed.Body += " "
	if code := process(q, changed); code != "conflict" {
		t.Fatal(code)
	}
	raw, err := os.ReadFile(q.path)
	if err != nil || strings.Contains(string(raw), "First") || strings.Contains(string(raw), "pen@") || strings.Contains(string(raw), "https:") {
		t.Fatal("unsafe receipts")
	}
	q.close()
	next, err := newRequestQueue(q.account)
	if err != nil {
		t.Fatal(err)
	}
	defer next.close()
	if code := process(next, a); code != "already_started" {
		t.Fatal("reran after restart", code)
	}
}

func TestRequestFailures(t *testing.T) {
	q := requestTestQueue(t, `,"maxQueued":1`)
	m := testRequestMessage("u@x", "queued")
	q.accept(m)
	q.accept(m)
	m.Body += " "
	q.accept(m)
	q.accept(testRequestMessage("u@x", "next"))
	if len(q.jobs) != 1 || len(q.failures) != 2 || (<-q.failures).code != "conflict" || (<-q.failures).code != "busy" {
		t.Fatal("unexpected queue behaviour")
	}
	q = requestTestQueue(t, `,"allowedSenders":"*"`)
	q.account.Request.timeout = 10 * time.Millisecond
	q.upload = func(context.Context, string, string, string) (string, error) { return "", errors.New("private error") }
	for i, want := range []string{"invalid_result", "upload_failed", "timeout", "rate_limited"} {
		q.run = func(ctx context.Context, _, _ string) ([]byte, error) {
			switch i {
			case 0:
				return []byte(`{}`), nil
			case 1:
				return []byte(exampleResult), nil
			case 2:
				<-ctx.Done()
				return nil, ctx.Err()
			default:
				t.Fatal("ran over limit")
				return nil, nil
			}
		}
		q.accept(testRequestMessage("u@x", fmt.Sprint(i)))
		if code := q.process(t.Context(), <-q.jobs); code != want {
			t.Fatal(code, want)
		}
	}
}

func TestRequestNotificationRetry(t *testing.T) {
	q := requestTestQueue(t, "")
	m := testRequestMessage("u@x", "retry")
	q.run = func(context.Context, string, string) ([]byte, error) { return []byte(exampleResult), nil }
	q.upload = func(context.Context, string, string, string) (string, error) {
		return "https://example.org/link", errors.New("connection lost")
	}
	q.accept(m)
	job := <-q.jobs
	if got := q.process(t.Context(), job); got != "delivery_failed" {
		t.Fatal(got)
	}
	q.run = nil // A retry must not invoke the model again.
	q.upload = nil
	resent := false
	q.resend = func(to InboundMessage, url string) error {
		resent = to.From == m.From && to.ThreadID == m.ThreadID && url == "https://example.org/link"
		return nil
	}
	if got := q.process(t.Context(), job); got != "" || !resent {
		t.Fatal("lost uploaded result", got)
	}
}

func TestRequestPublicAdmission(t *testing.T) {
	q := requestTestQueue(t, `,"allowedSenders":"*"`)
	for i := range 20 {
		q.accept(testRequestMessage("a@x", fmt.Sprint(i)))
	}
	q.accept(testRequestMessage("b@x", "next"))
	if len(q.jobs) != 7 || len(q.failures) != 1 || (<-q.failures).code != "rate_limited" {
		t.Fatal("sender exhausted queue or error slots")
	}
	for i := range 100 {
		q.ledger[fmt.Sprint(i)] = requestReceipt{Started: time.Now()}
	}
	if got := q.process(t.Context(), <-q.jobs); got != "rate_limited" {
		t.Fatal(got)
	}
}

func TestRequestPiIsolation(t *testing.T) {
	dir := t.TempDir()
	t.Setenv("PI_CODING_AGENT_DIR", dir)
	t.Setenv("PI_MSG_ACCOUNT", "must-not-pass")
	t.Setenv("PATH", dir+":"+os.Getenv("PATH"))
	script := `#!/bin/sh
set -eu
test -z "${PI_MSG_ACCOUNT-}"
test "$HOME" = "$PWD"
test ! -e seen
touch seen
for flag in --no-tools --no-session --no-extensions --no-mcp --no-context-files --no-prompt-templates --no-skills --no-approve --print; do
 case " $* " in *" $flag "*) ;; *) exit 1;; esac
done
case "$*" in *private*) exit 1;; esac
cat
`
	if err := os.WriteFile(filepath.Join(dir, "pi"), []byte(script), 0700); err != nil {
		t.Fatal(err)
	}
	for _, body := range []string{`{"private":"one"}`, `{"private":"two"}`} {
		out, err := runRequestPi(t.Context(), "test", body)
		if err != nil || string(out) != body {
			t.Fatal(string(out), err)
		}
	}
}
