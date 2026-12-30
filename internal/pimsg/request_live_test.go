package pimsg

import (
	"context"
	"encoding/json"
	"encoding/xml"
	"io"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"mellium.im/xmlstream"
	"mellium.im/xmpp"
	"mellium.im/xmpp/jid"
	"mellium.im/xmpp/stanza"
)

// Opt in with three disposable accounts only. No provider credentials, live
// personas, room joins, chat sessions or writes to the supplied config dir.
func TestLiveRequest(t *testing.T) {
	file := os.Getenv("PI_MSG_LIVE_REQUEST_CONFIG")
	if file == "" {
		t.Skip("disposable XMPP credentials not supplied")
	}
	cfg, err := loadConfig(file)
	if err != nil {
		t.Fatal("invalid fixture config")
	}
	origin, err := url.Parse(os.Getenv("PI_MSG_LIVE_UPLOAD_ORIGIN"))
	if err != nil || origin.Scheme != "https" || origin.Host == "" {
		t.Fatal("specify HTTPS upload origin")
	}
	dir := t.TempDir()
	t.Setenv("PI_MSG_CONFIG", filepath.Join(dir, "config.json"))
	t.Setenv("PI_CODING_AGENT_DIR", dir)
	t.Setenv("PATH", dir+":"+os.Getenv("PATH"))
	if err := os.WriteFile(filepath.Join(dir, "pi"), []byte(`#!/bin/sh
set -eu
case "$(cat)" in
 *First*) printf '%s' '{"labels":["First"]}';;
 *Second*) printf '%s' '{"labels":["Second"]}';;
 *Third*) printf '%s' '{"labels":["Third"]}';;
 *) exit 1;;
esac
`), 0700); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(t.Context(), 25*time.Second)
	defer cancel()
	account := func(name string) ResolvedAccount {
		a, err := resolveAccount(cfg, name)
		if err != nil || a.RoomMode() || a.Avatar != "" {
			t.Fatal("expected disposable DM fixture", name)
		}
		return a
	}
	receiver := account("receiver")
	if receiver.Request == nil || receiver.Request.public {
		t.Fatal("expected private request receiver")
	}
	q, err := newRequestQueue(receiver)
	if err != nil {
		t.Fatal(err)
	}
	defer q.close()
	b := newRequestBridge(q)
	online := make(chan struct{}, 1)
	go b.Run(ctx, func() {
		select {
		case online <- struct{}{}:
		default:
		}
	})
	select {
	case <-online:
	case <-ctx.Done():
		t.Fatal("receiver not online")
	}
	done := make(chan struct{})
	go func() { defer close(done); q.work(ctx) }()
	go q.errors(ctx)
	defer func() {
		cancel()
		if s := b.currentSession(); s != nil {
			closeSession(b, s)
		}
		<-done
	}()
	thread, next, invalid := newStanzaID(), newStanzaID(), newStanzaID()
	type result struct{ body, link, typ, id string }
	type caller struct {
		replies <-chan result
		send    func(string, string)
	}
	connect := func(name string) caller {
		a := account(name)
		c := NewXMPPBridge(a, nil, nil)
		session, err := c.connect(ctx)
		if err != nil {
			t.Fatal("caller connection failed", name)
		}
		t.Cleanup(func() { closeSession(c, session) })
		ch := make(chan result, 3)
		go session.Serve(xmpp.HandlerFunc(func(r xmlstream.TokenReadEncoder, start *xml.StartElement) error {
			if start.Name.Local != "message" || bareJid(requestAttr(start, "from")) != receiver.JID {
				return nil
			}
			toks, err := xmlstream.ReadAll(r)
			if err != nil {
				return err
			}
			id := messageThread(toks, start.Name.Space)
			if id == thread || id == next || id == invalid {
				select {
				case ch <- result{childText(toks, "body"), childTextNestedURL(toks), requestAttr(start, "type"), id}:
				case <-ctx.Done():
				}
			}
			return nil
		}))
		if err := c.encodePresenceTo(session, "", "", ""); err != nil {
			t.Fatal(err)
		}
		return caller{ch, func(id, body string) {
			msg := chatStanza(newStanzaID(), jid.MustParse(receiver.JID), stanza.ChatMessage, body, nil, id)
			if err := session.Encode(ctx, msg); err != nil {
				t.Fatal(err)
			}
		}}
	}
	one, two := connect("one"), connect("two")
	one.send(thread, exampleRequest)
	two.send(thread, strings.ReplaceAll(exampleRequest, "First", "Second"))
	one.send(next, strings.ReplaceAll(exampleRequest, "First", "Third"))
	client := http.Client{Timeout: 8 * time.Second, CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }}
	check := func(c caller, id, label string) string {
		select {
		case got := <-c.replies:
			if got.id != id {
				t.Fatal("unexpected thread")
			}
			u, e := url.Parse(got.link)
			if e != nil || u.Scheme != "https" || u.Host != origin.Host || u.User != nil || got.body != got.link || got.typ != "chat" || filepath.Base(u.Path) != "result.json" {
				var failure struct{ Error string }
				_ = json.Unmarshal([]byte(got.body), &failure)
				t.Fatalf("missing trusted threaded OOB file (%s)", failure.Error)
			}
			resp, err := client.Get(got.link)
			if err != nil {
				t.Fatal("download failed")
			}
			data, err := io.ReadAll(io.LimitReader(resp.Body, 1024))
			resp.Body.Close()
			if err != nil || resp.StatusCode != http.StatusOK || string(data) != strings.ReplaceAll(exampleResult, "First", label) {
				t.Fatal("incorrect downloaded JSON for", label)
			}
			return got.link
		case <-ctx.Done():
			t.Fatal("missing correlated reply", label)
			return ""
		}
	}
	link := check(one, thread, "First")
	check(two, thread, "Second")
	check(one, next, "Third")
	one.send(thread, exampleRequest)
	if check(one, thread, "First") != link {
		t.Fatal("retry uploaded another file")
	}
	one.send(invalid, "/new")
	select {
	case got := <-one.replies:
		if got.id != invalid || got.link != "" || got.body != `{"error":"invalid_request"}` || got.typ == "chat" {
			t.Fatal("unexpected command response")
		}
	case <-ctx.Done():
		t.Fatal("missing threaded error")
	}
}

func childTextNestedURL(toks []xml.Token) string {
	for i, tok := range toks {
		if start, ok := tok.(xml.StartElement); ok && start.Name == (xml.Name{Space: "jabber:x:oob", Local: "x"}) {
			return childText(toks[i+1:], "url")
		}
	}
	return ""
}
