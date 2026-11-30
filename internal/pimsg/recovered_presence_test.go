package pimsg

import (
	"bytes"
	"context"
	"encoding/xml"
	"io"
	"strings"
	"testing"

	"mellium.im/xmpp"
	"mellium.im/xmpp/jid"
)

func TestRecoveredPresenceTransport(t *testing.T) {
	b, rpc := inboundPresenceBridge(t)
	b.ctx = context.Background()
	wire := new(bytes.Buffer)
	session, err := xmpp.NewSession(context.Background(), jid.JID{}, jid.JID{}, wire, xmpp.Ready,
		xmpp.NewNegotiator(func(*xmpp.Session, *xmpp.StreamConfig) xmpp.StreamConfig { return xmpp.StreamConfig{} }))
	if err != nil {
		t.Fatal(err)
	}
	b.xmpp.session, b.xmpp.online = session, true
	for _, room := range b.acct.Rooms {
		b.xmpp.selfNick[room] = "pi"
	}
	b.xmpp.SetPresence("away", "idle activity")
	wire.Reset()
	b.deliverRecovered(nil, nil)
	if wire.Len() != 0 {
		t.Fatalf("empty recovery emitted: %s", wire)
	}
	b.deliverRecovered([]InboundMessage{
		{ID: "one", From: b.acct.Owner, Direct: true, FromOwner: true, Body: "first recovery probe"},
		{ID: "two", From: b.acct.Owner, Direct: true, FromOwner: true, Body: "second recovery probe"},
	}, nil)
	trace := rpc.String()
	first, second := strings.Index(trace, "first recovery probe"), strings.Index(trace, "second recovery probe")
	if first < 0 || second <= first {
		t.Fatalf("recovered prompts missing or out of order: %s", trace)
	}
	decoder := xml.NewDecoder(wire)
	started := map[string]bool{}
	last := map[string]string{}
	for {
		var stanza struct {
			XMLName xml.Name
			To      string `xml:"to,attr"`
			Show    string `xml:"show"`
			Status  string `xml:"status"`
			Body    string `xml:"body"`
		}
		if err := decoder.Decode(&stanza); err == io.EOF {
			break
		} else if err != nil {
			t.Fatal(err)
		}
		if stanza.XMLName.Local == "message" && strings.Contains(stanza.Body, "catching up") {
			t.Fatalf("recovery emitted a chat notification: %+v", stanza)
		}
		if stanza.XMLName.Local != "presence" {
			continue
		}
		if stanza.Status == "Back online, catching up on 2 messages" && stanza.Show == "away" {
			started[stanza.To] = true
		}
		last[stanza.To] = stanza.Show + "/" + stanza.Status
	}
	for _, to := range []string{"", "testing@muc.x/pi", "agents@muc.x/pi"} {
		if !started[to] || last[to] != "dnd/thinking…" {
			t.Errorf("target %q: catch-up=%t final=%q", to, started[to], last[to])
		}
	}
}

func TestRecoveryPresenceDoesNotStickOnPendingRoomJoin(t *testing.T) {
	b, _ := inboundPresenceBridge(t)
	wire := new(bytes.Buffer)
	session, err := xmpp.NewSession(context.Background(), jid.JID{}, jid.JID{}, wire, xmpp.Ready,
		xmpp.NewNegotiator(func(*xmpp.Session, *xmpp.StreamConfig) xmpp.StreamConfig { return xmpp.StreamConfig{} }))
	if err != nil {
		t.Fatal(err)
	}
	b.xmpp.session, b.xmpp.online = session, true
	b.xmpp.SetPresence("dnd", "working…")
	end := b.xmpp.beginRecoveryPresence(2)
	wire.Reset()
	if err := b.xmpp.joinRoom(b.acct.Rooms[0]); err != nil {
		t.Fatal(err)
	}
	if got := wire.String(); !strings.Contains(got, "<status>working…</status>") || strings.Contains(got, "catching up") {
		t.Errorf("pending room join didn't use normal status: %s", got)
	}
	end()
}

func TestOverlappingRecoveryPresence(t *testing.T) {
	var b XMPPBridge
	b.SetPresence("xa", "extended away")
	endFirst := b.beginRecoveryPresence(1)
	assertPresence := func(show, status string) {
		t.Helper()
		if s, msg := b.currentPresence(); s != show || msg != status {
			t.Fatalf("presence = %q/%q, want %q/%q", s, msg, show, status)
		}
	}
	assertPresence("xa", "Back online, catching up on 1 message")
	endSecond := b.beginRecoveryPresence(2)
	b.SetPresence("dnd", "working…")
	assertPresence("dnd", "Back online, catching up on 3 messages")
	endFirst()
	assertPresence("dnd", "Back online, catching up on 2 messages")
	endSecond()
	assertPresence("dnd", "working…")
}
