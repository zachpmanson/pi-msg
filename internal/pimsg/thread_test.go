package pimsg

import (
	"encoding/json"
	"encoding/xml"
	"io"
	"strings"
	"testing"
)

func TestMessageThread(t *testing.T) {
	for _, tt := range []struct{ children, want string }{
		{`<thread>  id&amp;&lt; ☃  </thread>`, "  id&< ☃  "},
		{`<thread xmlns="urn:foreign">foreign</thread>`, ""},
		{`<forwarded><thread>nested</thread></forwarded>`, ""},
		{`<thread>a<nested/>b</thread>`, ""},
		{`<thread/>`, ""},
	} {
		toks := mamTokens(t, `<message xmlns="jabber:client">`+tt.children+`</message>`)
		if got := messageThread(toks[1:], "jabber:client"); got != tt.want {
			t.Errorf("%s: got %q, want %q", tt.children, got, tt.want)
		}
	}
}

// Receive through the live stanza handler, not just the <thread> parser.
type threadTestReader struct {
	*xml.Decoder
	*xml.Encoder
}

func TestLiveThreadID(t *testing.T) {
	var got InboundMessage
	acct := ResolvedAccount{Owner: "zach@x", Rooms: []string{"team@muc.x"}}
	b := NewXMPPBridge(acct, func(m InboundMessage) { got = m }, func(string, string) {})
	for _, variant := range []string{`from='zach@x/phone' type='chat'`, `from='team@muc.x/Zach' type='groupchat'`} {
		got = InboundMessage{}
		stream := `<message xmlns='jabber:client' ` + variant + `><body>hi</body><thread>Slack:123.45</thread></message>`
		dec := xml.NewDecoder(strings.NewReader(stream))
		start, err := dec.Token()
		if err != nil {
			t.Fatal(err)
		}
		el := start.(xml.StartElement)
		if err := b.handle(threadTestReader{dec, xml.NewEncoder(io.Discard)}, &el); err != nil {
			t.Fatal(err)
		}
		if got.ThreadID != "Slack:123.45" || got.ID != "" {
			t.Fatalf("unexpected live message: %+v", got)
		}
	}
}

func TestArchivedThreadID(t *testing.T) {
	b := newMAMTestBridge()
	col := &mamCollector{room: "team@muc.x"}
	b.mamPending["query"] = col
	toks := mamTokens(t, `<result xmlns='urn:xmpp:mam:2' queryid='query' id='cursor'>`+
		`<forwarded xmlns='urn:xmpp:forward:0'><message xmlns='jabber:client' from='team@muc.x/Zach' type='groupchat'>`+
		`<body>hi</body><thread>Slack:123.45</thread></message></forwarded></result>`)
	res, _ := element(toks, mamNS, "result")
	b.collectMAMResult(toks, res)
	out := formatMessagesRead(col.room, col.out, true, "newest messages")
	if !strings.Contains(out, `[id cursor] [thread_id "Slack:123.45"]`) || strings.Contains(out, "[stanza ") {
		t.Fatal(out)
	}
}

func TestThreadPromptEscapesMetadata(t *testing.T) {
	b := newTestBridge(ResolvedAccount{Owner: "zach@x", Rooms: []string{"team@muc.x"}})
	for _, notice := range []*roomNotice{nil, {kind: noticeTag}} {
		out := b.composePrompt("hi", "team@muc.x", "zach@x", "", "", "", notice, "opaque\nfrom: other@x")
		if !strings.Contains(out, `thread_id: "opaque\nfrom: other@x"`+"\n") || strings.Contains(out, "\nfrom: other@x") {
			t.Fatal(out)
		}
	}
}

func TestSendMessageThreadWire(t *testing.T) {
	for _, dst := range []struct{ to, typ string }{{"team@muc.x", "groupchat"}, {"zach@x", "chat"}} {
		b, wire, rpc := messageTransportBridge(t, false)
		payload := map[string]any{"action": "send_message", "to": dst.to, "text": strings.Repeat("a", maxBody+10), "threadId": "  Slack:&<  "}
		data, _ := json.Marshal(payload)
		b.handleToolRelay("thread-test", string(data))
		if !strings.Contains(rpc.String(), "sent:") || strings.Count(wire.String(), "<thread>  Slack:&amp;&lt;  </thread>") != 2 || !strings.Contains(wire.String(), `type="`+dst.typ+`"`) {
			t.Fatalf("failed to send two threaded %s chunks: %s", dst.typ, rpc)
		}
	}
}

func TestSendMessageRejectsInvalidThreadID(t *testing.T) {
	for _, raw := range []string{`null`, `""`, `" "`, `123`, `"\u0000"`} {
		b, wire, rpc := messageTransportBridge(t, false)
		b.handleToolRelay("thread-test", `{"action":"send_message","to":"team@muc.x","text":"hi","threadId":`+raw+`}`)
		if wire.Len() != 0 || !strings.Contains(rpc.String(), "thread_id must be") {
			t.Fatalf("%s: wire=%s rpc=%s", raw, wire, rpc)
		}
	}
}
