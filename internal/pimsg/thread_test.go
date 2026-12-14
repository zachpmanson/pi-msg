package pimsg

import (
	"encoding/json"
	"encoding/xml"
	"io"
	"strings"
	"testing"

	"mellium.im/xmpp/stanza"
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

// Check actual serialized direct children, independent of the outbound Go types.
func checkContentOrigins(t *testing.T, wire string, want int) {
	t.Helper()
	dec := xml.NewDecoder(strings.NewReader(wire))
	seen := make(map[string]bool)
	for {
		var msg struct {
			ID      string `xml:"id,attr"`
			Body    string `xml:"body"`
			Origins []struct {
				ID    string `xml:"id,attr"`
				By    string `xml:"by,attr"`
				Inner string `xml:",innerxml"`
			} `xml:"urn:xmpp:sid:0 origin-id"`
		}
		if err := dec.Decode(&msg); err == io.EOF {
			break
		} else if err != nil {
			t.Fatal(err)
		}
		if msg.Body == "" {
			if len(msg.Origins) != 0 {
				t.Fatal("control stanza carried an origin-id")
			}
			continue
		}
		if msg.ID == "" || seen[msg.ID] || len(msg.Origins) != 1 || msg.Origins[0].ID != msg.ID || msg.Origins[0].By != "" || msg.Origins[0].Inner != "" {
			t.Fatalf("invalid or repeated sender ID %q: origins %+v", msg.ID, msg.Origins)
		}
		seen[msg.ID] = true
	}
	if len(seen) != want {
		t.Fatalf("got %d distinct origins, want %d", len(seen), want)
	}
}

func TestSendMessageThreadWire(t *testing.T) {
	for _, dst := range []struct{ to, typ string }{{"team@muc.x", "groupchat"}, {"zach@x", "chat"}} {
		b, wire, rpc := messageTransportBridge(t, false)
		payload := map[string]any{"action": "send_message", "to": dst.to, "text": strings.Repeat("a", maxBody+10), "threadId": "  Slack:&<  "}
		data, _ := json.Marshal(payload)
		b.handleToolRelay("thread-test", string(data))
		checkContentOrigins(t, wire.String(), 2)
		if !strings.Contains(rpc.String(), "sent:") || strings.Count(wire.String(), "<thread>  Slack:&amp;&lt;  </thread>") != 2 || !strings.Contains(wire.String(), `type="`+dst.typ+`"`) {
			t.Fatalf("failed to send two threaded %s chunks: %s", dst.typ, rpc)
		}
	}
}

func TestFileAnnouncementThreadWire(t *testing.T) {
	const threadID = "  Slack:&<☃  "
	const url = "https://upload.x/test.txt?x=1&y=2"
	for _, tt := range []struct {
		to, thread string
		typ        stanza.MessageType
	}{
		{"team@muc.x", threadID, stanza.GroupChatMessage},
		{"zach@x", threadID, stanza.ChatMessage},
		{"team@muc.x", "", stanza.GroupChatMessage},
	} {
		b, wire, _ := messageTransportBridge(t, false)
		if err := b.xmpp.encodeOOB(tt.to, url, tt.typ, tt.thread); err != nil {
			t.Fatal(err)
		}
		checkContentOrigins(t, wire.String(), 1)
		var msg struct {
			To     string             `xml:"to,attr"`
			Type   stanza.MessageType `xml:"type,attr"`
			Body   string             `xml:"body"`
			Thread []string           `xml:"thread"`
			Link   string             `xml:"jabber:x:oob x>url"`
		}
		if err := xml.NewDecoder(wire).Decode(&msg); err != nil {
			t.Fatal(err)
		}
		if msg.To != tt.to || msg.Type != tt.typ || msg.Body != url || msg.Link != url {
			t.Fatalf("unexpected file stanza: %+v", msg)
		}
		if tt.thread == "" && len(msg.Thread) != 0 || tt.thread != "" && (len(msg.Thread) != 1 || msg.Thread[0] != tt.thread) {
			t.Fatalf("thread elements = %q; want %q (omitted if empty)", msg.Thread, tt.thread)
		}
		if got, want := b.xmpp.recentlySpokeInThread("team@muc.x", threadID), tt.typ == stanza.GroupChatMessage && tt.thread != ""; got != want {
			t.Fatalf("room thread participation = %v, want %v", got, want)
		}
		if b.replied() {
			t.Fatal("a file must not count as the required chat reply")
		}
	}
}

func TestFileRelayRejectsBeforeUpload(t *testing.T) {
	for _, tt := range []struct{ payload, reason string }{
		{`"to":"team@muc.x","threadId":null`, "thread_id must be"},
		{`"to":"team@muc.x","threadId":""`, "thread_id must be"},
		{`"to":"team@muc.x","threadId":"\u0000"`, "thread_id must be"},
		{`"to":"alice@x","threadId":"valid"`, "not an allowed destination"},
	} {
		b, wire, rpc := messageTransportBridge(t, true)
		b.handleToolRelay("file-test", `{"action":"file","path":"/tmp/file.txt",`+tt.payload+`}`)
		if wire.Len() != 0 || !strings.Contains(rpc.String(), tt.reason) {
			t.Fatalf("%s: wire=%s rpc=%s", tt.payload, wire, rpc)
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
