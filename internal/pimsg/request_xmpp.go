package pimsg

import (
	"context"
	"encoding/xml"
	"fmt"
	"io"
	"os"
	"strings"
	"time"

	"mellium.im/xmpp/jid"
	"mellium.im/xmpp/stanza"
)

// Only inspect actual stanza attributes, never an identically named attribute
// in a sender-provided namespace. Never read a sender or return path from JSON.
func requestAttr(start *xml.StartElement, name string) string {
	var result string
	for _, a := range start.Attr {
		if a.Name == (xml.Name{Local: name}) {
			if result != "" {
				return ""
			}
			result = a.Value
		}
	}
	return result
}

// A dedicated ingress avoids normal chat history, replay, slash commands,
// reply resolution and message-ID deduplication (IDs can collide across apps).
func (b *XMPPBridge) readRequest(r xml.TokenReader, start *xml.StartElement) error {
	ns := start.Name.Space
	if (ns != "jabber:client" && ns != "jabber:server") || requestAttr(start, "type") != "chat" {
		return nil
	}
	from, err := jid.Parse(requestAttr(start, "from"))
	if err != nil || from.Localpart() == "" {
		return nil
	}
	sender := from.Bare().String()
	p := b.acct.Request
	if sender == canonicalPeerJID(b.acct.JID) || (!p.public && !p.senders[sender]) {
		return nil
	}
	var body, thread strings.Builder
	var hasBody, hasThread, oversize bool
	var field *strings.Builder
	depth := 0
	for {
		tok, err := r.Token()
		if err == io.EOF {
			break
		}
		if err != nil {
			return err
		}
		switch t := tok.(type) {
		case xml.StartElement:
			if field != nil {
				return nil
			} // nested markup in body/thread
			if depth == 0 {
				switch t.Name {
				case xml.Name{Space: ns, Local: "body"}:
					if hasBody {
						return nil
					}
					hasBody = true
					field = &body
				case xml.Name{Space: ns, Local: "thread"}:
					if hasThread {
						return nil
					}
					hasThread = true
					field = &thread
				case xml.Name{Space: "urn:xmpp:delay", Local: "delay"}:
					stamp, err := time.Parse(time.RFC3339, requestAttr(&t, "stamp"))
					if err != nil || !recentDirectDelay(stamp, time.Now()) {
						return nil
					}
				case xml.Name{Space: mamNS, Local: "result"}, xml.Name{Space: "jabber:x:oob", Local: "x"}, xml.Name{Space: "http://jabber.org/protocol/muc#user", Local: "x"}, xml.Name{Space: "urn:xmpp:carbons:2", Local: "sent"}, xml.Name{Space: "urn:xmpp:carbons:2", Local: "received"}, xml.Name{Space: "urn:xmpp:forward:0", Local: "forwarded"}:
					return nil
				}
			}
			depth++
		case xml.CharData:
			if field == &thread && thread.Len()+len(t) > 128 {
				return nil
			}
			if field == &body && body.Len()+len(t) > maxRequestBytes {
				oversize = true
			}
			if field != nil && (field != &body || !oversize) {
				field.Write(t)
			}
		case xml.EndElement:
			if depth == 0 {
				continue
			}
			depth--
			if depth == 0 {
				field = nil
			}
		}
	}
	if !hasBody || depth != 0 || !validThreadID(thread.String()) {
		return nil
	}
	msg := InboundMessage{Direct: true, From: from.String(), RealJID: sender, ThreadID: thread.String(), Body: body.String()}
	if oversize {
		msg.Body = oversizedRequest
	}
	b.onMsg(msg)
	return nil
}

var oversizedRequest = strings.Repeat(" ", maxRequestBytes+1)

// Errors are normal messages, never chat requests; two open receivers cannot
// start a loop by answering each other's error or OOB stanzas.
func (b *XMPPBridge) sendRequestError(m InboundMessage, code string) {
	_, err := b.encodeChat(m.From, `{"error":"`+code+`"}`, stanza.NormalMessage, nil, m.ThreadID)
	if err != nil {
		fmt.Fprintln(os.Stderr, "pi-msg: request error delivery failed")
	}
}

func runRequestAccount(ctx context.Context, a ResolvedAccount) error {
	q, err := newRequestQueue(a)
	if err != nil {
		return err
	}
	defer q.close()
	b := newRequestBridge(q)
	go b.Run(ctx, func() { fmt.Fprintln(os.Stderr, "pi-msg: request receiver online") })
	go q.errors(ctx)
	defer func() {
		if s := b.currentSession(); s != nil {
			closeSession(b, s)
		}
	}()
	q.work(ctx)
	return nil
}

func newRequestBridge(q *requestQueue) *XMPPBridge {
	b := NewXMPPBridge(q.account, q.accept, nil)
	q.sendError = b.sendRequestError
	q.upload = b.sendFileContext
	q.resend = func(m InboundMessage, url string) error {
		return b.encodeOOB(m.From, url, stanza.ChatMessage, m.ThreadID)
	}
	return b
}
