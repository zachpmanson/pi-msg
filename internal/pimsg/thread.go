package pimsg

import (
	"encoding/json"
	"encoding/xml"
	"fmt"
	"strings"
	"unicode/utf8"
)

// A thread ID is opaque XML character data, not a stanza ID or routing key.
func validThreadID(id string) bool {
	return strings.TrimSpace(id) != "" && utf8.ValidString(id) && !strings.ContainsFunc(id, func(r rune) bool {
		return (r < 0x20 && r != '\t' && r != '\n' && r != '\r') || r == 0xfffe || r == 0xffff
	})
}

func parseThreadID(raw json.RawMessage) (string, error) {
	if len(raw) == 0 {
		return "", nil
	}
	var id string
	if err := json.Unmarshal(raw, &id); err != nil || !validThreadID(id) {
		return "", fmt.Errorf("thread_id must be a non-empty XML text string")
	}
	return id, nil
}

// messageThread reads only a direct, core <thread> child of the message.
// In particular, forwarded or quoted threads cannot label the outer message.
func messageThread(toks []xml.Token, space string) string {
	if space != "jabber:client" && space != "jabber:server" && space != "" {
		return ""
	}
	depth := 0
	for i, tok := range toks {
		switch el := tok.(type) {
		case xml.StartElement:
			if depth == 0 && el.Name == (xml.Name{Space: space, Local: "thread"}) {
				return threadText(toks[i+1:], el.Name)
			}
			depth++
		case xml.EndElement:
			if depth == 0 {
				return ""
			}
			depth--
		}
	}
	return ""
}

func threadText(toks []xml.Token, name xml.Name) string {
	var text strings.Builder
	for _, tok := range toks {
		switch el := tok.(type) {
		case xml.CharData:
			text.Write(el)
		case xml.StartElement:
			return ""
		case xml.EndElement:
			if id := text.String(); el.Name == name && validThreadID(id) {
				return id
			}
			return ""
		}
	}
	return ""
}
