package pimsg

import (
	"encoding/json"
	"strings"
	"testing"
)

func TestRoomReactionTargetWire(t *testing.T) {
	for _, tc := range []struct {
		name, id, hint, wantID, wantErr string
		archived, disabled, offline     bool
	}{
		{name: "implicit", wantID: "room-id"},
		{name: "explicit sender", id: "sender-id", wantID: "room-id"},
		{name: "explicit room", id: "room-id", wantID: "room-id"},
		{name: "archived only", id: "room-id", hint: "team@muc.x", archived: true, wantID: "room-id"},
		{name: "archived sender", id: "sender-id", archived: true, wantID: "room-id"},
		{name: "wrong hint", id: "room-id", hint: "other@muc.x", wantErr: "not found"},
		{name: "unknown with hint", id: "unknown", hint: "team@muc.x", wantErr: "not found"},
		{name: "no stable ID", id: "unassigned", wantErr: "no room-assigned"},
		{name: "implicit disabled", disabled: true, wantErr: "disabled"},
		{name: "explicit disabled", id: "room-id", disabled: true, wantErr: "disabled"},
		{name: "offline", id: "room-id", offline: true, wantErr: "not online"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			b, wire, rpc := messageTransportBridge(t, false)
			b.acct.RoomReactions = !tc.disabled
			m := InboundMessage{Room: "team@muc.x", From: "team@muc.x/alice", ID: "sender-id", RoomStanzaID: "room-id", Body: "hello"}
			if tc.archived {
				b.xmpp.recordReadHistory([]InboundMessage{m}, m.Room)
			} else {
				b.xmpp.recordInboundMessage(m.ID, m.From, m.Body, false)
				b.xmpp.recordRoomReply(m.Room, m.ID, m.RoomStanzaID, m.From, m.Body, false, false)
			}
			b.xmpp.recordRoomReply(m.Room, "unassigned", "", m.From, "other", false, false)
			b.setInboundReactTarget(m)
			if tc.offline {
				b.xmpp.session = nil
			}
			payload, _ := json.Marshal(map[string]string{"action": "react", "messageId": tc.id, "from": tc.hint, "emoji": "👍"})
			b.handleToolRelay("reaction", string(payload))
			if tc.wantErr != "" {
				if wire.Len() != 0 || !strings.Contains(rpc.String(), tc.wantErr) {
					t.Fatalf("wrong failure: wire=%s response=%s", wire, rpc)
				}
				return
			}
			for _, want := range []string{`to="team@muc.x" type="groupchat"`, `<reactions xmlns="urn:xmpp:reactions:0" id="` + tc.wantID + `"`, `<reaction>👍</reaction>`, `<store xmlns="urn:xmpp:hints">`} {
				if !strings.Contains(wire.String(), want) {
					t.Fatalf("missing %q in %s", want, wire)
				}
			}
			if !strings.Contains(rpc.String(), `"ok"`) {
				t.Fatal(rpc.String())
			}
		})
	}
}

func TestDirectReactionTargetWire(t *testing.T) {
	b, wire, rpc := messageTransportBridge(t, false)
	b.xmpp.recordInboundMessage("direct-id", "zach@x/phone", "hello", true)
	b.handleToolRelay("reaction", `{"action":"react","messageId":"direct-id","emoji":"👍"}`)
	for _, want := range []string{`to="zach@x/phone" type="chat"`, `<reactions xmlns="urn:xmpp:reactions:0" id="direct-id"`, `<store xmlns="urn:xmpp:hints">`} {
		if !strings.Contains(wire.String(), want) {
			t.Fatalf("missing %q in %s (%s)", want, wire, rpc)
		}
	}
}

func TestRoomReactionTargetArchivesWithoutSenderID(t *testing.T) {
	b, _, _ := messageTransportBridge(t, false)
	m := InboundMessage{Room: "team@muc.x", From: "team@muc.x/alice", RoomStanzaID: "stable-only"}
	b.xmpp.recordReadHistory([]InboundMessage{m}, m.Room)
	target, err := b.xmpp.resolveReactionTarget("stable-only", "")
	if err != nil || target != (reactionTarget{m.Room, "stable-only"}) {
		t.Fatalf("target=%+v err=%v", target, err)
	}
	if got := formatMessagesRead(m.Room, []InboundMessage{m}, true, "newest"); !strings.Contains(got, "[room-stanza stable-only]") {
		t.Fatal(got)
	}
}
