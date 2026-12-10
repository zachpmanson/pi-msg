package pimsg

import (
	"encoding/json"
	"testing"
	"time"
)

func TestThreadParticipationRouting(t *testing.T) {
	for _, tt := range []struct {
		name, body, thread, reply string
		peer, admitted            bool
		want                      roomAction
	}{
		{"same thread", "any update?", "A", "", false, false, actionCanonical},
		{"other thread, even with idle fan-out enabled", "any update?", "B", "", false, false, actionNotOurs},
		{"expired thread", "any update?", "old", "", false, false, actionNotOurs},
		{"unthreaded unchanged", "any update?", "", "", false, false, actionCanonical},
		{"explicit tag", "@pi any update?", "B", "", false, false, actionCanonical},
		{"explicit other tag in our thread", "@peppy any update?", "A", "", false, false, actionNotOurs},
		{"explicit free", "@free any update?", "B", "", false, false, actionCanonical},
		{"explicit all", "@all any update?", "B", "", false, false, actionCanonical},
		{"direct stanza reply", "any update?", "B", "mine", false, false, actionCanonical},
		{"unknown stanza reply does not fan out", "any update?", "A", "other", false, false, actionNotOurs},
		{"peer chatter", "any update?", "A", "", true, false, actionNotOurs},
		{"durably admitted before restart", "any update?", "B", "", false, true, actionCanonical},
	} {
		t.Run(tt.name, func(t *testing.T) {
			b, room := roomWith("peppy")
			b.acct.UntaggedOwnerToFree = true
			setShow(b, "away", true)
			b.xmpp.noteSpoke(room)
			b.xmpp.noteThreadSpoke(room, "A", time.Now())
			b.xmpp.noteThreadSpoke(room, "old", time.Now().Add(-9*time.Hour))
			b.xmpp.noteThreadSpoke("other@muc.x.com", "B", time.Now())
			b.xmpp.recordRoomReply(room, "mine", "", room, "prior reply", true, false)
			got, _, _ := b.classify(InboundMessage{Room: room, Body: tt.body, ThreadID: tt.thread, ReplyToID: tt.reply, FromOwner: !tt.peer, Addressed: tt.admitted})
			if got != tt.want {
				t.Fatalf("classify = %v, want %v", got, tt.want)
			}
		})
	}
}

func TestThreadParticipationUsesItsOwnTimeout(t *testing.T) {
	const room = "team@muc.x.com"
	for _, tc := range []struct {
		name, xa, window string
		want             time.Duration
	}{
		{"default without XA", "", "", 8 * time.Hour},
		{"default with short XA", "20m", "", 8 * time.Hour},
		{"explicit override with long XA", "8h", "2h", 2 * time.Hour},
		{"invalid duration", "", "never", 0},
		{"zero duration", "", "0s", 0},
		{"negative duration", "", "-1m", 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cfg := &Config{Accounts: map[string]Account{"pi": {JID: "pi@x.com", Owner: "zach@x.com", Password: "fixture-only", AwayTimeout: "5m", AutoreconcileTimeout: tc.xa, ThreadParticipationTimeout: tc.window}}}
			acct, err := resolveAccount(cfg, "pi")
			if tc.want == 0 {
				if err == nil {
					t.Fatal("invalid threadParticipationTimeout was accepted")
				}
				return
			}
			if err != nil || acct.ThreadParticipationTimeout != tc.want {
				t.Fatalf("threadParticipationTimeout = %v, err = %v, want %v", acct.ThreadParticipationTimeout, err, tc.want)
			}
			acct.Rooms = []string{room}
			b := newTestBridge(acct)
			now := time.Now()
			b.xmpp.noteThreadSpoke(room, "recent", now.Add(-tc.want+time.Minute))
			b.xmpp.noteThreadSpoke(room, "expired", now.Add(-tc.want-time.Minute))
			spokeAgo(b, room, 30*time.Minute)
			for _, c := range []struct {
				thread string
				want   roomAction
			}{{"recent", actionCanonical}, {"expired", actionNotOurs}, {"", actionNotOurs}} {
				if got, _, _ := b.classify(InboundMessage{Room: room, FromOwner: true, ThreadID: c.thread, Body: "status please"}); got != c.want {
					t.Errorf("thread %q: classify = %v, want %v", c.thread, got, c.want)
				}
			}
		})
	}
}

func TestThreadParticipationFromRoomSendAndRootEcho(t *testing.T) {
	b, _, rpc := messageTransportBridge(t, false)
	const room = "team@muc.x"
	request, err := json.Marshal(map[string]string{"action": "send_message", "to": room, "text": "reply", "threadId": "opaque"})
	if err != nil {
		t.Fatal(err)
	}
	b.handleToolRelay("thread-participation", string(request))
	if !b.xmpp.recentlySpokeInThread(room, "opaque") || !b.xmpp.RecentlySpoke(room) {
		t.Fatalf("successful threaded send did not count as participation: %s", rpc)
	}
	const own = "pi"
	b.xmpp.selfNick[room] = own
	b.xmpp.dispatchRoom(incomingMsg{from: room + "/" + own, typ: "groupchat", body: "root", id: "mine", roomStanzaID: "assigned-root"})
	b.xmpp.dispatchRoom(incomingMsg{from: room + "/" + own, typ: "groupchat", body: "reply", id: "nested", roomStanzaID: "assigned-nested", threadID: "opaque"})
	b.xmpp.dispatchRoom(incomingMsg{from: room + "/peer", typ: "groupchat", body: "root", id: "peer", roomStanzaID: "assigned-peer"})
	b.xmpp.dispatchRoom(incomingMsg{from: room + "/" + own, typ: "groupchat", body: "old root", id: "old", roomStanzaID: "assigned-old", delay: true})
	if !b.xmpp.recentlySpokeInThread(room, "assigned-root") {
		t.Error("own root did not enroll via its room-assigned stanza ID")
	}
	for _, id := range []string{"mine", "assigned-nested", "assigned-peer", "assigned-old"} {
		if b.xmpp.recentlySpokeInThread(room, id) {
			t.Errorf("unexpected participation in %q", id)
		}
	}
}
