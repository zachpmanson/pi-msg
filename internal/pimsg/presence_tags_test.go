package pimsg

import (
	"slices"
	"testing"
)

func TestRoomPresenceTags(t *testing.T) {
	for _, tc := range []struct {
		show string
		ran  bool
		want []string
	}{
		{"", false, []string{"online", "awake", "free"}},
		{"", true, []string{"online", "awake"}},
		{"chat", true, []string{"online", "awake"}},
		{"dnd", false, []string{"busy", "awake"}},
		{"dnd", true, []string{"busy", "awake"}},
		{"away", true, []string{"away", "free"}},
		{"xa", true, []string{"away", "free"}},
	} {
		b, room := roomWith("peer")
		setShow(b, tc.show, tc.ran)
		for _, tag := range []string{"online", "busy", "awake", "away", "free"} {
			m := InboundMessage{Room: room, ThreadID: "new", Body: "@" + tag + " status?"}
			eligible := slices.Contains(tc.want, tag)
			for _, owner := range []bool{false, true} {
				m.FromOwner = owner
				want := actionNotOurs
				if eligible {
					want = actionCommentary
					if owner {
						want = actionCanonical
					}
				}
				if got, _, _ := b.classify(m); got != want {
					t.Errorf("@%s show=%q ran=%t owner=%t: got %v, want %v", tag, tc.show, tc.ran, owner, got, want)
				}
			}
		}
	}
}

func TestRoomPresenceTagCombinations(t *testing.T) {
	b, room := roomWith("peer")
	setShow(b, "dnd", true)
	for _, tc := range []struct {
		body string
		want roomAction
	}{
		{"@away @BUSY, status?", actionCommentary},
		{"@online @pi", actionCommentary},
		{"@away @all", actionCommentary},
		{"@away pi: ping", actionNotOurs},
		{"busy @busier user@busy `@awake`\n> @busy", actionNotOurs},
	} {
		if got, _, _ := b.classify(InboundMessage{Room: room, Body: tc.body}); got != tc.want {
			t.Errorf("%q: got %v, want %v", tc.body, got, tc.want)
		}
	}
	for _, tag := range []string{"@online", "@awake", "@busy", "@away"} {
		unknown, _ := b.unknownHandles(room, tag)
		if len(unknown) != 0 || !b.addressesRoom(room, tag) {
			t.Errorf("%s caused an outbound routing warning", tag)
		}
	}
}
