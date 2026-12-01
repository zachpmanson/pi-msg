package pimsg

import (
	"fmt"
	"strings"
)

// The stanza header/inbox retain the sender's ID. Lifecycle and tool reactions
// to groupchat instead use the ID assigned by the room itself.
func (b *Bridge) setInboundReactTarget(m InboundMessage) {
	if m.Room != "" {
		to, id := m.Room, m.RoomStanzaID
		// Retain the destination even with reactions disabled so the explicit
		// tool can say why it cannot send. Suppress lifecycle reactions below.
		if !b.acct.ReactionsFor(to) {
			id = ""
		}
		b.setLifecycleReactTarget(to, id)
		return
	}
	b.setLifecycleReactTarget(m.From, m.ID)
}

type reactionTarget struct{ to, id string }

func (b *XMPPBridge) resolveReactionTarget(id, hint string) (reactionTarget, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	var targets []reactionTarget
	add := func(t reactionTarget) {
		for _, existing := range targets {
			if existing == t || (existing.id == t.id && bareJid(existing.to) == bareJid(t.to)) {
				return
			}
		}
		targets = append(targets, t)
	}
	scope := bareJid(hint)
	for _, room := range b.acct.Rooms {
		room = bareJid(room)
		if scope != "" && scope != room {
			continue
		}
		for _, history := range []map[string]msgHistoryEntry{b.msgHistory, b.readHistory} {
			if e, ok := history[mucReplyKey(room, id)]; ok && e.RoomStanzaID != "" {
				add(reactionTarget{room, e.RoomStanzaID})
			}
			if e, ok := history[mucSenderKey(room, id)]; ok && e.RoomStanzaID != "" {
				add(reactionTarget{room, e.RoomStanzaID})
			}
		}
	}
	for _, history := range []map[string]msgHistoryEntry{b.msgHistory, b.readHistory} {
		if e, ok := history[id]; ok && !b.isRoomJID(bareJid(e.FromJID)) {
			peer := e.ConversationJID
			if peer == "" {
				peer = e.FromJID
			}
			if peer != "" && (scope == "" || scope == bareJid(peer)) {
				add(reactionTarget{peer, id})
			}
		}
	}
	if len(targets) == 1 {
		return targets[0], nil
	}
	if len(targets) > 1 {
		return reactionTarget{}, fmt.Errorf("reaction target %q is ambiguous; specify the conversation and use its room stanza ID", id)
	}
	return reactionTarget{}, fmt.Errorf("reaction target %q not found in message history for this conversation or has no room-assigned stanza ID; use read_messages", id)
}

func (b *Bridge) sendToolReaction(id, hint, emoji string) error {
	if b.xmpp == nil {
		return fmt.Errorf("no XMPP connection")
	}
	target := reactionTarget{strings.TrimSpace(hint), strings.TrimSpace(id)}
	lookup := target.id != ""
	if !lookup {
		b.mu.Lock()
		target = reactionTarget{b.reactTo, b.reactID}
		lookup = b.reactNeedsLookup
		b.mu.Unlock()
	}
	if lookup {
		resolved, err := b.xmpp.resolveReactionTarget(target.id, target.to)
		if err != nil {
			return err
		}
		target = resolved
	}
	if b.xmpp.isRoomJID(bareJid(target.to)) && !b.acct.ReactionsFor(target.to) {
		return fmt.Errorf("reactions are disabled for room %s", target.to)
	}
	if target.to == "" || target.id == "" {
		return fmt.Errorf("no reaction target (room messages require a room-assigned stanza ID)")
	}
	return b.xmpp.encodeReaction(target.to, target.id, []string{emoji})
}
