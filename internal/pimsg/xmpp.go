package pimsg

import (
	"context"
	"crypto/rand"
	"crypto/sha1"
	"crypto/tls"
	"encoding/base64"
	"encoding/hex"
	"encoding/xml"
	"errors"
	"fmt"
	"io"
	"mime"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"sync"
	"syscall"
	"time"

	"mellium.im/sasl"
	"mellium.im/xmlstream"
	"mellium.im/xmpp"
	"mellium.im/xmpp/disco"
	"mellium.im/xmpp/jid"
	"mellium.im/xmpp/ping"
	"mellium.im/xmpp/stanza"
	"mellium.im/xmpp/upload"
)

// maxBody is a soft cap for a single outgoing message body; longer text is
// split on newline / word boundaries so servers don't reject oversized
// stanzas.
const maxBody = 50000

// Restart-gap inbound replay: messages the server replayed (offline storage /
// MUC history) that carry a delay stamp inside the swap window are buffered and
// handed to the resumed session instead of being dropped as stale backfill.
const (
	// replayGracePeriod is how long after (re)connect the bridge accepts
	// server-replayed (delayed) messages as belonging to the restart gap. The
	// offline/MUC backlog lands within a moment of connect; this lets it all
	// arrive while keeping the window tight.
	replayGracePeriod = 3 * time.Second
	// replaySlack tolerates clock skew when matching a message's delay stamp to
	// the swap window.
	replaySlack = 2 * time.Second
	// directDelayFreshness is how old a delayed owner DM may be and still be
	// delivered live. A client's own stream resumption can attach XEP-0203 delay
	// metadata without reconnecting this bridge, so it cannot rely on the
	// restart/reconnect replay paths to recover a recent message.
	directDelayFreshness = 5 * time.Minute
	// directDelayFutureSlack tolerates modest client clock skew without treating
	// arbitrarily future-dated stanzas as fresh.
	directDelayFutureSlack = time.Minute
)

// Receipt namespaces: XEP-0184 message delivery receipts and XEP-0333 chat
// markers. The bridge honors whichever an incoming owner message requests.
const (
	receiptsNS    = "urn:xmpp:receipts"
	chatMarkersNS = "urn:xmpp:chat-markers:0"
	chatStatesNS  = "http://jabber.org/protocol/chatstates"
)

// reactionsNS is XEP-0444 message reactions: the agent reacts to an owner
// message with emoji (e.g. 👀 picked up, ✅ done, ⛔ aborted).
const reactionsNS = "urn:xmpp:reactions:0"

// replyNS is XEP-0461 Message Replies. An outbound message stamped with this
// element names the message it answers, so a client threads it under that
// message instead of showing it as a fresh line.
//
// Note the history. An earlier attempt (PRs #50/#51, reverted in #52) emitted
// this namespace with a `to` attribute that held the *stanza id*, and no `id`
// attribute at all, and called it XEP-0359. XEP-0461 wants `to` = the author of
// the answered message, and `id` = that message's stanza id. Both attributes
// are mandatory. One of them alone threads nowhere.
const replyNS = "urn:xmpp:reply:0"

// discoInfoNS is XEP-0030 service discovery: the bridge answers disco#info
// queries so contacts can resolve its XEP-0115 capabilities hash.
const discoInfoNS = "http://jabber.org/protocol/disco#info"

// idleNS is XEP-0319 user idle time: the bridge advertises when the agent
// last interacted in every presence stanza.
const idleNS = "urn:xmpp:idle:1"

// capsNS is XEP-0115 entity capabilities: a presence child that lets contacts
// cache the agent's feature set instead of probing disco#info every time.
const capsNS = "http://jabber.org/protocol/caps"

// XEP-0115 entity capabilities payload. capsNode identifies the pi-msg client
// and capsIdentity is the disco identity hashed into the verification string
// (category/type/lang/name with '/' separators; lang is empty here). Both are
// stable per build — bump capsVer by editing either.
const (
	capsNode     = "http://pi-msg"
	capsIdentity = "client/bot//pi-msg"
)

// discoFeatures is exactly what the bridge implements, for both the disco#info
// reply and the XEP-0115 caps hash — keep in sync with the codebase.
var discoFeatures = []string{
	"http://jabber.org/protocol/caps",
	chatStatesNS,
	discoInfoNS,
	lastActivityNS,
	"http://jabber.org/protocol/muc",
	"urn:xmpp:chat-markers:0",
	"urn:xmpp:http:upload:0",
	idleNS,
	"urn:xmpp:ping",
	"urn:xmpp:reactions:0",
	"urn:xmpp:receipts",
	replyNS,
	"vcard-temp",
	"vcard-temp:x:update",
}

// capsVer is the XEP-0115 verification string pi-msg announces in presence.
var capsVer = capsVerFor(capsIdentity, discoFeatures)

// capsVerFor implements the XEP-0115 §5.2 algorithm: SHA-1 over the identity
// string (category/type/lang/name joined with '/', then '<') followed by the
// alphabetically sorted feature vars, each terminated by '<', base64-encoded.
// Cross-checked against the spec's golden test vector in xmpp_test.go.
func capsVerFor(identity string, features []string) string {
	h := sha1.New()
	io.WriteString(h, identity+"<")
	feats := append([]string(nil), features...)
	sort.Strings(feats)
	for _, f := range feats {
		io.WriteString(h, f+"<")
	}
	return base64.StdEncoding.EncodeToString(h.Sum(nil))
}

// newStanzaID generates a random stanza id.
func newStanzaID() string {
	b := make([]byte, 8)
	_, _ = rand.Read(b)
	return hex.EncodeToString(b)
}

// bareJid returns the bare (localpart@domain) form of a JID, lowercased.
func bareJid(full string) string {
	if slash := strings.IndexByte(full, '/'); slash >= 0 {
		full = full[:slash]
	}
	return strings.ToLower(full)
}

// resourcepart returns the part of a full JID after '/', or "".
func resourcepart(full string) string {
	if slash := strings.IndexByte(full, '/'); slash >= 0 {
		return full[slash+1:]
	}
	return ""
}

// isFenceLine reports whether a line opens or closes a markdown ``` code
// fence (e.g. "```" or "```go"). Used so chunking never splices a fence.
func isFenceLine(s string) bool {
	t := strings.TrimRight(s, " \t")
	return strings.HasPrefix(t, "```")
}

// chunk splits text into pieces no longer than max, preferring line then
// word boundaries. It is code-fence-aware: a chunk boundary never falls
// *inside* a ``` fenced block. If the cap is hit while inside a fence, the
// fence is closed at the end of one piece and reopened at the start of the
// next, so every piece is self-contained valid markdown (no mangled fences
// when a client renders one message at a time).
func chunk(text string, max int) []string {
	if len(text) <= max {
		return []string{text}
	}
	lines := strings.Split(text, "\n")
	var chunks []string
	var buf []string
	bytes := 0
	inFence := false
	// Reserve room for the fence close/reopen lines a cut may inject, so no
	// emitted piece exceeds max.
	const fenceReserve = 64
	// nextOpens: the previous piece had to close an open fence; the next piece
	// must begin by reopening it.
	nextOpens := false

	emit := func() {
		if len(buf) == 0 {
			if nextOpens {
				nextOpens = false
			}
			return
		}
		if inFence {
			buf = append(buf, "```") // terminate so this piece is well-formed
		}
		chunks = append(chunks, strings.Join(buf, "\n"))
		buf = nil
		bytes = 0
		nextOpens = inFence
		inFence = false
	}

	for _, line := range lines {
		isFence := isFenceLine(line)
		need := len(line) + 1

		// Reopen a fence that a prior cut closed mid-block, unless this next
		// line is itself a source fence (which then serves as the opener).
		if nextOpens && !isFence {
			buf = append(buf, "```")
			bytes += 4
			nextOpens = false
			inFence = true
		}

		// A single prose line larger than the cap has no newline to cut on, so
		// fall back to word-boundary splitting. Not inside a fence here (a
		// fence line or fenced content is handled below and can only be split
		// at fence boundaries).
		if len(line) > max && !inFence && !isFence && !nextOpens {
			emit()
			for _, w := range chunkWords(line, max) {
				chunks = append(chunks, w)
			}
			continue
		}

		// Otherwise, if the next line would overflow and we're outside a fence,
		// cut cleanly between logical blocks before taking it.
		if bytes+need > max-fenceReserve && len(buf) > 0 && !inFence && !nextOpens {
			emit()
		}

		// Track fence state from this line.
		if isFence {
			inFence = !inFence
		}

		buf = append(buf, line)
		bytes += need

		// A single line can still push us over the cap while inside a fence
		// (e.g. one giant code line). Close the fence here to keep the piece
		// well-formed; the next piece reopens it.
		if bytes > max-fenceReserve && inFence {
			emit()
		}
	}
	emit()
	return chunks
}

// chunkWords splits a string with no usable newlines into pieces no longer
// than max, preferring spaces then hard cuts (the historical prose fallback).
func chunkWords(text string, max int) []string {
	if len(text) <= max {
		return []string{text}
	}
	var out []string
	rest := text
	for len(rest) > max {
		cut := strings.LastIndexByte(rest[:max], ' ')
		if cut < max/2 {
			cut = max
		}
		out = append(out, rest[:cut])
		rest = strings.TrimLeft(rest[cut:], " \t\r\n")
	}
	if rest != "" {
		out = append(out, rest)
	}
	return out
}

// InboundMessage is a received message the bridge should act on, after
// transport-level guards. In 1:1 mode it is always the owner. In room mode it
// may be any occupant; classification (canonical/commentary/not-ours) is left
// to the bridge.
type InboundMessage struct {
	Body      string // message text
	Nick      string // occupant nick (room mode), or "" for 1:1
	RealJID   string // sender's bare real JID if known, else ""
	FromOwner bool   // sender is the configured owner
	// Historical separates archived/delayed origin evidence from legacy routing
	// identity, which may use today's occupant map. OriginJID is trusted only
	// when matched to previously verified delivery/accepted-send provenance.
	Historical   bool
	OriginJID    string
	Direct       bool   // arrived as a 1:1 chat, not groupchat (reply goes back 1:1)
	Room         string // source room bare JID (room mode); "" for 1:1
	ID           string // sender-assigned message ID
	RoomStanzaID string // room-assigned XEP-0359 ID, required for MUC command reactions
	// ArchiveID is the XEP-0313 MAM result id: the id the server archived the
	// stanza under, which is what RSM <before>/<after> cursors address. It is NOT
	// the message's own id — measured live 2026-09-28 in testing-2: the archive id
	// is a numeric string (`1790591200546400`) while the message id is a hex token
	// (`23d0a58749d0e711`) that also appears as the prompt's `stanza-id:`. A
	// cursor built from the message id is an archive id the server does not know,
	// so it pages to nothing.
	ArchiveID  string
	OccupantID string // server-assigned XEP-0421 identity, when archived
	// Own marks an archived line this account sent itself. A read reports the
	// room as it happened, so our own lines appear too — marked, because the
	// reader is the sender and must not read its own words as a peer's.
	Own  bool
	From string // full from-JID, so a reaction routes back to that resource
	// Stamp is the message's own timestamp (XEP-0203 delay, or the archive
	// stamp for a MAM backfill). Zero for a live message, which has no stamp of
	// its own. Used to order the restart-replay buffer, where delay-pushed and
	// MAM-fetched copies of the same period can interleave.
	Stamp time.Time

	// Reactions is a non-nil emoji set when this is an inbound XEP-0444 reaction
	// (no body). ReactionID is the stanza id of the message being reacted to.
	Reactions  []string
	ReactionID string

	// ReplyToID / ReplyToJID carry a XEP-0461 <reply/> stamp: the stanza id of the
	// message this one answers, and the JID it was stamped to. Rendered into the
	// prompt as an `in-reply-to:` header so the agent can tell what is being
	// referred to (issue #95).
	ReplyToID  string
	ReplyToJID string
	ThreadID   string // core XMPP <thread> text; independent of XEP-0461

	// Addressed records that this message already passed the room-address check,
	// set when it was received live and carried on a re-delivered inbox entry. An
	// anchored reply to one of our own stanzas is only provably ours while the
	// in-process stanza history holds that id, and a restart empties it — so the
	// verdict travels with the message instead of being re-derived (#106 review).
	Addressed bool

	// Markable carries the inbound XEP-0333 <markable/> flag for a 1:1 owner
	// message, so the deferred "displayed" marker can be sent once the message
	// actually enters pi's context (see Bridge.ackDisplayedMarker, #73). It is
	// dropped for room traffic, which never sends chat markers.
	Markable bool
}

// XMPPBridge owns a single account's XMPP connection: it maintains a
// (reconnecting) session, delivers relevant incoming messages via onMsg, and
// exposes send/presence/chat-state helpers the bridge calls from other
// goroutines.
type XMPPBridge struct {
	acct           ResolvedAccount
	onAcceptedSent func(to, id, body string)
	roomOrigin     func(room, from, id, body string) string
	ownerBare      string
	roomBares      map[string]bool // bare JIDs of the joined rooms
	onMsg          func(InboundMessage)
	onReplyMessage func(InboundMessage)
	logf           func(level, msg string)

	mu             sync.Mutex
	session        *xmpp.Session
	online         bool
	show           string     // presence <show>: "" (available) or "dnd"/"away"/… (availability axis)
	presence       string     // presence <status> free text (activity axis)
	presenceSendMu sync.Mutex // keep competing presence writes ordered
	recovering     int        // number of messages in active recovery batches, guarded by mu
	// idleSince is the XEP-0319 timestamp of the agent's last interaction,
	// stamped by the bridge (SetIdleSince); zero means currently active. It is
	// attached to every presence announcement until it changes.
	idleSince time.Time

	// lastKick debounces forced reconnects (issue #31): a wedged socket makes
	// every write fail at once, so we Close the session at most once per second
	// instead of once per failing write.
	lastKick time.Time

	// startStatus is the presence <status> announced on (re)connect, before any
	// activity occurs. The bridge sets it to distinguish a fresh start ("awake")
	// from a resumed continuation ("resumed"); it falls back to "awake".
	startStatus string

	seen      map[string]struct{}
	seenOrder []string

	// MUC occupant tracking (room mode), keyed by room bare JID.
	occupants    map[string]map[string]string // roomBare -> nick -> bare real JID (empty for anonymous occupants)
	selfNick     map[string]string            // roomBare -> our nick (per status code 110)
	selfOccupant map[string]string            // roomBare -> our XEP-0421 ID from self presence
	peerPresence map[string]peerPresence      // exact live presence sender -> peer identity/show

	uploadMu  sync.Mutex
	uploadSvc string // resolved XEP-0363 upload component JID (cached)

	// XEP-0153 vCard avatar, loaded once from acct.Avatar. Empty when no avatar
	// is configured or the file couldn't be read.
	avatarType string // image MIME type, e.g. "image/png"
	avatarB64  string // base64 of the raw image bytes (vCard <BINVAL>)
	avatarHash string // lowercase hex SHA-1 of the raw bytes (presence photo hash)

	// msgHistory maps stanza IDs to their source JID (inbound and outbound) so
	// send_reaction can target arbitrary messages by ID. Capped at 500 entries;
	// oldest is evicted when full.
	msgHistory map[string]msgHistoryEntry
	// readHistory retains reply targets from explicit MAM reads without changing
	// live routing history. It is capped independently at msgHistoryCap.
	readHistory map[string]msgHistoryEntry

	// spokeAt records when we last sent a groupchat message to each joined room,
	// keyed by bare room JID. A message we sent to a room keeps that room's
	// untagged owner traffic reaching us for ParticipationHorizon, so an agent
	// that was part of a conversation hears the next turn of it (#130 follow-up).
	spokeAt       map[string]time.Time
	threadSpokeAt map[roomThread]time.Time

	// mamPending holds the in-flight XEP-0313 backfill collectors, keyed by MAM
	// query id. The read loop appends archived messages; FetchMAM drains them
	// once the terminating IQ result arrives.
	mamMu      sync.Mutex
	mamPending map[string]*mamCollector

	// Ingress is normally synchronous. While a parent lookup is active, the
	// reader queues later input in wire order so it can still drain IQ results.
	ingressMu     sync.Mutex
	ingressSpace  *sync.Cond
	ingressCancel context.CancelFunc
	ingressQueue  []InboundMessage

	// Restart-gap replay state. replayStart is the swap-window start (when the
	// account went offline); replayArmed is set once at startup when a window
	// marker exists; on the first successful connect the window is "lit" and
	// delayed messages stamped within it are buffered into replayBuf until
	// replayGraceEnd. DrainReplay hands the buffer to the resumed session.
	replayStart    time.Time
	replayArmed    bool
	replayLit      bool // replay window armed on the first connect only
	replayActive   bool // currently collecting swap-window messages
	replayGraceEnd time.Time
	replayBuf      []InboundMessage
}

// NewXMPPBridge constructs a bridge. onMsg is called for each message that
// should drive the agent; logf receives diagnostics.
func NewXMPPBridge(acct ResolvedAccount, onMsg func(InboundMessage), logf func(level, msg string)) *XMPPBridge {
	roomBares := make(map[string]bool, len(acct.Rooms))
	for _, room := range acct.Rooms {
		roomBares[bareJid(room)] = true
	}
	b := &XMPPBridge{
		acct:         acct,
		ownerBare:    bareJid(acct.Owner),
		roomBares:    roomBares,
		onMsg:        onMsg,
		logf:         logf,
		presence:     "awake",
		startStatus:  "awake",
		seen:         make(map[string]struct{}),
		occupants:    make(map[string]map[string]string),
		selfNick:     make(map[string]string),
		selfOccupant: make(map[string]string),
		peerPresence: make(map[string]peerPresence),
		msgHistory:   make(map[string]msgHistoryEntry),
		readHistory:  make(map[string]msgHistoryEntry),
		spokeAt:      make(map[string]time.Time),
		mamPending:   make(map[string]*mamCollector),
	}
	b.loadAvatar()
	return b
}

// loadAvatar reads the configured XEP-0153 avatar image and precomputes the
// vCard payload (base64 + MIME type) and the presence photo hash (SHA-1). A
// missing path or unreadable file is a logged warning, not fatal — the bridge
// just runs without an avatar.
func (b *XMPPBridge) loadAvatar() {
	if b.acct.Avatar == "" {
		return
	}
	data, err := os.ReadFile(b.acct.Avatar)
	if err != nil {
		b.log("warning", "avatar not loaded: "+err.Error())
		return
	}
	if len(data) == 0 {
		b.log("warning", "avatar not loaded: file is empty: "+b.acct.Avatar)
		return
	}
	ctype := mime.TypeByExtension(filepath.Ext(b.acct.Avatar))
	if ctype == "" {
		ctype = http.DetectContentType(data)
	}
	if i := strings.IndexByte(ctype, ';'); i >= 0 { // drop any "; charset=…"
		ctype = strings.TrimSpace(ctype[:i])
	}
	sum := sha1.Sum(data)
	b.avatarType = ctype
	b.avatarB64 = base64.StdEncoding.EncodeToString(data)
	b.avatarHash = hex.EncodeToString(sum[:])
	b.log("info", fmt.Sprintf("avatar loaded (%s, %d bytes, sha1 %s)", ctype, len(data), b.avatarHash))
}

func (b *XMPPBridge) log(level, msg string) {
	if b.logf != nil {
		b.logf(level, msg)
	}
}

// Run connects and serves in a loop with exponential backoff until ctx is
// canceled. onConnected (may be nil) is invoked after each successful connect,
// once presence has been announced.
func (b *XMPPBridge) Run(ctx context.Context, onConnected func()) {
	backoff := time.Second
	for {
		err := b.serve(ctx, onConnected)
		if ctx.Err() != nil {
			return
		}
		b.log("warning", fmt.Sprintf("connection lost: %v; reconnecting in %s", err, backoff))
		select {
		case <-ctx.Done():
			return
		case <-time.After(backoff):
		}
		if backoff < 30*time.Second {
			backoff *= 2
		}
	}
}

// serve establishes one session and runs its read loop until it drops.
func (b *XMPPBridge) serve(ctx context.Context, onConnected func()) error {
	session, err := b.connect(ctx)
	if err != nil {
		return fmt.Errorf("connect: %w", err)
	}
	defer session.Close()

	b.mu.Lock()
	b.session = session
	b.online = true
	// Re-assert the startup status on every (re)connect so the roster shows the
	// correct label (fresh start "awake" vs resumed "resumed") rather than a
	// stale idle label from a previous session — unless we are genuinely away,
	// which is a fact about the agent rather than about this socket (#130).
	b.show, b.presence = reconnectPresence(b.show, b.presence, b.startStatus)
	// Reset occupant state for this fresh connection; a re-join repopulates it.
	b.occupants = make(map[string]map[string]string)
	b.selfNick = make(map[string]string)
	b.selfOccupant = make(map[string]string)
	b.peerPresence = make(map[string]peerPresence)
	b.mu.Unlock()

	// Announce presence so the server routes messages to this resource and the
	// owner's roster shows the bot online.
	if err := b.encodePresence(); err != nil {
		b.setOffline()
		return fmt.Errorf("presence: %w", err)
	}
	for _, room := range b.acct.Rooms {
		if err := b.joinRoom(room); err != nil {
			b.setOffline()
			return fmt.Errorf("join room %s: %w", room, err)
		}
		b.log("info", fmt.Sprintf("joined room %s as %s", room, b.acct.Nick))
	}
	b.log("info", fmt.Sprintf("online as %s, relaying to %s", b.acct.JID, b.ownerBare))
	// Open the restart-gap replay window on this (the first) connection. The
	// offline/MUC backlog is delivered right after presence/join, so any delayed
	// message stamped within the swap window gets buffered until the grace
	// window closes.
	b.mu.Lock()
	if b.replayArmed && !b.replayLit {
		b.replayLit = true
		b.replayActive = true
		b.replayGraceEnd = time.Now().Add(replayGracePeriod)
	}
	b.mu.Unlock()
	if onConnected != nil {
		onConnected()
	}

	// Keepalive: XEP-0199 server pings (and XEP-0410 MUC self-pings) surface a
	// silently-dropped connection or a silent MUC eviction. It runs until the
	// read loop below returns, at which point keepaliveCtx is canceled.
	keepaliveCtx, stopKeepalive := context.WithCancel(ctx)
	defer stopKeepalive()
	go b.keepalive(keepaliveCtx, session)

	// Publish the vCard avatar (XEP-0153) once the read loop below is up to
	// route the IQ result. The presence broadcast above already carried the
	// photo hash, so clients will fetch the vCard as soon as it lands.
	if b.avatarB64 != "" {
		go func() {
			if err := b.publishAvatar(); err != nil {
				b.log("warning", "avatar vCard publish failed: "+err.Error())
			} else {
				b.log("info", "avatar vCard published")
			}
		}()
	}

	serveErr := session.Serve(xmpp.HandlerFunc(b.handle))
	b.setOffline()
	if ctx.Err() != nil {
		return ctx.Err()
	}
	if serveErr != nil {
		return serveErr
	}
	return fmt.Errorf("stream closed")
}

func (b *XMPPBridge) setOffline() {
	b.mu.Lock()
	b.online = false
	b.session = nil
	b.peerPresence = make(map[string]peerPresence)
	b.mu.Unlock()
}

// SetReplayWindow arms inbound replay for the restart gap. Call before Run;
// start is the swap-window start (the time the account went offline). Returns
// true when a window was armed.
func (b *XMPPBridge) SetReplayWindow(start time.Time) bool {
	if start.IsZero() {
		return false
	}
	b.mu.Lock()
	b.replayStart = start
	b.replayArmed = true
	b.mu.Unlock()
	return true
}

// swapWindowActive reports whether the replay window is currently open (armed,
// lit on the first connect, and still inside its grace period).
func (b *XMPPBridge) swapWindowActive() bool {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.replayActive && time.Now().Before(b.replayGraceEnd)
}

// inSwapWindow reports whether a delayed message's stamp falls within the swap
// window (allowing clock skew).
func (b *XMPPBridge) inSwapWindow(stamp time.Time) bool {
	if stamp.IsZero() {
		return false
	}
	b.mu.Lock()
	start := b.replayStart
	b.mu.Unlock()
	return !stamp.Add(replaySlack).Before(start)
}

// recentDirectDelay reports whether a delayed owner DM is recent enough to
// accept outside the restart replay window. The bounded future allowance
// handles client clock skew while rejecting missing or implausibly future stamps.
func recentDirectDelay(stamp, now time.Time) bool {
	if stamp.IsZero() {
		return false
	}
	return !stamp.Before(now.Add(-directDelayFreshness)) && !stamp.After(now.Add(directDelayFutureSlack))
}

// bufferReplay appends a swap-window (or MAM-backfilled) message to the
// restart replay buffer. Duplicate stanza ids are dropped: the same message can
// arrive twice — once as a server-pushed delayed stanza and once from the MAM
// archive — and replaying it twice would double-count it in the catch-up
// banner and re-surface it to the agent.
func (b *XMPPBridge) bufferReplay(m InboundMessage) {
	b.mu.Lock()
	defer b.mu.Unlock()
	if m.ID != "" {
		for _, e := range b.replayBuf {
			if e.Room == m.Room && e.ID == m.ID {
				return
			}
		}
	}
	b.replayBuf = append(b.replayBuf, m)
}

// DrainReplay blocks until the replay-window grace period has elapsed after the
// first connection, then returns (and clears) the buffered swap-window messages.
// It returns nil immediately if no window was armed, and nil on ctx cancel.
func (b *XMPPBridge) DrainReplay(ctx context.Context) []InboundMessage {
	b.mu.Lock()
	active, end := b.replayActive, b.replayGraceEnd
	b.mu.Unlock()
	if !active {
		return nil
	}
	if d := time.Until(end); d > 0 {
		select {
		case <-ctx.Done():
			return nil
		case <-time.After(d):
		}
	}
	b.mu.Lock()
	buf := b.replayBuf
	b.replayBuf = nil
	b.replayActive = false
	b.mu.Unlock()
	// Delay-pushed stanzas and MAM-fetched ones can interleave in arrival order;
	// order by each message's own stamp so the catch-up reads chronologically.
	// Live-buffered entries (zero stamp) keep their relative order at the end.
	sort.SliceStable(buf, func(i, j int) bool {
		a, c := buf[i].Stamp, buf[j].Stamp
		switch {
		case a.IsZero():
			return false
		case c.IsZero():
			return true
		default:
			return a.Before(c)
		}
	})
	return buf
}

// markOutbound updates the persistent last-outbound floor so an ungraceful
// crash can still bound its replay window. Called whenever a chat message is
// actually sent.
func (b *XMPPBridge) markOutbound() {
	markLastOut(b.logf, b.acct.Name, time.Now())
}

// pingTimeout bounds each keepalive ping's round trip.
const pingTimeout = 15 * time.Second

// TCP keepalive cadence for the bridge's connection. Go enables keepalive on
// dialed TCP sockets, but with a period measured in minutes; a black-holed
// path should be declared dead in about a minute so the read loop unwinds and
// Run() re-dials on its own (issue #90).
const (
	tcpKeepAliveIdle     = 30 * time.Second
	tcpKeepAliveInterval = 10 * time.Second
	tcpKeepAliveCount    = 3
)

// keepaliveNagInterval throttles the "still failing" log while a connection is
// wedged: the first failure is logged immediately, then at most this often.
const keepaliveNagInterval = 5 * time.Minute

// keepalive periodically pings the server (XEP-0199) to detect a
// silently-dropped connection, and in room mode self-pings each joined room
// (XEP-0410) to detect a silent eviction. A failed server ping tears the
// session down so Run reconnects; a failed self-ping re-joins just that room.
// It returns when ctx is canceled (the read loop ended) or the interval is
// non-positive (keepalive disabled).
func (b *XMPPBridge) keepalive(ctx context.Context, session *xmpp.Session) {
	if b.acct.PingInterval <= 0 {
		return // disabled
	}
	server, err := jid.Parse(domainOf(b.acct.JID))
	if err != nil {
		b.log("warning", "keepalive disabled: bad server jid: "+err.Error())
		return
	}
	ticker := time.NewTicker(b.acct.PingInterval)
	defer ticker.Stop()
	var wedged keepaliveWedge
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
		}
		if err := b.pingOnce(ctx, session, server); err != nil {
			// Keep ticking after a failed ping (issue #90): a recovery that
			// silently does nothing must be retried, not abandoned. This
			// goroutine lives only as long as the connection does, so it
			// stops when serve() returns and a fresh keepalive starts for
			// the new session.
			wedged.failure(b, time.Now(), err, func() { closeSession(b, session) })
			continue
		}
		wedged.recovered()
		for _, room := range b.acct.Rooms {
			b.selfPing(ctx, session, room)
		}
	}
}

// keepaliveWedge tracks one connection's wedge state so a keepalive that keeps
// failing keeps forcing a reconnect without spamming the log.
type keepaliveWedge struct {
	since   time.Time // first failure of the current wedge; zero when healthy
	lastNag time.Time // when the "still failing" line was last logged
}

// failure records one failed keepalive tick and forces a reconnect. It fires
// forceClose on EVERY failure, not just the first: the connection is only
// repaired once the read loop unwinds and Run() re-dials, and a close that did
// not achieve that must not be the end of the story (issue #90).
func (w *keepaliveWedge) failure(b *XMPPBridge, now time.Time, err error, forceClose func()) {
	switch {
	case w.since.IsZero():
		w.since, w.lastNag = now, now
		b.log("warning", "keepalive ping failed; forcing reconnect: "+err.Error())
	case now.Sub(w.lastNag) >= keepaliveNagInterval:
		w.lastNag = now
		b.log("warning", fmt.Sprintf(
			"keepalive ping still failing after %s; forcing reconnect again: %v",
			now.Sub(w.since).Round(time.Second), err))
	}
	forceClose()
}

// recovered clears the wedge state after a successful ping.
func (w *keepaliveWedge) recovered() {
	w.since = time.Time{}
	w.lastNag = time.Time{}
}

// sessionCloseTimeout bounds how long hardClose waits for the graceful close
// (and, afterwards, for it to finish once the transport is gone). It is a var
// so tests can shrink it.
var sessionCloseTimeout = 5 * time.Second

// closeSession closes session, severing the underlying connection so the read
// loop is guaranteed to unwind and Run() re-dials.
func closeSession(b *XMPPBridge, session *xmpp.Session) {
	hardClose(b, session.Conn(), func() { _ = session.Close() })
}

// hardClose runs graceful, then closes the transport unconditionally.
//
// The unconditional close is the point: session.Close() is XMPP-level
// bookkeeping (it sends the stream close and tears down session state) and does
// NOT guarantee that session.Serve() has returned. When only the write half of
// a connection is broken -- the peer keeps sending us stanzas but stops
// acknowledging ours -- the graceful close returns promptly while Serve() keeps
// reading happily, so serve() never returns, Run() never re-dials, and every
// later write times out on a socket nobody will replace (issue #90). Closing
// the raw connection makes the pending read fail, which is what unwinds the
// loop.
func hardClose(b *XMPPBridge, conn net.Conn, graceful func()) {
	done := make(chan struct{})
	go func() {
		graceful()
		close(done)
	}()

	select {
	case <-done:
	case <-time.After(sessionCloseTimeout):
		b.log("warning", "session.Close() did not return in time; forcing connection closed")
	}

	if conn != nil {
		// Also bound a blocked read in case the peer is silent rather than
		// loud: Close covers both, and is a no-op if already closed.
		_ = conn.Close()
	}

	// Never wait unbounded for the graceful close to notice: a close that is
	// still blocked after the transport is gone cannot be helped, and the
	// caller (keepalive or kick) must not be parked on it.
	select {
	case <-done:
	case <-time.After(sessionCloseTimeout):
		b.log("warning", "session.Close() still blocked after the connection was closed")
	}
}

// pingOnce sends a single XEP-0199 ping to `to` bounded by pingTimeout.
func (b *XMPPBridge) pingOnce(ctx context.Context, session *xmpp.Session, to jid.JID) error {
	pingCtx, cancel := context.WithTimeout(ctx, pingTimeout)
	defer cancel()
	return ping.Send(pingCtx, session, to)
}

// selfPing performs an XEP-0410 MUC self-ping to confirm we're still joined to
// room; on error it re-joins. ping.Send treats a service-unavailable reply as
// success (we exist at the occupant JID but don't answer pings), which is
// exactly the "still joined" signal — any other error means we've been
// desynced/ejected.
func (b *XMPPBridge) selfPing(ctx context.Context, session *xmpp.Session, room string) {
	roomBare := bareJid(room)
	occupant, err := jid.Parse(roomBare + "/" + b.ownNick(roomBare))
	if err != nil {
		return
	}
	if err := b.pingOnce(ctx, session, occupant); err != nil {
		b.log("warning", fmt.Sprintf("self-ping to %s failed; re-joining: %v", roomBare, err))
		if err := b.joinRoom(room); err != nil {
			b.log("warning", fmt.Sprintf("re-join %s failed: %v", roomBare, err))
		}
	}
}

// encode writes v to the XMPP session, and on a transport-level failure forces
// a reconnection of the whole bridge (issue #31). mellium's session.Encode
// reports timeouts/broken-connection errors when the underlying TCP socket is
// wedged (writes timing out while the read loop stays open), and without this
// the reconnect loop in Run() never fires because serve() only returns when the
// read side errors. Kicking the session unblocks session.Serve -> serve()
// returns -> Run re-dials with exponential backoff.
func (b *XMPPBridge) encode(ctx context.Context, session *xmpp.Session, v any) error {
	err := session.Encode(ctx, v)
	if isTransportError(err) {
		b.kick()
	}
	return err
}

// kick force-closes the active session so the serve() read loop returns and
// Run() reconnects. It is debounced so a burst of wedged-socket writes (all
// failing at once) triggers a single reconnect rather than a Close storm; the
// deferred Close in serve() makes any double-close a harmless no-op.
func (b *XMPPBridge) kick() {
	b.mu.Lock()
	if !b.online || time.Since(b.lastKick) < time.Second {
		b.mu.Unlock()
		return
	}
	b.lastKick = time.Now()
	session := b.session
	b.mu.Unlock()
	// closeSession blocks (bounded) on a wedged socket; do it after releasing
	// mu so other bridge operations aren't stuck behind a slow close too.
	if session != nil {
		closeSession(b, session)
	}
}

// isTransportError reports whether err indicates a broken/wedged transport
// (write i/o timeout, connection reset, broken pipe, etc.) rather than a benign
// per-stanza error such as "not online" or an invalid recipient. These are the
// errors that should force a reconnect.
func isTransportError(err error) bool {
	if err == nil {
		return false
	}
	if errors.Is(err, syscall.ECONNRESET) || errors.Is(err, syscall.EPIPE) {
		return true
	}
	var netErr net.Error
	return errors.As(err, &netErr)
}

// connect dials and negotiates a client session for the account.
func (b *XMPPBridge) connect(ctx context.Context) (*xmpp.Session, error) {
	addr := b.acct.JID
	if b.acct.Resource != "" {
		addr = b.acct.JID + "/" + b.acct.Resource
	}
	j, err := jid.Parse(addr)
	if err != nil {
		return nil, fmt.Errorf("invalid jid %q: %w", b.acct.JID, err)
	}

	target := strings.TrimPrefix(b.acct.Service, "xmpp://")
	if target == "" {
		target = j.Domain().String() + ":5222"
	}

	dialCtx, cancel := context.WithTimeout(ctx, 30*time.Second)
	defer cancel()
	var d net.Dialer
	// Keep both halves of the connection's failure modes bounded, so a stalled
	// peer surfaces as an error the bridge can act on rather than as writes
	// that hang for the kernel's full retransmission budget (issue #90):
	// TCP_USER_TIMEOUT caps how long unacknowledged data is retransmitted
	// before the write fails, and a short TCP keepalive declares a black-holed
	// path dead in both directions within ~a minute.
	d.Control = func(network, address string, c syscall.RawConn) error {
		return hardenTCP(c)
	}
	d.KeepAliveConfig = net.KeepAliveConfig{
		Enable:   true,
		Idle:     tcpKeepAliveIdle,
		Interval: tcpKeepAliveInterval,
		Count:    tcpKeepAliveCount,
	}
	conn, err := d.DialContext(dialCtx, "tcp", target)
	if err != nil {
		return nil, fmt.Errorf("dialing %s: %w", target, err)
	}

	features := []xmpp.StreamFeature{
		xmpp.StartTLS(&tls.Config{ServerName: j.Domain().String()}),
		// SCRAM-SHA-256 first (works against ejabberd via mellium, unlike the
		// @xmpp/client SCRAM-SHA-1 the TS build had to disable), PLAIN last.
		xmpp.SASL("", b.acct.Password, sasl.ScramSha256Plus, sasl.ScramSha256, sasl.ScramSha1Plus, sasl.ScramSha1, sasl.Plain),
		xmpp.BindResource(),
	}
	session, err := xmpp.NewClientSession(ctx, j, conn, features...)
	if err != nil {
		conn.Close()
		return nil, err
	}
	return session, nil
}

// incomingMsg is a received message stanza reduced to the fields the bridge
// cares about.
type incomingMsg struct {
	from         string
	typ          string
	body         string
	id           string
	threadID     string
	delay        bool      // carried a XEP-0203 <delay/> (server-replayed history)
	delayStamp   time.Time // the <delay stamp> attr, zero if absent/unparsable
	wantReceipt  bool      // carried a XEP-0184 <request/> (delivery receipt)
	markable     bool      // carried a XEP-0333 <markable/> (chat marker)
	reactions    []string  // XEP-0444 reactions: the emoji set, if this is a reaction
	reactionFor  string    // XEP-0444 reactions id: stanza id of the message being reacted to
	roomStanzaID string    // XEP-0359 <stanza-id> assigned by this MUC
	replyToID    string    // XEP-0461 <reply id>: stanza id of the message this one answers
	replyToJID   string    // XEP-0461 <reply to>: author of the message this one answers
}

// handle is the mellium read-loop callback for one inbound stanza.
func (b *XMPPBridge) handle(t xmlstream.TokenReadEncoder, start *xml.StartElement) error {
	switch start.Name.Local {
	case "message":
		if b.acct.Request != nil {
			return b.readRequest(t, start)
		}
		toks, err := xmlstream.ReadAll(t)
		if err != nil {
			return err
		}
		m := incomingMsg{
			from: attr(start.Attr, "from"),
			typ:  attr(start.Attr, "type"),
			id:   attr(start.Attr, "id"),
			body: childText(toks, "body"),
		}
		// A XEP-0313 archived-message result is backfill, never live input:
		// consume it into the in-flight collector and never let it dispatch.
		if res, ok := element(toks, mamNS, "result"); ok {
			if b.mamResultSourceOK(m.from, res) {
				b.collectMAMResult(toks, res)
			}
			return nil
		}
		if re, ok := element(toks, reactionsNS, "reactions"); ok {
			m.reactionFor = attr(re.Attr, "id")
			m.reactions = reactionEmojis(toks)
		}
		// XEP-0461: log what a real client puts on the wire. The reverted
		// attempt (#50/#51) shipped a malformed <reply/> twice because nobody
		// read one, so record every inbound stamp at notice level. This is the
		// live confirmation of the attribute names and the namespace.
		if re, ok := element(toks, replyNS, "reply"); ok {
			m.replyToID = attr(re.Attr, "id")
			m.replyToJID = attr(re.Attr, "to")
			b.log("notice", fmt.Sprintf("inbound XEP-0461 reply stamp from %s: to=%q id=%q", m.from, m.replyToJID, m.replyToID))
		}
		if d, ok := element(toks, "urn:xmpp:delay", "delay"); ok {
			m.delay = true
			if s := attr(d.Attr, "stamp"); s != "" {
				if t, err := time.Parse(time.RFC3339, s); err == nil {
					m.delayStamp = t
				}
			}
		}
		if m.typ == "groupchat" {
			m.roomStanzaID = mucStanzaID(toks, bareJid(m.from))
		}
		m.threadID = messageThread(toks, start.Name.Space)
		_, m.wantReceipt = element(toks, receiptsNS, "request")
		_, m.markable = element(toks, chatMarkersNS, "markable")
		b.dispatch(m)
		return nil
	case "presence":
		if b.acct.Request != nil {
			// No roster subscriptions or chat peer tracking on a request receiver.
			_, err := xmlstream.Copy(xmlstream.Discard(), t)
			return err
		}
		toks, err := xmlstream.ReadAll(t)
		if err != nil {
			return err
		}
		return b.handlePresence(start, toks)
	case "iq":
		toks, err := xmlstream.ReadAll(t)
		if err != nil {
			return err
		}
		if hasLastActivityQuery(toks) {
			return b.encodeLastActivity(attr(start.Attr, "from"), attr(start.Attr, "id"), attr(start.Attr, "type"))
		}
		// Answer XEP-0199 ping requests so a server/peer keepalive sees us as
		// alive. (Responses to our own pings are correlated by the session
		// before reaching this handler, so they never arrive here.)
		if attr(start.Attr, "type") == "get" {
			if _, ok := element(toks, ping.NS, "ping"); ok {
				return b.encodePong(attr(start.Attr, "from"), attr(start.Attr, "id"))
			}
			// Answer XEP-0030 disco#info so contacts that saw our XEP-0115
			// caps hash can resolve it to the actual feature set.
			if _, ok := element(toks, discoInfoNS, "query"); ok {
				return b.encodeDiscoInfo(attr(start.Attr, "from"), attr(start.Attr, "id"))
			}
		}
		return nil
	default:
		// Anything else: drain so the stream advances.
		_, err := xmlstream.Copy(xmlstream.Discard(), t)
		return err
	}
}

// encodePong replies to an XEP-0199 ping with an empty result IQ echoing the
// request id back to its sender.
func (b *XMPPBridge) encodePong(to, id string) error {
	session := b.currentSession()
	if session == nil {
		return fmt.Errorf("not online")
	}
	resp := stanza.IQ{ID: id, Type: stanza.ResultIQ}
	if to != "" {
		toJID, err := jid.Parse(to)
		if err != nil {
			return fmt.Errorf("invalid ping sender %q: %w", to, err)
		}
		resp.To = toJID
	}
	ctx, cancel := context.WithTimeout(context.Background(), pingTimeout)
	defer cancel()
	return b.encode(ctx, session, resp)
}

// discoInfoQuery is the payload of a XEP-0030 disco#info IQ result: the
// bridge's identity and the exact feature set its caps hash was computed over.
type discoInfoQuery struct {
	XMLName  xml.Name       `xml:"http://jabber.org/protocol/disco#info query"`
	Identity discoIdentity  `xml:"identity"`
	Features []discoFeature `xml:"feature"`
}

type discoIdentity struct {
	Category string `xml:"category,attr"`
	Type     string `xml:"type,attr"`
	Name     string `xml:"name,attr,omitempty"`
}

type discoFeature struct {
	Var string `xml:"var,attr"`
}

// encodeDiscoInfo replies to a XEP-0030 disco#info query. Contacts that see
// the XEP-0115 caps child in our presence use this to resolve the hash.
func (b *XMPPBridge) encodeDiscoInfo(to, id string) error {
	session := b.currentSession()
	if session == nil {
		return fmt.Errorf("not online")
	}
	resp := struct {
		stanza.IQ
		Query discoInfoQuery
	}{IQ: stanza.IQ{ID: id, Type: stanza.ResultIQ}}
	if to != "" {
		toJID, err := jid.Parse(to)
		if err != nil {
			return fmt.Errorf("invalid disco sender %q: %w", to, err)
		}
		resp.To = toJID
	}
	resp.Query.Identity = discoIdentity{Category: "client", Type: "bot", Name: "pi-msg"}
	resp.Query.Features = make([]discoFeature, len(discoFeatures))
	for i, f := range discoFeatures {
		resp.Query.Features[i] = discoFeature{Var: f}
	}
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	return b.encode(ctx, session, resp)
}

// mucStanzaID returns only a direct XEP-0359 ID assigned by this room.
func mucStanzaID(toks []xml.Token, room string) string {
	depth := 0
	for _, tok := range toks {
		switch t := tok.(type) {
		case xml.StartElement:
			if depth == 0 && t.Name == (xml.Name{Space: "urn:xmpp:sid:0", Local: "stanza-id"}) && attr(t.Attr, "by") == room {
				return attr(t.Attr, "id")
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

// dispatch applies delivery policy and forwards a message to onMsg. Routing is
// by stanza type, not mode: groupchat goes to the room path (room mode only),
// while 1:1 chat is always handled — so even in room mode the owner can DM the
// bot and get a 1:1 reply.
func (b *XMPPBridge) dispatch(m incomingMsg) {
	if m.typ == "groupchat" {
		if b.acct.RoomMode() {
			b.dispatchRoom(m)
		}
		return // stray groupchat outside room mode: ignore
	}
	b.dispatchDirect(m)
}

// dispatchDirect forwards a 1:1 chat message from the owner. Works in both 1:1
// and room mode.
func (b *XMPPBridge) dispatchDirect(m incomingMsg) {
	// Only direct chat (or type-less) messages from the owner.
	if m.typ != "" && m.typ != "chat" && m.typ != "normal" {
		return
	}
	if b.acct.JID != "" && bareJid(m.from) == bareJid(b.acct.JID) {
		return
	}
	if m.delay && bareJid(m.from) != b.ownerBare {
		return
	}
	if strings.TrimSpace(m.body) == "" && len(m.reactions) == 0 {
		return // chat-states, receipts, empty, or a reaction-only ack is forwarded below
	}
	// Server-replayed history (offline / MAM catch-up) is normally accepted only
	// inside the restart swap window, where it is buffered for the resumed
	// session. The owner's own client can also queue a recent DM through its
	// stream interruption and attach XEP-0203 delay metadata without the bridge
	// reconnecting; accept that message live rather than requiring a MAM trigger
	// that may never happen (#100).
	if m.delay {
		if b.swapWindowActive() && b.inSwapWindow(m.delayStamp) {
			b.bufferReplay(InboundMessage{
				Body: m.body, RealJID: b.ownerBare, FromOwner: true,
				Direct: true, ID: m.id, From: m.from, Stamp: m.delayStamp,
				Markable: m.markable,
			})
			return
		}
		if !recentDirectDelay(m.delayStamp, time.Now()) {
			b.log("notice", fmt.Sprintf("dropped stale delayed 1:1 message outside the replay window (id=%s from=%s stamp=%s)", m.id, m.from, stampLabel(m.delayStamp)))
			return
		}
		b.log("info", fmt.Sprintf("delivering recent delayed 1:1 message outside the replay window (id=%s from=%s stamp=%s)", m.id, m.from, stampLabel(m.delayStamp)))
	}
	if m.id != "" && b.seenDuplicate(m.id) {
		return
	}
	if !m.delay && strings.TrimSpace(m.body) != "" && b.onReplyMessage != nil {
		b.onReplyMessage(InboundMessage{Body: m.body, From: m.from, Direct: true, ID: m.id, ReplyToID: m.replyToID})
	}
	if bareJid(m.from) != b.ownerBare {
		return
	}
	// Record the inbound message in history so send_reaction can target it by ID,
	// and so a later reply to it can be resolved and quoted (#95).
	if m.id != "" {
		b.recordInboundMessage(m.id, m.from, m.body, true)
	}
	// The "displayed" chat marker is NOT sent here: accepting or queueing the
	// stanza is not the same as pi reading it. Markable travels with the message
	// so the bridge can send the marker once the matching pi user message has
	// actually started (#73).
	if m.markable && m.id != "" {
		b.log("info", fmt.Sprintf("chat marker: inbound stanza dispatched to bridge stanza_id=%q", m.id))
	}
	b.dispatchReplyAware(InboundMessage{Body: m.body, RealJID: b.ownerBare, FromOwner: true, Direct: true, ID: m.id, From: m.from, Stamp: m.delayStamp, Reactions: m.reactions, ReactionID: m.reactionFor,
		ReplyToID: m.replyToID, ReplyToJID: m.replyToJID, ThreadID: m.threadID, Markable: m.markable})
}

// dispatchRoom applies groupchat guards and forwards room messages to onMsg,
// tagging each with the room it arrived from so replies route back to it.
func (b *XMPPBridge) dispatchRoom(m incomingMsg) {
	if m.typ != "groupchat" {
		return // ignore 1:1 DMs to the bot in room mode (v1)
	}
	room := bareJid(m.from)
	if !b.isRoomJID(room) {
		return
	}
	nick := resourcepart(m.from)
	if nick == "" {
		return // room-level stanza (e.g. subject with no occupant)
	}
	// Own-echo guard — case-insensitive (#29): XMPP nick matching is case-folded
	// in principle, so a server echoing a differently-cased resource must not
	// defeat the filter (a miss lets our own message re-enter classify and
	// prompt ourselves).
	real := b.occupantRealJID(room, nick)
	if !m.delay && (strings.EqualFold(nick, b.ownNick(room)) || (real != "" && real == bareJid(b.acct.JID))) {
		// Clients can reply to the room-assigned ID rather than the ID we sent.
		// Index the echo without treating it as input or satisfying reply watches.
		if m.roomStanzaID != "" && strings.TrimSpace(m.body) != "" {
			b.recordRoomReply(room, m.id, m.roomStanzaID, m.from, m.body, true, false)
			// Clients such as Fluux open a thread on an unthreaded root
			// using its room-assigned ID. Trust only the live self echo,
			// not an ID claimed by another occupant or archived history.
			if m.threadID == "" {
				b.noteThreadSpoke(room, m.roomStanzaID, time.Now())
			}
		}
		return
	}
	origin := ""
	if m.delay && b.roomOrigin != nil {
		origin = b.roomOrigin(room, m.from, m.id, m.body)
		if origin != "" && origin == bareJid(b.acct.JID) {
			return // accepted outbound under an old nickname
		}
	}
	if m.delay && b.roomOrigin == nil && strings.EqualFold(nick, b.ownNick(room)) {
		return // legacy historical heuristic outside automatic mode
	}
	if m.delay {
		// Replayed MUC history: buffer only what falls inside the restart swap
		// window for the resumed session; drop the rest as stale backfill (logged,
		// so a dropped owner message in a reconnect gap is visible — #94).
		if b.swapWindowActive() && b.inSwapWindow(m.delayStamp) {
			b.bufferReplay(InboundMessage{
				ReplyToID:    m.replyToID,
				ReplyToJID:   m.replyToJID,
				ThreadID:     m.threadID,
				Body:         m.body,
				Nick:         nick,
				RealJID:      real,
				FromOwner:    real != "" && real == b.ownerBare,
				Room:         room,
				ID:           m.id,
				RoomStanzaID: m.roomStanzaID,
				From:         m.from,
				Stamp:        m.delayStamp,
				Historical:   true,
				OriginJID:    origin,
			})
		} else {
			b.log("notice", fmt.Sprintf("dropped delayed room message outside the replay window (room=%s nick=%s id=%s stamp=%s)", room, nick, m.id, stampLabel(m.delayStamp)))
		}
		return
	}
	if strings.TrimSpace(m.body) == "" && len(m.reactions) == 0 {
		return // subject-only, chat-states, empty (reaction-only acks forwarded below)
	}
	if key := stanzaDeliveryKey(room, m.id); key != "" && b.seenDuplicate(key) {
		return
	}
	if strings.TrimSpace(m.body) != "" && b.onReplyMessage != nil {
		b.onReplyMessage(InboundMessage{Body: m.body, From: m.from, Room: room, Nick: nick, ID: m.id, ReplyToID: m.replyToID})
	}
	// Record the inbound room message in history so send_reaction can target it
	// by ID, and so a later reply to it can be resolved and quoted (#95).
	owner := real != "" && real == b.ownerBare
	b.recordInboundMessage(m.id, m.from, m.body, owner)
	b.recordRoomReply(room, m.id, m.roomStanzaID, m.from, m.body, false, owner)
	b.dispatchReplyAware(InboundMessage{
		Body:         m.body,
		Nick:         nick,
		RealJID:      real,
		FromOwner:    owner,
		Room:         room,
		ReplyToID:    m.replyToID,
		ReplyToJID:   m.replyToJID,
		ThreadID:     m.threadID,
		ID:           m.id,
		RoomStanzaID: m.roomStanzaID,
		From:         m.from,
		Reactions:    m.reactions,
		ReactionID:   m.reactionFor,
	})
}

// handlePresence maintains the MUC occupant map (room mode) and auto-approves
// roster subscription requests (1:1).
func (b *XMPPBridge) handlePresence(start *xml.StartElement, toks []xml.Token) error {
	from := attr(start.Attr, "from")
	ptype := attr(start.Attr, "type")

	if room := bareJid(from); b.isRoomJID(room) {
		// Only available/unavailable presence describes room membership. Join
		// errors and subscription/probe traffic must not invent mention targets.
		if ptype != "" && ptype != string(stanza.UnavailablePresence) {
			if ptype == "error" {
				b.mu.Lock()
				b.forgetPeerPresenceLocked(from)
				b.mu.Unlock()
			}
			return nil
		}
		nick := resourcepart(from)
		if nick == "" {
			return nil
		}
		// Our own occupant presence carries status code 110.
		if hasStatusCode(toks, "110") {
			b.mu.Lock()
			b.selfNick[room] = nick
			if ptype == "unavailable" {
				delete(b.selfOccupant, room)
			} else if id := roomOccupantID(toks); id != "" {
				if b.selfOccupant == nil {
					b.selfOccupant = make(map[string]string)
				}
				b.selfOccupant[room] = id
			}
			b.mu.Unlock()
		}
		real := ""
		if item, ok := element(toks, "http://jabber.org/protocol/muc#user", "item"); ok {
			real = bareJid(attr(item.Attr, "jid"))
		}
		b.mu.Lock()
		if b.occupants[room] == nil {
			b.occupants[room] = make(map[string]string)
		}
		if ptype == "unavailable" {
			delete(b.occupants[room], nick)
			b.forgetPeerPresenceLocked(from)
			ownNick := b.selfNick[room]
			if ownNick == "" {
				ownNick = b.acct.Nick
			}
			if nick == ownNick {
				// Once we leave a room, its other occupants are no longer live
				// evidence, even if their unavailable stanzas never reach us.
				b.forgetPeerPresenceLocked(room)
			}
		} else {
			b.occupants[room][nick] = real
			b.recordPeerPresenceLocked(from, real, toks)
		}
		b.mu.Unlock()
		return nil
	}

	// Available direct presence is resource-scoped; unrelated subscription
	// traffic must not overwrite a known peer's current show/identity.
	if from != "" {
		b.mu.Lock()
		switch ptype {
		case "":
			b.recordPeerPresenceLocked(from, bareJid(from), toks)
		case "unavailable", "error":
			b.forgetPeerPresenceLocked(from)
		}
		b.mu.Unlock()
	}

	// 1:1: auto-approve subscription requests so the owner sees accurate
	// presence without manual approval.
	if ptype == string(stanza.SubscribePresence) && from != "" {
		return b.approveSubscription(from)
	}
	return nil
}

// ownNick returns our occupant nick in room (server-confirmed via 110 if known,
// else the configured nick).
func (b *XMPPBridge) ownNick(room string) string {
	b.mu.Lock()
	defer b.mu.Unlock()
	if n := b.selfNick[room]; n != "" {
		return n
	}
	return b.acct.Nick
}

// OccupantNicks returns a snapshot of the room's occupant nicks. Empty when the
// room is unknown or nobody has been seen yet; callers must treat that as "no
// information" rather than "nobody is addressable", since the map is populated
// asynchronously from presence and is empty for a moment after every join.
func (b *XMPPBridge) OccupantNicks(room string) []string {
	b.mu.Lock()
	defer b.mu.Unlock()
	m := b.occupants[room]
	if len(m) == 0 {
		return nil
	}
	out := make([]string, 0, len(m))
	for nick := range m {
		out = append(out, nick)
	}
	sort.Strings(out)
	return out
}

// occupantRealJID returns the bare real JID mapped to nick in room, or "".
func (b *XMPPBridge) occupantRealJID(room, nick string) string {
	b.mu.Lock()
	defer b.mu.Unlock()
	if m := b.occupants[room]; m != nil {
		return m[nick]
	}
	return ""
}

// seenDuplicate reports whether id was already handled, recording it if not.
// Bounded to the most recent 500 ids.
func (b *XMPPBridge) seenDuplicate(id string) bool {
	b.mu.Lock()
	defer b.mu.Unlock()
	if _, ok := b.seen[id]; ok {
		return true
	}
	b.seen[id] = struct{}{}
	b.seenOrder = append(b.seenOrder, id)
	if len(b.seenOrder) > 500 {
		evicted := b.seenOrder[0]
		b.seenOrder = b.seenOrder[1:]
		delete(b.seen, evicted)
	}
	return false
}

// hasSeen reports whether id was already handled, WITHOUT recording it. Used by
// the reconnect backfill to skip archived copies of messages the running bridge
// already delivered live (#94).
func (b *XMPPBridge) hasSeen(id string) bool {
	if id == "" {
		return false
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	_, ok := b.seen[id]
	return ok
}

// markSeen records id as handled without reporting whether it already was, so a
// recovered message is not re-delivered by a later backfill.
func (b *XMPPBridge) markSeen(id string) {
	if id == "" {
		return
	}
	b.seenDuplicate(id)
}

// stampLabel renders a delay stamp for a log line, "unknown" when absent.
func stampLabel(t time.Time) string {
	if t.IsZero() {
		return "unknown"
	}
	return t.UTC().Format(time.RFC3339)
}

// Send delivers a chat message to the owner, splitting long text across
// stanzas.
func (b *XMPPBridge) Send(text string) string { return b.SendChatTo(b.acct.Owner, text) }

// SendChatTo posts a 1:1 chat message to an arbitrary JID, splitting long text.
// Returns the stanza ID of the last chunk sent, or "" if nothing was sent.
func (b *XMPPBridge) SendChatTo(to, text string) string {
	return b.SendChatReply(to, text, nil)
}

type chatStateElement struct {
	XMLName xml.Name
}

type chatStateMessage struct {
	stanza.Message
	State chatStateElement
}

func makeChatStateMessage(to jid.JID, state string) chatStateMessage {
	return chatStateMessage{
		Message: stanza.Message{To: to, Type: stanza.ChatMessage},
		State:   chatStateElement{XMLName: xml.Name{Space: chatStatesNS, Local: state}},
	}
}

func (b *XMPPBridge) sendChatState(to, state string) error {
	session := b.currentSession()
	if session == nil {
		return fmt.Errorf("not online")
	}
	toJID, err := jid.Parse(to)
	if err != nil {
		return fmt.Errorf("invalid recipient %q: %w", to, err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	return b.encode(ctx, session, makeChatStateMessage(toJID, state))
}

// SendComposing sends the XEP-0085 composing chat state to a 1:1 recipient.
// It is a best-effort early signal while a streamed send_message call is still
// assembling its arguments; callers should still deliver the body if this
// transient indicator cannot be sent.
func (b *XMPPBridge) SendComposing(to string) error {
	return b.sendChatState(to, "composing")
}

// SendActive sends the XEP-0085 active state, used to clear a composing
// indicator if the following message could not be delivered.
func (b *XMPPBridge) SendActive(to string) error {
	return b.sendChatState(to, "active")
}

// SendChatReply is SendChatTo with an optional XEP-0461 reply stamp. Only the
// first chunk of a split message carries the stamp. A client threads on the
// first stanza, and a repeat of the element on every chunk makes each chunk a
// separate reply to the same parent.
func (b *XMPPBridge) SendChatReply(to, text string, reply *replyTarget, thread ...string) string {
	if b.currentSession() == nil {
		b.log("warning", "send skipped: not online")
		return ""
	}
	var lastID string
	for i, part := range chunk(text, maxBody) {
		id, err := b.encodeChat(to, part, stanza.ChatMessage, replyForChunk(i, reply), thread...)
		if err != nil {
			b.log("error", "send failed: "+err.Error())
			break
		}
		lastID = id
	}
	if lastID != "" {
		b.markOutbound()
	}
	return lastID
}

// noteSpoke records that we sent a groupchat message to room, which keeps the
// room's untagged owner traffic reaching us for ParticipationHorizon.
func (b *XMPPBridge) noteSpoke(room string) {
	b.mu.Lock()
	b.spokeAt[bareJid(room)] = time.Now()
	b.mu.Unlock()
}

// RecentlySpoke reports whether we sent a groupchat message to room within
// ParticipationHorizon — that is, whether we were part of the conversation the
// room is still having.
func (b *XMPPBridge) RecentlySpoke(room string) bool {
	b.mu.Lock()
	defer b.mu.Unlock()
	t, ok := b.spokeAt[bareJid(room)]
	return ok && time.Since(t) < ParticipationHorizon
}

// destKind classifies an agent-chosen reply destination for delivery policy.
type destKind int

const (
	destBlocked destKind = iota // not permitted (unknown JID)
	destRoom                    // a joined MUC → groupchat
	destUser                    // configured owner → 1:1 chat
)

// classifyDest decides how (and whether) to deliver a reply the agent addressed
// to an explicit JID. Configured rooms get groupchat and the owner gets 1:1
// chat. Room membership only supplies mention targets, never DM permission.
func (b *XMPPBridge) classifyDest(dest string) destKind {
	bare := bareJid(dest)
	switch {
	case bare == "":
		return destBlocked
	case b.isRoomJID(bare):
		return destRoom
	case bare == b.ownerBare:
		return destUser
	default:
		return destBlocked
	}
}

// classifyMessageDest extends the normal allowlist only for the explicit
// send_message tool. Room membership remains mandatory even when arbitrary
// peer JIDs are enabled.
func (b *XMPPBridge) classifyMessageDest(dest string, allowArbitrary bool) destKind {
	if self := bareJid(b.acct.JID); self != "" && bareJid(dest) == self {
		return destUser
	}
	kind := b.classifyDest(dest)
	if kind != destBlocked || !allowArbitrary {
		return kind
	}
	parsed, err := jid.Parse(dest)
	if err != nil || parsed.String() == "" {
		return destBlocked
	}
	return destUser
}

// messageDestinationGuidance keeps authorized destinations separate from room
// mention targets. Only configured rooms contribute nicknames; real occupant
// JIDs and archived senders never expand the destination allowlist.
func (b *XMPPBridge) messageDestinationGuidance() string {
	b.mu.Lock()
	defer b.mu.Unlock()
	users := []string{}
	if b.ownerBare != "" {
		users = append(users, b.ownerBare)
	}
	if self := bareJid(b.acct.JID); self != "" && self != b.ownerBare {
		users = append(users, self)
	}
	rooms := []string{}
	for room, joined := range b.roomBares {
		if joined && room != "" {
			rooms = append(rooms, room)
		}
	}
	sort.Strings(rooms)
	members := make([]string, 0, len(rooms))
	for _, room := range rooms {
		nicks := []string{}
		for nick := range b.occupants[room] {
			if nick != "" {
				nicks = append(nicks, nick)
			}
		}
		sort.Strings(nicks)
		members = append(members, fmt.Sprintf("%q: %q", room, nicks))
	}
	return fmt.Sprintf("Allowed 1:1 JIDs: %q. Allowed room JIDs: %q. Room-scoped members/mention names (NOT DM destinations): [%s]. Send to the room JID and mention the member in text.", users, rooms, strings.Join(members, "; "))
}

// isRoomJID reports whether bare is one of the rooms the bridge has joined.
func (b *XMPPBridge) isRoomJID(bare string) bool {
	return b.roomBares[bare]
}

// SetStartupStatus sets the presence <status> label announced on (re)connect,
// before any activity run. Call it before Run to distinguish a fresh start
// ("awake") from a resumed continuation ("resumed"). It falls back to "awake".
func (b *XMPPBridge) SetStartupStatus(status string) {
	if status == "" {
		status = "awake"
	}
	b.mu.Lock()
	b.startStatus = status
	b.mu.Unlock()
}

// SetPresence announces presence with a show (availability axis: "" = available,
// "dnd" = busy, …) and a status label (activity axis), remembering both for
// re-assertion on reconnect. Redundant no-change calls are dropped so streaming
// deltas don't spray identical presence stanzas.
func (b *XMPPBridge) SetPresence(show, status string) {
	b.mu.Lock()
	if show == b.show && status == b.presence {
		b.mu.Unlock()
		return // unchanged; skip the stanza
	}
	// During recovery, changing the underlying label alone is not visible.
	changed := b.show != show || b.recovering == 0
	b.show = show
	b.presence = status
	online := b.online
	b.mu.Unlock()
	if online && changed {
		b.announcePresence()
	}
}

func (b *XMPPBridge) announcePresence() {
	if err := b.encodePresence(); err != nil {
		b.log("warning", "presence failed: "+err.Error())
	}
}

// beginRecoveryPresence overlays the activity label without changing the
// availability used for routing. Its cleanup reveals the latest normal label,
// rather than restoring a snapshot that could overwrite a new turn's state.
func (b *XMPPBridge) beginRecoveryPresence(count int) func() {
	adjust := func(delta int) {
		b.mu.Lock()
		b.recovering += delta
		online := b.online
		b.mu.Unlock()
		if online {
			b.announcePresence()
		}
	}
	adjust(count)
	return func() { adjust(-count) }
}

// SetIdleSince records when the agent last interacted (XEP-0319); pass the
// zero Time to mark it active. The timestamp rides on every subsequent
// presence announcement until updated.
func (b *XMPPBridge) SetIdleSince(t time.Time) {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.idleSince = t
}

// idleSinceISO renders a XEP-0319 'since' attribute (UTC RFC-3339); empty for
// an active agent, which XEP-0319 reads as "interacting now".
func idleSinceISO(t time.Time) string {
	if t.IsZero() {
		return ""
	}
	return t.UTC().Format(time.RFC3339)
}

// GoOffline broadcasts an unavailable presence so the owner's roster stops
// showing the bot online, carrying an optional status describing why (e.g.
// "session ended — …"). Safe to call when already offline (no-op).
func (b *XMPPBridge) GoOffline(status string) {
	if err := b.encodeUnavailable(status); err != nil {
		b.log("warning", "offline presence failed: "+err.Error())
	}
}

func (b *XMPPBridge) currentSession() *xmpp.Session {
	b.mu.Lock()
	defer b.mu.Unlock()
	if !b.online {
		return nil
	}
	return b.session
}

// --- stanza encoders ---

// replyTarget names the message an outbound message answers (XEP-0461).
// author is the JID recorded for that message: an occupant JID
// (room@muc/nick) for a room message, the sender's JID for a 1:1. id is that
// message's stanza id.
type replyTarget struct {
	author string
	id     string
}

// replyElem is the XEP-0461 <reply/> child. Both attributes are mandatory.
type replyElem struct {
	XMLName xml.Name `xml:"urn:xmpp:reply:0 reply"`
	To      string   `xml:"to,attr"`
	ID      string   `xml:"id,attr"`
}

type originID struct {
	XMLName xml.Name `xml:"urn:xmpp:sid:0 origin-id"`
	ID      string   `xml:"id,attr"`
}

type oobLink struct {
	XMLName xml.Name `xml:"jabber:x:oob x"`
	URL     string   `xml:"url"`
}

// chatMessage is one outbound message stanza as it goes on the wire.
type chatMessage struct {
	stanza.Message
	Body   string `xml:"body"`
	Origin originID
	Active *chatStateElement `xml:",omitempty"`
	Reply  *replyElem        `xml:"reply,omitempty"`
	Thread string            `xml:"thread,omitempty"`
	Link   *oobLink          `xml:",omitempty"`
}

// XEP-0359: publish the same sender ID we record and return to the caller.
// A room or account can add its own <stanza-id>; that is a separate identity.
func contentStanza(id string, to jid.JID, typ stanza.MessageType, body string) chatMessage {
	return chatMessage{
		Message: stanza.Message{ID: id, To: to, Type: typ},
		Body:    body,
		Origin:  originID{ID: id},
	}
}

// chatStanza builds one outbound message stanza. reply, when it names both an
// author and an id, adds the XEP-0461 <reply/> child. A half-filled reply adds
// nothing: one attribute alone threads nowhere, and an element with a missing
// attribute is worse than no element.
func chatStanza(id string, to jid.JID, typ stanza.MessageType, body string, reply *replyTarget, thread ...string) chatMessage {
	msg := contentStanza(id, to, typ, body)
	if typ == stanza.ChatMessage {
		msg.Active = &chatStateElement{XMLName: xml.Name{Space: chatStatesNS, Local: "active"}}
	}
	if reply != nil && reply.author != "" && reply.id != "" {
		msg.Reply = &replyElem{To: reply.author, ID: reply.id}
	}
	if len(thread) > 0 {
		msg.Thread = thread[0]
	}
	return msg
}

// replyForChunk returns the reply stamp for chunk i of a split message: the
// first chunk only. A client threads on the first stanza, so a stamp repeated
// on every chunk makes each chunk a separate reply to the same parent.
func replyForChunk(i int, reply *replyTarget) *replyTarget {
	if i == 0 {
		return reply
	}
	return nil
}

// encodeChat sends one message stanza. A non-nil reply adds the XEP-0461
// <reply/> child that names the message this one answers.
func (b *XMPPBridge) encodeChat(to, body string, typ stanza.MessageType, reply *replyTarget, thread ...string) (string, error) {
	session := b.currentSession()
	if session == nil {
		return "", fmt.Errorf("not online")
	}
	toJID, err := jid.Parse(to)
	if err != nil {
		return "", fmt.Errorf("invalid recipient %q: %w", to, err)
	}
	id := newStanzaID()
	msg := chatStanza(id, toJID, typ, body, reply, thread...)
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	return id, b.encodeMessage(ctx, session, msg, to)
}

// encodeMessage gives text and file messages the same outbound identity. Record
// before writing so the room can echo or receive a reply as soon as it arrives.
func (b *XMPPBridge) encodeMessage(ctx context.Context, session *xmpp.Session, msg chatMessage, to string) error {
	id, body := msg.ID, msg.Body
	if b.acct.Request == nil {
		b.recordSelfMessage(id, to, body)
	}
	if room := bareJid(to); b.isRoomJID(room) {
		b.recordRoomReply(room, id, "", to, body, true, false)
	}
	if err := b.encode(ctx, session, msg); err != nil {
		return err
	}
	if b.onAcceptedSent != nil {
		b.onAcceptedSent(to, id, body)
	}
	return nil
}

// SendDisplayedMarker acknowledges a 1:1 owner message with a single XEP-0333
// "displayed" chat marker. Sent to the message's full from-JID so it routes
// back to the originating resource. Only one ack is sent per message (a lone
// XEP-0333 marker, not both a delivery receipt AND a marker), so chat clients
// don't show a doubled acknowledgment. The caller decides WHEN — the bridge
// defers this until pi has actually started the corresponding user message, so
// a stanza that is merely accepted or queued is not marked read (#73).
// Best-effort; failures are logged by the caller, not fatal.
func (b *XMPPBridge) SendDisplayedMarker(to, id string) error {
	if to == "" || id == "" {
		return nil
	}
	b.log("info", fmt.Sprintf("chat marker: XEP-0333 displayed send start stanza_id=%q", id))
	if err := b.encodeReceipt(to, chatMarkersNS, "displayed", id); err != nil {
		b.log("warning", fmt.Sprintf("chat marker: XEP-0333 displayed send failed stanza_id=%q: %v", id, err))
		return err
	}
	b.log("info", fmt.Sprintf("chat marker: XEP-0333 displayed sent stanza_id=%q", id))
	return nil
}

// encodeReceipt sends a bodyless message to `to` carrying a single ack element
// (namespace ns, local name) whose `id` attribute references the acknowledged
// message forID — the wire form shared by XEP-0184 receipts and XEP-0333
// markers.
func (b *XMPPBridge) encodeReceipt(to, ns, local, forID string) error {
	session := b.currentSession()
	if session == nil {
		return fmt.Errorf("not online")
	}
	toJID, err := jid.Parse(to)
	if err != nil {
		return fmt.Errorf("invalid recipient %q: %w", to, err)
	}
	msg := struct {
		stanza.Message
		Ack struct {
			XMLName xml.Name
			ID      string `xml:"id,attr"`
		}
	}{
		Message: stanza.Message{To: toJID, Type: stanza.ChatMessage},
	}
	msg.Ack.XMLName = xml.Name{Space: ns, Local: local}
	msg.Ack.ID = forID
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	return b.encode(ctx, session, msg)
}

// msgHistoryEntry records an inbound or outbound message stanza in the
// history ring buffer, so the bridge can resolve a stanza ID to its source
// JID without the agent having to remember it. Body (truncated) lets an inbound
// XEP-0461 reply quote what it answers (#95). Self marks a stanza this bridge
// sent, and Owner one the owner sent: together they tell a reply target apart —
// a reply to someone else's message is routed to them alone, while a reply to
// ours or the owner's own is ours to answer (#106). Self cannot be inferred from
// FromJID: a room send records the room, which looks exactly like anyone else's
// message in that room, and a room receive records room/nick, whose bare JID is
// the room.
type msgHistoryEntry struct {
	FromJID         string // author of the quoted stanza (XEP-0461)
	ConversationJID string // chat/room target in which it appeared
	SenderID        string // original message ID, for room-assigned reply aliases
	RoomStanzaID    string // verified room-assigned reaction target
	Timestamp       time.Time
	Body            string
	Self            bool
	Owner           bool
}

// msgHistoryCap is the maximum number of stanza IDs retained in history.
const msgHistoryCap = 500

// msgHistoryBodyCap is the most text retained per history entry, so 500 entries
// cannot pin an unbounded amount of message content in memory.
const msgHistoryBodyCap = 200

// recordMessage records a stanza ID -> JID mapping in the history ring buffer,
// evicting the oldest entry if the buffer is full. Used where the body is not
// worth retaining (outbound sends).
func (b *XMPPBridge) recordMessage(id, fromJID string) {
	b.recordMessageBody(id, fromJID, "")
}

// recordSelfMessage records a stanza WE sent, so a later inbound XEP-0461 reply
// to it can be recognised as addressing us (see classify, #106).
func (b *XMPPBridge) recordSelfMessage(id, toJID, body string) {
	b.mu.Lock()
	b.recordMessageBodyLocked(id, toJID, body)
	// Mark it as ours in the same critical section: an eviction landing between
	// two acquisitions could re-insert a zero-value entry that then wins every
	// oldest-eviction scan.
	if e, ok := b.msgHistory[id]; ok {
		e.Self, e.Owner = true, false
		b.msgHistory[id] = e
	}
	b.mu.Unlock()
}

// recordInboundMessage records a stanza we received, marking whether the owner
// sent it. The owner flag lets a later reply to it be recognised as a reply to
// the owner's own message (ours to answer) rather than to a peer's.
func (b *XMPPBridge) recordInboundMessage(id, fromJID, body string, owner bool) {
	b.mu.Lock()
	b.recordMessageBodyLocked(id, fromJID, body)
	if e, ok := b.msgHistory[id]; ok {
		e.Self, e.Owner = false, owner
		b.msgHistory[id] = e
	}
	b.mu.Unlock()
}

// isSelfMessage reports whether id is a stanza this bridge sent.
func (b *XMPPBridge) isSelfMessage(id string) bool {
	if id == "" {
		return false
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.msgHistory[id].Self
}

// lookupRoomReaction resolves the room-assigned XEP-0359 ID carried by a
// groupchat reaction. Unlike replies, reactions must not fall back to a
// sender ID (which another occupant can reuse) or a global message ID.
func (b *XMPPBridge) lookupRoomReaction(room, id string) (msgHistoryEntry, bool) {
	if room == "" || id == "" {
		return msgHistoryEntry{}, false
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	e, ok := b.msgHistory[mucReplyKey(room, id)]
	return e, ok && e.RoomStanzaID == id
}

// recordMessageBody records a stanza ID -> (JID, body) mapping in the history
// ring buffer. The body is what a later inbound reply to this message gets to
// see, so both directions are recorded.
func (b *XMPPBridge) recordMessageBody(id, fromJID, body string) {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.recordMessageBodyLocked(id, fromJID, body)
}

// recordMessageBodyLocked is recordMessageBody with b.mu already held, so a
// caller can update the entry it just wrote in the same critical section.
func (b *XMPPBridge) recordMessageBodyLocked(id, fromJID, body string) {
	if id == "" {
		return
	}
	body = truncateLabel(strings.TrimSpace(body), msgHistoryBodyCap)
	if prev, exists := b.msgHistory[id]; exists {
		// Keep Self and Owner: a re-record (a MAM fetch of our own archived line,
		// a late duplicate) must not unmark a stanza we sent — or one the owner
		// sent — or an unaddressed XEP-0461 reply to it would be classified as
		// not ours and dropped (#106 review).
		b.msgHistory[id] = msgHistoryEntry{FromJID: fromJID, Timestamp: time.Now(), Body: body, Self: prev.Self, Owner: prev.Owner}
		return
	}
	if len(b.msgHistory) >= msgHistoryCap {
		// Evict the oldest entry.
		var oldestKey string
		var oldestTime time.Time
		for k, v := range b.msgHistory {
			if oldestKey == "" || v.Timestamp.Before(oldestTime) {
				oldestKey, oldestTime = k, v.Timestamp
			}
		}
		delete(b.msgHistory, oldestKey)
	}
	b.msgHistory[id] = msgHistoryEntry{FromJID: fromJID, Timestamp: time.Now(), Body: body}
}

// lookupMessage returns the from-JID for a recorded stanza ID, or "" if not found.
func (b *XMPPBridge) lookupMessage(id string) string {
	if id == "" {
		return ""
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	if e, ok := b.msgHistory[id]; ok {
		return e.FromJID
	}
	return ""
}

// lookupMessageEntry returns the recorded entry for a stanza ID, so an inbound
// reply can be resolved to its author, timestamp and a short quote of what it
// answers.
func (b *XMPPBridge) lookupMessageEntry(id string) (msgHistoryEntry, bool) {
	if id == "" {
		return msgHistoryEntry{}, false
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	e, ok := b.msgHistory[id]
	return e, ok
}

// Neither room-assigned IDs nor sender IDs are global. The two scoped indexes
// also keep the room's ID namespace separate from sender-chosen IDs.
func mucReplyKey(room, id string) string  { return room + "\x00" + id }
func mucSenderKey(room, id string) string { return "\x00sender\x00" + room + "\x00" + id }

func (b *XMPPBridge) recordRoomReply(room, senderID, stableID, from, body string, self, owner bool) {
	b.mu.Lock()
	defer b.mu.Unlock()
	record := func(key string) {
		b.recordMessageBodyLocked(key, from, body)
		e := b.msgHistory[key]
		e.Self, e.Owner, e.SenderID, e.RoomStanzaID = self, owner, senderID, stableID
		b.msgHistory[key] = e
	}
	if senderID != "" {
		record(mucSenderKey(room, senderID))
	}
	if stableID != "" {
		record(mucReplyKey(room, stableID))
	}
}

func stanzaDeliveryKey(room, id string) string {
	if room == "" || id == "" {
		return id
	}
	return mucSenderKey(room, id)
}

func (b *XMPPBridge) lookupRoomReply(room, id string) (msgHistoryEntry, bool) {
	if room == "" || id == "" {
		return msgHistoryEntry{}, false
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	if e, ok := b.msgHistory[mucReplyKey(room, id)]; ok {
		return e, true
	}
	if e, ok := b.msgHistory[mucSenderKey(room, id)]; ok {
		return e, true
	}
	e, ok := b.msgHistory[id]
	return e, ok && bareJid(e.FromJID) == room
}

// recordReadHistory retains targets printed by read_messages so a later
// send_message call can reply to an archived stanza without perturbing the
// live routing history used by inbound dispatch.
func (b *XMPPBridge) recordReadHistory(msgs []InboundMessage, directPeer string) {
	b.mu.Lock()
	defer b.mu.Unlock()
	for _, m := range msgs {
		if m.ID == "" && (m.Room == "" || m.RoomStanzaID == "") {
			continue
		}
		from := m.From
		if m.Direct && m.Own {
			from = bareJid(b.acct.JID)
		}
		stamp := m.Stamp
		if stamp.IsZero() {
			stamp = time.Now()
		}
		entry := msgHistoryEntry{
			FromJID: from, ConversationJID: directPeer, Timestamp: stamp,
			Body: truncateLabel(strings.TrimSpace(m.Body), msgHistoryBodyCap),
			Self: m.Own, Owner: m.FromOwner, RoomStanzaID: m.RoomStanzaID,
		}
		if m.ID != "" {
			b.readHistory[m.ID] = entry
		}
		if m.Room != "" && m.RoomStanzaID != "" {
			b.readHistory[mucReplyKey(m.Room, m.RoomStanzaID)] = entry
			if m.ID != "" {
				b.readHistory[mucSenderKey(m.Room, m.ID)] = entry
			}
		}
	}
	for len(b.readHistory) > msgHistoryCap {
		var oldestID string
		var oldest time.Time
		for id, entry := range b.readHistory {
			if oldestID == "" || entry.Timestamp.Before(oldest) {
				oldestID, oldest = id, entry.Timestamp
			}
		}
		delete(b.readHistory, oldestID)
	}
}

// lookupReplyMessage resolves live messages and messages exposed by the
// read_messages archive tool. The latter are kept separate to avoid changing
// inbound routing classifications merely because history was inspected.
func (b *XMPPBridge) lookupReplyMessage(id string) (msgHistoryEntry, bool) {
	if id == "" {
		return msgHistoryEntry{}, false
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	if entry, ok := b.msgHistory[id]; ok {
		return entry, true
	}
	entry, ok := b.readHistory[id]
	return entry, ok
}

// SendReaction reacts to message forID (authored by `to`) with the given emoji,
// per XEP-0444. Each stanza carries the full reaction set for the
// (agent, message) pair, so a later call replaces an earlier one; calling with
// no emoji sends an empty <reactions>, clearing any prior reaction.
// Best-effort: a missing target or an encode failure is logged, not fatal.
func (b *XMPPBridge) SendReaction(to, forID string, emojis ...string) {
	if to == "" || forID == "" {
		return
	}
	if err := b.encodeReaction(to, forID, emojis); err != nil {
		b.log("warning", "reaction failed: "+err.Error())
	}
}

// SendReactionTo reacts to message forID (authored by `to`) with a single
// emoji, taking explicit target parameters. Unlike SendReaction, it accepts a
// single required emoji string. Calling with an empty emoji clears the reaction.
func (b *XMPPBridge) SendReactionTo(to, forID, emoji string) {
	b.SendReaction(to, forID, emoji)
}

// encodeReaction sends a bodyless message to `to` carrying an XEP-0444
// <reactions id='forID'> element with one <reaction> child per emoji. An empty
// emojis slice yields an empty <reactions>, which clears the reaction set.
// When the target is a known room, the stanza is sent as groupchat so clients
// display the reaction within the room context.
func (b *XMPPBridge) encodeReaction(to, forID string, emojis []string) error {
	session := b.currentSession()
	if session == nil {
		return fmt.Errorf("not online")
	}
	toJID, err := jid.Parse(to)
	if err != nil {
		return fmt.Errorf("invalid recipient %q: %w", to, err)
	}
	msgType := stanza.ChatMessage
	if b.isRoomJID(to) {
		msgType = stanza.GroupChatMessage
	}
	type reaction struct {
		XMLName xml.Name `xml:"reaction"`
		Text    string   `xml:",chardata"`
	}
	msg := struct {
		stanza.Message
		Store     xml.Name `xml:"urn:xmpp:hints store"`
		Reactions struct {
			XMLName   xml.Name
			ID        string `xml:"id,attr"`
			Reactions []reaction
		}
	}{
		Message: stanza.Message{To: toJID, Type: msgType},
		Store:   xml.Name{Space: "urn:xmpp:hints", Local: "store"},
	}
	msg.Reactions.XMLName = xml.Name{Space: reactionsNS, Local: "reactions"}
	msg.Reactions.ID = forID
	for _, e := range emojis {
		if e == "" {
			continue
		}
		msg.Reactions.Reactions = append(msg.Reactions.Reactions, reaction{Text: e})
	}
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	return b.encode(ctx, session, msg)
}

// idleElem is the XEP-0319 <idle/> presence child: 'since' carries the
// RFC-3339 timestamp of the agent's last interaction when idle; an empty
// element means the agent is active right now.
type idleElem struct {
	XMLName xml.Name `xml:"urn:xmpp:idle:1 idle"`
	Since   string   `xml:"since,attr,omitempty"`
}

// capsElem is the XEP-0115 <c/> presence child advertising the client's
// capabilities hash, so contacts fetch disco#info once and cache the result.
type capsElem struct {
	XMLName xml.Name `xml:"http://jabber.org/protocol/caps c"`
	Hash    string   `xml:"hash,attr"`
	Node    string   `xml:"node,attr"`
	Ver     string   `xml:"ver,attr"`
}

// vcardXUpdate is the XEP-0153 <x xmlns='vcard-temp:x:update'> presence child
// that advertises the SHA-1 hash of the account's vCard avatar, so clients know
// to (re)fetch it.
type vcardXUpdate struct {
	XMLName xml.Name `xml:"vcard-temp:x:update x"`
	Photo   string   `xml:"photo"`
}

// avatarUpdate returns the vcard-temp:x:update element to attach to a presence
// stanza, or nil when no avatar is configured. As a pointer it is omitted from
// the marshaled presence entirely when nil.
func (b *XMPPBridge) avatarUpdate() *vcardXUpdate {
	if b.avatarHash == "" {
		return nil
	}
	return &vcardXUpdate{Photo: b.avatarHash}
}

// encodePresence announces presence with an optional show and status, carrying
// the XEP-0153 avatar hash when one is configured. It sends the roster-wide
// broadcast AND directed presence to every joined room, so the agent's state
// reads the same in a room as it does in the owner's 1:1.
//
// Both are required. A broadcast presence reaches roster subscribers only — the
// MUC service does not relay it into rooms (XEP-0045 scopes an occupant's
// presence to room@service/nick). Without the directed copies a room roster
// keeps showing whatever state was current at join time, forever, while the
// owner's 1:1 tracks every change.
func (b *XMPPBridge) encodePresence() error {
	b.presenceSendMu.Lock()
	defer b.presenceSendMu.Unlock()
	session := b.currentSession()
	if session == nil {
		return fmt.Errorf("not online")
	}
	show, status := b.currentPresence()
	// Broadcast first: the owner's 1:1 is the primary channel, so it should not
	// be delayed behind per-room stanzas if one of them is slow.
	err := b.encodePresenceTo(session, "", show, status)
	for _, occupant := range b.presenceTargets() {
		// A room that rejects our presence must not stop the others updating,
		// so failures are logged and skipped rather than returned.
		if e := b.encodePresenceTo(session, occupant, show, status); e != nil {
			b.log("warning", "room presence failed for "+occupant+": "+e.Error())
		}
	}
	return err
}

// presenceTargets returns the occupant JIDs (room@service/nick) that should
// receive directed presence updates.
//
// Only rooms whose join we have *confirmed* are included, keyed on selfNick,
// which is populated when the service echoes our own occupant presence with MUC
// status code 110. This is not tidiness. Presence sent to room@service/nick
// WITHOUT an <x xmlns='http://jabber.org/protocol/muc'/> child is, per XEP-0045,
// a legacy "groupchat 1.0" join — and Run announces presence *before* joining
// any room, so targeting un-joined rooms would legacy-join every one of them a
// moment before the real join. A legacy join yields no status code 110 and no
// muc#user items, so occupants[] never learns real JIDs, FromOwner is never true
// in a room, and the owner silently stops being recognised. Gating on 110 makes
// that sequence impossible.
//
// Between joinRoom and the 110 echo, room presence is skipped. joinRoom
// carries the normal show/status, never a transient recovery label whose
// clearing update could otherwise be skipped in that window.
func (b *XMPPBridge) presenceTargets() []string {
	b.mu.Lock()
	defer b.mu.Unlock()
	targets := make([]string, 0, len(b.acct.Rooms))
	for _, room := range b.acct.Rooms {
		bare := bareJid(room)
		nick := b.selfNick[bare]
		if nick == "" {
			continue // not joined, or join not yet confirmed — see above
		}
		targets = append(targets, bare+"/"+nick)
	}
	return targets
}

// currentPresence returns the current <show>/<status> pair under the lock.
func (b *XMPPBridge) currentPresence() (show, status string) {
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.recovering == 1 {
		return b.show, "Back online, catching up on 1 message"
	}
	if b.recovering > 1 {
		return b.show, fmt.Sprintf("Back online, catching up on %d messages", b.recovering)
	}
	return b.show, b.presence
}

// reconnectPresence decides what presence a (re)connect announces, given the
// presence we already hold and the startup label. Normally the startup label
// wins, so the roster shows "awake"/"resumed" rather than a stale idle label
// from a previous session. An agent that is already away/xa keeps its idle
// presence: it describes the agent, not the socket, and the idle watcher
// announces an away period once (awayAnnounced), so a reconnect that cleared it
// would leave the room reading "listening" until the agent next worked. That is
// not cosmetic — @free addresses only away agents (#130), so a cleared away
// state silently puts the agent out of reach of the room. Likewise dnd is live
// runtime work (parent turn, process, or subagent), not socket state: preserve
// it until the corresponding lifecycle update clears it.
func reconnectPresence(show, status, startStatus string) (string, string) {
	if show == "away" || show == "xa" || show == "dnd" {
		return show, status
	}
	return "", startStatus
}

// encodePresenceTo sends one presence stanza. An empty "to" broadcasts
// (roster-wide); otherwise it is directed at that JID.
func (b *XMPPBridge) encodePresenceTo(session *xmpp.Session, to, show, status string) error {
	b.mu.Lock()
	idle := b.idleSince
	b.mu.Unlock()
	p := struct {
		XMLName  xml.Name `xml:"presence"`
		To       string   `xml:"to,attr,omitempty"`
		Show     string   `xml:"show,omitempty"`
		Status   string   `xml:"status,omitempty"`
		Priority int      `xml:"priority"`
		Idle     idleElem
		Caps     capsElem
		VCard    *vcardXUpdate
	}{To: to, Show: show, Status: status, Priority: 0, Idle: idleElem{Since: idleSinceISO(idle)}, Caps: capsElem{Hash: "sha-1", Node: capsNode, Ver: capsVer}, VCard: b.avatarUpdate()}
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	return b.encode(ctx, session, p)
}

// encodeUnavailable broadcasts a roster-wide unavailable presence, marking the
// bot offline, with an optional <status> line describing why.
func (b *XMPPBridge) encodeUnavailable(status string) error {
	session := b.currentSession()
	if session == nil {
		return fmt.Errorf("not online")
	}
	p := struct {
		XMLName xml.Name `xml:"presence"`
		Type    string   `xml:"type,attr"`
		Status  string   `xml:"status,omitempty"`
	}{Type: "unavailable", Status: status}
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	return b.encode(ctx, session, p)
}

// publishAvatar stores the configured image in the account's vCard via an
// XEP-0153 IQ-set (vcard-temp <PHOTO>). No-op when no avatar is configured.
// Must run while the read loop (Serve) is active, since EncodeIQ blocks on the
// IQ result — so the bridge calls it from a goroutine.
func (b *XMPPBridge) publishAvatar() error {
	if b.avatarB64 == "" {
		return nil
	}
	session := b.currentSession()
	if session == nil {
		return fmt.Errorf("not online")
	}
	iq := struct {
		stanza.IQ
		VCard struct {
			XMLName xml.Name `xml:"vcard-temp vCard"`
			Photo   struct {
				XMLName xml.Name `xml:"PHOTO"`
				Type    string   `xml:"TYPE"`
				BinVal  string   `xml:"BINVAL"`
			}
		}
		// jid.JID implements xml.MarshalerAttr, so encoding/xml's `omitempty`
		// on stanza.IQ.To never applies (isEmptyValue doesn't special-case
		// structs) — a zero-value To always marshals to `to=""`, which
		// ejabberd rejects as "Bad value of attribute 'to'". Set it to our
		// own bare JID (the standard self-addressed form for vcard-temp) so
		// the attribute is always well-formed.
	}{IQ: stanza.IQ{Type: stanza.SetIQ, To: session.LocalAddr().Bare()}}
	iq.VCard.Photo.Type = b.avatarType
	iq.VCard.Photo.BinVal = b.avatarB64
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	resp, err := session.EncodeIQ(ctx, iq)
	if err != nil {
		return err
	}
	// Manually check the IQ response for errors instead of using
	// session.UnmarshalIQ with nil — the mellium library panics on nil
	// interface type assertions when the server responds with an error.
	tok, err := resp.Token()
	if err != nil {
		return err
	}
	start, ok := tok.(xml.StartElement)
	if !ok {
		return fmt.Errorf("publish avatar: expected IQ start element")
	}
	_, err = stanza.UnmarshalIQError(resp, start)
	if err != nil {
		return fmt.Errorf("publish avatar: %w", err)
	}
	resp.Close()
	return nil
}

// SendRoomTo posts a groupchat message to a room JID, splitting long text.
// Returns the stanza ID of the last chunk sent, or "" if nothing was sent.
func (b *XMPPBridge) SendRoomTo(room, text string) string {
	return b.SendRoomReply(room, text, nil)
}

// SendRoomReply is SendRoomTo with an optional XEP-0461 reply stamp, carried on
// the first chunk only. Rooms are in scope for the stamp because the agent
// names the answered message. The bridge never infers one.
func (b *XMPPBridge) SendRoomReply(room, text string, reply *replyTarget, thread ...string) string {
	if b.currentSession() == nil {
		b.log("warning", "room send skipped: not online")
		return ""
	}
	var lastID string
	for i, part := range chunk(text, maxBody) {
		id, err := b.encodeChat(room, part, stanza.GroupChatMessage, replyForChunk(i, reply), thread...)
		if err != nil {
			b.log("error", "room send failed: "+err.Error())
			break
		}
		lastID = id
	}
	if lastID != "" {
		b.markOutbound()
		b.noteSpoke(room)
		if len(thread) > 0 && thread[0] != "" {
			b.noteThreadSpoke(room, thread[0], time.Now())
		}
	}
	return lastID
}

// SendFile uploads a local file via XEP-0363 and sends its URL to `to` as an
// XEP-0066 out-of-band message (groupchat if `to` is a joined room, else 1:1),
// so the recipient's client shows it as a downloadable file. It returns the
// share URL on success so the send_file relay can hand it back to the agent
// (to reuse elsewhere, e.g. pasted into a PR) rather than discarding it.
func (b *XMPPBridge) SendFile(to, path string) (string, error) {
	return b.sendFile(to, path, "")
}

func (b *XMPPBridge) sendFile(to, path, threadID string) (string, error) {
	ctx, cancel := context.WithTimeout(context.Background(), 120*time.Second)
	defer cancel()
	return b.sendFileContext(ctx, to, path, threadID)
}

func (b *XMPPBridge) sendFileContext(ctx context.Context, to, path, threadID string) (string, error) {
	session := b.currentSession()
	if session == nil {
		return "", fmt.Errorf("not online")
	}
	fi, err := os.Stat(path)
	if err != nil {
		return "", fmt.Errorf("stat %s: %w", path, err)
	}
	if fi.IsDir() {
		return "", fmt.Errorf("%s is a directory", path)
	}
	svc, err := b.uploadService(ctx)
	if err != nil {
		return "", err
	}
	svcJID, err := jid.Parse(svc)
	if err != nil {
		return "", fmt.Errorf("invalid upload service %q: %w", svc, err)
	}
	name := filepath.Base(path)
	ctype := mime.TypeByExtension(filepath.Ext(name))
	if ctype == "" {
		ctype = "application/octet-stream"
	}
	slot, err := upload.GetSlot(ctx, upload.File{Name: name, Size: int(fi.Size()), Type: ctype}, svcJID, session)
	if err != nil {
		return "", fmt.Errorf("requesting upload slot: %w", err)
	}
	if slot.PutURL == nil || slot.GetURL == nil || slot.PutURL.Hostname() == "" || slot.GetURL.Hostname() == "" {
		return "", fmt.Errorf("invalid upload slot")
	}
	if b.acct.Request != nil && (slot.PutURL.Scheme != "https" || slot.GetURL.Scheme != "https" || slot.PutURL.User != nil || slot.GetURL.User != nil) {
		return "", fmt.Errorf("request uploads require HTTPS without userinfo")
	}
	f, err := os.Open(path)
	if err != nil {
		return "", err
	}
	defer f.Close()
	req, err := slot.Put(ctx, f)
	if err != nil {
		return "", err
	}
	req.ContentLength = fi.Size()
	client := http.DefaultClient
	if b.acct.Request != nil {
		client = &http.Client{CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }}
	}
	resp, err := client.Do(req)
	if err != nil {
		return "", fmt.Errorf("uploading file: %w", err)
	}
	defer resp.Body.Close()
	_, _ = io.Copy(io.Discard, resp.Body)
	if resp.StatusCode != http.StatusOK && resp.StatusCode != http.StatusCreated {
		return "", fmt.Errorf("upload rejected (HTTP %d)", resp.StatusCode)
	}

	typ := stanza.ChatMessage
	if b.isRoomJID(bareJid(to)) {
		typ = stanza.GroupChatMessage
	}
	if err := b.encodeOOB(to, slot.GetURL.String(), typ, threadID); err != nil {
		if b.acct.Request != nil {
			return slot.GetURL.String(), err // Retry notification, not inference or PUT.
		}
		return "", err
	}
	return slot.GetURL.String(), nil
}

// uploadService resolves (and caches) the XEP-0363 upload component JID: the
// configured one, else the first of upload.<domain> / httpupload.<domain> that
// advertises the upload feature via disco#info.
func (b *XMPPBridge) uploadService(ctx context.Context) (string, error) {
	b.uploadMu.Lock()
	cached := b.uploadSvc
	b.uploadMu.Unlock()
	if cached != "" {
		return cached, nil
	}
	session := b.currentSession()
	if session == nil {
		return "", fmt.Errorf("not online")
	}
	candidates := []string{b.acct.UploadService}
	if b.acct.UploadService == "" {
		domain := domainOf(b.acct.JID)
		candidates = []string{"upload." + domain, "httpupload." + domain}
	}
	for _, c := range candidates {
		toJID, err := jid.Parse(c)
		if err != nil {
			continue
		}
		info, err := disco.GetInfo(ctx, "", toJID, session)
		if err != nil {
			continue
		}
		for _, f := range info.Features {
			if f.Var == upload.NS {
				b.uploadMu.Lock()
				b.uploadSvc = c
				b.uploadMu.Unlock()
				return c, nil
			}
		}
	}
	return "", fmt.Errorf("no XEP-0363 upload service found (set uploadService in config)")
}

// encodeOOB sends a message whose body is url plus an XEP-0066 <x> payload, so
// clients render it as a file/link rather than plain text.
func (b *XMPPBridge) encodeOOB(to, url string, typ stanza.MessageType, threadID string) error {
	session := b.currentSession()
	if session == nil {
		return fmt.Errorf("not online")
	}
	toJID, err := jid.Parse(to)
	if err != nil {
		return fmt.Errorf("invalid recipient %q: %w", to, err)
	}
	msg := contentStanza(newStanzaID(), toJID, typ, url)
	msg.Thread = threadID
	msg.Link = &oobLink{URL: url}
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	if err := b.encodeMessage(ctx, session, msg, to); err != nil {
		return err
	}
	if typ == stanza.GroupChatMessage && threadID != "" {
		b.noteThreadSpoke(to, threadID, time.Now())
	}
	return nil
}

// domainOf returns the domain part of a JID (after '@', before '/').
func domainOf(j string) string {
	if at := strings.IndexByte(j, '@'); at >= 0 {
		j = j[at+1:]
	}
	if slash := strings.IndexByte(j, '/'); slash >= 0 {
		j = j[:slash]
	}
	return j
}

// joinRoom sends MUC join presence to room/nick, suppressing history replay
// (maxstanzas=0) so past room chatter isn't reprocessed as new ambient.
func (b *XMPPBridge) joinRoom(room string) error {
	b.presenceSendMu.Lock()
	defer b.presenceSendMu.Unlock()
	session := b.currentSession()
	if session == nil {
		return fmt.Errorf("not online")
	}
	occupant := room + "/" + b.acct.Nick
	// Carry normal activity and availability. Until status 110 confirms the
	// join, this room cannot receive presence updates, so don't put a transient
	// recovery label in the join that might never get cleared.
	b.mu.Lock()
	show, status := b.show, b.presence
	b.mu.Unlock()
	join := struct {
		XMLName xml.Name `xml:"presence"`
		To      string   `xml:"to,attr"`
		Show    string   `xml:"show,omitempty"`
		Status  string   `xml:"status,omitempty"`
		X       struct {
			XMLName xml.Name `xml:"http://jabber.org/protocol/muc x"`
			History struct {
				XMLName    xml.Name `xml:"history"`
				MaxStanzas int      `xml:"maxstanzas,attr"`
			} `xml:"history"`
		} `xml:"x"`
		VCard *vcardXUpdate // XEP-0153 avatar hash, so it shows in the room roster
	}{To: occupant, Show: show, Status: status, VCard: b.avatarUpdate()}
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	return b.encode(ctx, session, join)
}

// approveSubscription auto-accepts a presence subscription request.
func (b *XMPPBridge) approveSubscription(from string) error {
	session := b.currentSession()
	if session == nil {
		return fmt.Errorf("not online")
	}
	fromJID, err := jid.Parse(from)
	if err != nil {
		return fmt.Errorf("invalid subscriber %q: %w", from, err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	return b.encode(ctx, session, stanza.Presence{To: fromJID, Type: stanza.SubscribedPresence})
}

// --- token helpers ---

// hasStatusCode reports whether toks contain a MUC <status code="code"/>
// element (in the muc#user namespace).
func hasStatusCode(toks []xml.Token, code string) bool {
	for _, tok := range toks {
		se, ok := tok.(xml.StartElement)
		if !ok || se.Name.Local != "status" {
			continue
		}
		if attr(se.Attr, "code") == code {
			return true
		}
	}
	return false
}

// attr returns the value of the first attribute named local, or "".
func attr(attrs []xml.Attr, local string) string {
	for _, a := range attrs {
		if a.Name.Local == local {
			return a.Value
		}
	}
	return ""
}

// element returns the first child start-element among toks matching space and
// local name.
func element(toks []xml.Token, space, local string) (xml.StartElement, bool) {
	for _, tok := range toks {
		if se, ok := tok.(xml.StartElement); ok && se.Name.Local == local && se.Name.Space == space {
			return se, true
		}
	}
	return xml.StartElement{}, false
}

// childText returns the character data immediately following the first start
// element with the given local name, or "".
//
// Only a DIRECT child of the stanza being read is considered (the scan stops at
// nested depth): <body> is also the local name of the XHTML-IM payload
// (`<html><body>`) and of the XEP-0461 `<fallback><body>` quote, either of which
// could otherwise be returned as the message text (#95).
func childText(toks []xml.Token, local string) string {
	depth := 0
	for i, tok := range toks {
		switch t := tok.(type) {
		case xml.StartElement:
			if depth == 0 && t.Name.Local == local {
				if i+1 < len(toks) {
					if cd, ok := toks[i+1].(xml.CharData); ok {
						return string(cd)
					}
				}
				return ""
			}
			depth++
		case xml.EndElement:
			if depth > 0 {
				depth--
			}
		}
	}
	return ""
}

// reactionEmojis collects the text of every <reaction> child among toks
// (XEP-0444 reaction elements), in document order.
func reactionEmojis(toks []xml.Token) []string {
	var out []string
	for i, tok := range toks {
		se, ok := tok.(xml.StartElement)
		if !ok || se.Name.Local != "reaction" {
			continue
		}
		if i+1 < len(toks) {
			if cd, ok := toks[i+1].(xml.CharData); ok {
				if e := strings.TrimSpace(string(cd)); e != "" {
					out = append(out, e)
				}
			}
		}
	}
	return out
}

// sendRecordedChat uses a durable caller-owned stanza ID for retryable internal
// receipts. An encode error is never reset authority. Incoming copies are passive.
func (b *XMPPBridge) sendRecordedChat(to, id, body string) error {
	session := b.currentSession()
	if session == nil {
		return fmt.Errorf("not online")
	}
	dest, err := jid.Parse(to)
	if err != nil {
		return err
	}
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	b.recordSelfMessage(id, to, body)
	if err = b.encode(ctx, session, chatStanza(id, dest, stanza.ChatMessage, body, nil)); err != nil {
		return err
	}
	b.markOutbound()
	if b.onAcceptedSent != nil {
		b.onAcceptedSent(to, id, body)
	}
	return nil
}
