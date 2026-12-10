package pimsg

import "time"

// A thread ID is opaque and may be reused in another room.
type roomThread struct {
	room string
	id   string
}

const (
	threadParticipationCap            = 512
	defaultThreadParticipationTimeout = 8 * time.Hour
)

func (b *XMPPBridge) noteThreadSpoke(room, id string, now time.Time) {
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.threadSpokeAt == nil {
		b.threadSpokeAt = make(map[roomThread]time.Time)
	}
	key := roomThread{bareJid(room), id}
	if _, exists := b.threadSpokeAt[key]; !exists && len(b.threadSpokeAt) >= threadParticipationCap {
		// Bound growth even if we send hundreds of unthreaded roots, each of
		// which can become a thread. Evict the oldest timestamp first.
		var oldest roomThread
		var oldestAt time.Time
		for k, at := range b.threadSpokeAt {
			if oldestAt.IsZero() || at.Before(oldestAt) {
				oldest, oldestAt = k, at
			}
		}
		delete(b.threadSpokeAt, oldest)
	}
	b.threadSpokeAt[key] = now
}

func (b *XMPPBridge) recentlySpokeInThread(room, id string) bool {
	b.mu.Lock()
	defer b.mu.Unlock()
	at, ok := b.threadSpokeAt[roomThread{bareJid(room), id}]
	window := b.acct.ThreadParticipationTimeout
	if window <= 0 {
		window = defaultThreadParticipationTimeout
	}
	return ok && time.Since(at) < window
}
