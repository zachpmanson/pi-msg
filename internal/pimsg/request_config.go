package pimsg

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"time"

	"mellium.im/xmpp/jid"
)

type requestPolicy struct {
	public    bool
	senders   map[string]bool
	timeout   time.Duration
	maxQueued int
}

// encoding/json normally accepts case variants, repeated fields and null.
// Do not let those silently change a receiver's admission or execution mode.
func checkModeFields(data []byte, keys map[string]json.RawMessage) error {
	for key, raw := range keys {
		for _, field := range []string{"mode", "allowedSenders", "timeoutSeconds", "maxQueued"} {
			if !strings.EqualFold(key, field) {
				continue
			}
			if key != field {
				return fmt.Errorf("invalid request field spelling %q", key)
			}
			if bytes.Equal(raw, []byte("null")) || (key == "mode" && string(raw) == `""`) {
				return fmt.Errorf("empty %s", key)
			}
		}
	}
	if _, err := strictJSON(data); err != nil {
		return errors.New("invalid or duplicate account fields")
	}
	return nil
}

func requestBare(raw string) (string, error) {
	j, err := jid.Parse(raw)
	if err != nil || j.Localpart() == "" || strings.ContainsAny(raw, "/*") || strings.TrimSpace(raw) != raw {
		return "", errors.New("expected a bare user JID")
	}
	return j.Bare().String(), nil
}

func resolveRequestPolicy(a Account) (*requestPolicy, error) {
	switch a.Mode {
	case "", "chat":
		if a.AllowedSenders != nil || a.TimeoutSeconds != nil || a.MaxQueued != nil {
			return nil, errors.New("allowedSenders, timeoutSeconds and maxQueued require request mode; chat DMs are owner-only")
		}
		return nil, nil
	case "request":
	default:
		return nil, errors.New("mode must be chat or request")
	}
	if len(a.Rooms) > 0 || a.ResetSessionOnAway || a.AutoreconcileTimeout != "" || a.ReconcileSkill != "" || a.BeforeAgentStartText != "" || a.AllowArbitraryJid || a.Workdir != "" || (a.MAM != nil && *a.MAM) || a.CreditWatch != nil {
		return nil, errors.New("request mode is DM-only and cannot use chat session, workdir, tool or history settings")
	}
	self, err := requestBare(a.JID)
	if err != nil {
		return nil, fmt.Errorf("jid: %w", err)
	}
	owner, err := requestBare(a.Owner)
	if err != nil || owner == self {
		return nil, errors.New("request owner must be a different bare user JID")
	}
	p := &requestPolicy{senders: map[string]bool{}, timeout: 120 * time.Second, maxQueued: 10}
	if a.TimeoutSeconds != nil {
		if *a.TimeoutSeconds < 1 || *a.TimeoutSeconds > 600 {
			return nil, errors.New("timeoutSeconds must be 1..600")
		}
		p.timeout = time.Duration(*a.TimeoutSeconds) * time.Second
	}
	if a.MaxQueued != nil {
		if *a.MaxQueued < 1 || *a.MaxQueued > 100 {
			return nil, errors.New("maxQueued must be 1..100")
		}
		p.maxQueued = *a.MaxQueued
	}
	if a.AllowedSenders == nil {
		p.senders[owner] = true
		return p, nil
	}
	var wildcard string
	if json.Unmarshal(a.AllowedSenders, &wildcard) == nil && wildcard == "*" {
		p.public = true
		return p, nil
	}
	var list []string
	if json.Unmarshal(a.AllowedSenders, &list) != nil || len(list) == 0 {
		return nil, errors.New(`allowedSenders must be "*" or a non-empty array of bare JIDs`)
	}
	for _, raw := range list {
		who, err := requestBare(raw)
		if err != nil || who == self || p.senders[who] {
			return nil, errors.New("invalid, self or duplicate allowedSenders entry")
		}
		p.senders[who] = true
	}
	return p, nil
}
