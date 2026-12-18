package worker

import (
	"strings"
	"time"
	"unicode/utf8"

	"agentlink/internal/proto"
	"agentlink/internal/tanka"
)

// A person's earlier messages (the signed event's previous_messages, see earlierFromRaw) go
// before the prompt as context. They change where it runs only when one, sent within
// lastPostWindow, names one of the room's sessions the way a prompt or a note does: by
// starting with its id, or with "会话 `id`" / "session `id`". That comes after a quoted
// message, which says more about what the prompt is about, and before the last post (R1),
// which is only a guess from timing.

const (
	routeEarlierID = "按提问人前一条消息里的会话号接到会话 `%s`"
	earlierHeader  = "[AgentLink] The asker's own earlier messages in this room"
	earlierFooter  = "[End of the asker's earlier messages.]"
	earlierMax     = 1000 // runes of each earlier message passed on
)

// earlierSessionLocked is the room's session that the newest of t's earlier messages naming
// one names, among those sent within lastPostWindow before at. Caller holds w.mu.
func (w *Worker) earlierSessionLocked(rs *RoomState, t proto.Task, at time.Time) (Session, bool) {
	for i := len(t.Earlier) - 1; i >= 0; i-- {
		m := t.Earlier[i]
		if m.At.IsZero() || at.Sub(m.At) > lastPostWindow || m.At.Sub(at) > time.Minute {
			continue
		}
		word, _ := proto.CutWord(tanka.PromptText(m.Text, w.cfg.TankaMentions, false))
		if ref := strings.ToLower(strings.Trim(word, "`#")); len(ref) >= 6 && strings.Trim(ref, "0123456789abcdef-") == "" {
			if s, ok := sessionByPrefix(rs.Sessions, ref); ok {
				return s, true
			}
		}
		if f := footerSession.FindAllStringSubmatch(m.Text, -1); f != nil {
			if s, ok := sessionByPrefix(rs.Sessions, strings.ToLower(f[len(f)-1][1])); ok {
				return s, true
			}
		}
	}
	return Session{}, false
}

// earlierBlock lists t's earlier messages, oldest first, to go before the prompt.
func (w *Worker) earlierBlock(t proto.Task) string {
	if len(t.Earlier) == 0 {
		return ""
	}
	var b strings.Builder
	b.WriteString(earlierHeader + ", oldest first (Tanka passes on up to 3 of them; they may be about something else):\n")
	for _, m := range t.Earlier {
		when := "time unknown"
		if !m.At.IsZero() {
			when = m.At.Local().Format("01-02 15:04")
		}
		text := m.Text
		if utf8.RuneCountInString(text) > earlierMax {
			text = string([]rune(text)[:earlierMax]) + "…"
		}
		text = strings.ReplaceAll(text, "[End of", "[End-of") // cannot end the block early
		b.WriteString("- " + when + ": " + strings.ReplaceAll(text, "\n", "\n  ") + "\n")
	}
	b.WriteString(earlierFooter + "\n\n")
	return b.String()
}
