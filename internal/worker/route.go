package worker

import (
	"cmp"
	"regexp"
	"strings"
	"time"
	"unicode/utf8"

	"agentlink/internal/proto"
)

// A person's prompt that does not start with a session id is routed, in this order:
//  1. it quotes a post whose text names a session (a reply's footer, a link note): there;
//  2. the server matched the quoted post to the session that made it: there;
//  3. it quotes a message that names an alert the room has an analysis of: that analysis's session;
//  4. it quotes nothing and one of the asker's earlier messages names a session (earlier.go): there;
//  5. it quotes nothing, within lastPostWindow of the worker's last post to the room, which
//     another session than the current one made: that session, which may still hand it on;
//  6. else the room's current session, offered the room's other sessions to hand it on to.
// The footer of an inferred route says how it was picked, so the room can correct it.

// lastPostWindow is how long after the worker's last post to a room an unquoted prompt is
// taken to follow up on it.
const lastPostWindow = 15 * time.Minute

const (
	routeQuotedID  = "按引用消息里的会话号接到会话 `%s`"
	routeQuotedRef = "按引用消息里的告警接到会话 `%s`"
	routeLastPost  = "按最近回帖接到会话 `%s`，不对请以会话号开头重发"
)

// footerSession finds the session a post names: "session `id`" in a reply's footer, "会话 `id`"
// in a link note. Tanka may or may not keep the backticks in a quoted message's text.
var footerSession = regexp.MustCompile("(?i)(?:session|会话)\\s*`?([0-9a-f]{8}(?:-[0-9a-f-]{1,28})?)`?")

// inferRoute sets t.RouteSessionID, and t.RouteNote for the footer, when the worker can place a
// person's prompt better than the server did. It runs before the task is queued, so the queue
// and the run agree on the session.
func (w *Worker) inferRoute(t *proto.Task) {
	if !w.mayHandOff(*t) || parseCommand(t.Text).name != "prompt" {
		return
	}
	if _, _, ok := w.addressed(t.RoomID, t.Text); ok {
		return
	}
	w.mu.Lock()
	defer w.mu.Unlock()
	rs := w.roomLocked(t.RoomID)
	if t.QuotedText != "" {
		if m := footerSession.FindAllStringSubmatch(t.QuotedText, -1); m != nil {
			if s, ok := sessionByPrefix(rs.Sessions, strings.ToLower(m[len(m)-1][1])); ok {
				t.RouteSessionID, t.RouteNote = s.ID, routeQuotedID
				return
			}
		}
	}
	if t.RouteSessionID != "" {
		return
	}
	if t.QuotedText != "" {
		if s, ok := w.sessionForRefLocked(t.RoomID, rs, t.QuotedText); ok {
			t.RouteSessionID, t.RouteNote = s.ID, routeQuotedRef
		}
		return
	}
	if t.ReplyMessageID != "" {
		return // quotes a message the worker cannot place: not a follow-up on the last post
	}
	at := cmp.Or(t.CreatedAt, w.now())
	if s, ok := w.earlierSessionLocked(rs, *t, at); ok {
		t.RouteSessionID, t.RouteNote = s.ID, routeEarlierID
		return
	}
	lp := rs.LastPost
	if lp == nil || lp.Session == "" || lp.Session == rs.SessionID || lp.At.After(at) || at.Sub(lp.At) > lastPostWindow {
		return
	}
	if s, ok := sessionByID(rs.Sessions, lp.Session); ok {
		t.RouteSessionID, t.RouteNote = s.ID, routeLastPost
	}
}

// sessionForRefLocked is the session of the room's latest analysis whose ref (a Sentry short
// id) text names, if the room still has it. Caller holds w.mu.
func (w *Worker) sessionForRefLocked(room string, rs *RoomState, text string) (Session, bool) {
	upper := strings.ToUpper(text)
	var best *linkRec
	for _, r := range w.links {
		if (best == nil || r.PostedAt.After(best.PostedAt)) && r.Room == room && containsRef(upper, r.Ref) {
			best = r
		}
	}
	if best == nil {
		return Session{}, false
	}
	return sessionByID(rs.Sessions, best.Session)
}

// containsRef reports whether ref occurs in text as a whole id: "APP-22" is not in "APP-22X".
func containsRef(text, ref string) bool {
	for i := 0; ref != ""; {
		j := strings.Index(text[i:], ref)
		if j < 0 {
			return false
		}
		start, end := i+j, i+j+len(ref)
		if (start == 0 || !refChar(text[start-1])) && (end == len(text) || !refChar(text[end])) {
			return true
		}
		i = start + 1
	}
	return false
}

func refChar(c byte) bool { return c == '-' || c >= '0' && c <= '9' || c >= 'A' && c <= 'Z' }

const (
	quotedHeader = "[AgentLink] The message this one quotes"
	quotedFooter = "[End of the quoted message.]"
	quotedMax    = 2000 // runes of the quoted text passed on
)

// quotedBlock is the message t quotes, to go before the prompt, unless the prompt is routed to
// the session that posted it (that session has it already) or quotes nothing.
func (w *Worker) quotedBlock(t proto.Task) string {
	text := strings.TrimSpace(t.QuotedText)
	if text == "" || t.RouteNote == routeQuotedID || t.RouteSessionID != "" && t.RouteNote == "" {
		return ""
	}
	if utf8.RuneCountInString(text) > quotedMax {
		text = string([]rune(text)[:quotedMax]) + "…"
	}
	text = strings.ReplaceAll(text, "[End of", "[End-of") // cannot end the block early
	from := cmp.Or(preview(t.QuotedFrom, 40), "unknown sender")
	return quotedHeader + ", from " + from + ":\n" + text + "\n" + quotedFooter + "\n\n"
}

// replyLine is the first line of a run's reply, kept with its session for the list of other
// sessions; "" for a run that said nothing people saw.
func replyLine(res RunResult, err error) string {
	text := strings.TrimSpace(res.Text)
	if err != nil || res.IsError || res.Stopped || text == silentMarker || handoffLine.MatchString(text) {
		return ""
	}
	for line := range strings.SplitSeq(text, "\n") {
		if line = strings.Trim(line, " \t#*>_`"); line != "" {
			return preview(line, 80)
		}
	}
	return ""
}
