package worker

import (
	"cmp"
	"fmt"
	"slices"
	"strings"
	"time"
)

// A person's prompt in a room that triggers post to goes with a block of what came in there
// lately, so "the last two alerts" can be answered from what the worker knows rather than from
// whichever session happens to get the prompt. It reads the records the worker keeps anyway:
// the link records of analyses (link.go), the items not triaged since the last digest
// (digest.go), and the triggered tasks queued or running.

const (
	recentHeader = "[AgentLink] Triggered items in this room"
	recentFooter = "[End of triggered items.]"
	recentWindow = 2 * time.Hour
	recentMax    = 12 // lines, newest first
)

// recentBlock lists the room's triggered items of the last recentWindow, newest first, to go
// before a prompt, or "" when there were none.
func (w *Worker) recentBlock(roomID string) string {
	type entry struct {
		at   time.Time
		line string
	}
	var items []entry
	add := func(at time.Time, format string, a ...any) {
		items = append(items, entry{at, at.Local().Format("15:04") + " " + fmt.Sprintf(format, a...)})
	}
	w.mu.Lock()
	now := w.now()
	in := func(at time.Time) bool { return !at.IsZero() && now.Sub(at) <= recentWindow }
	for _, r := range w.links {
		if r.Room == roomID && in(r.PostedAt) {
			if r.Fires > 0 {
				add(r.PostedAt, "%s · analysis posted, session `%s` · fired %d more time(s) since without a new analysis", r.Ref, short(r.Session), r.Fires)
			} else {
				add(r.PostedAt, "%s · analysis posted, session `%s`", r.Ref, short(r.Session))
			}
		}
	}
	for _, s := range w.supp.Items {
		if tr := w.trigger(s.Trigger); tr != nil && tr.RoomID == roomID && in(s.At) {
			add(s.At, "%s · not analysed: %s", w.itemNameLocked(s.Trigger, s.Key, s.Summary), s.Why)
		}
	}
	for _, q := range w.queues {
		for _, t := range q.tasks {
			if t.RoomID != roomID || t.Trigger == "" || t.Trigger == digestTrigger || t.Trigger == linkTrigger {
				continue
			}
			name := w.itemNameLocked(t.Trigger, t.Key, summarize(t.Text))
			if r, ok := w.running[t.ID]; ok {
				add(r.since, "%s · being analysed now, session `%s`", name, short(r.session))
			} else {
				add(cmp.Or(t.CreatedAt, now), "%s · waiting to be analysed", name)
			}
		}
	}
	w.mu.Unlock()
	if len(items) == 0 {
		return ""
	}
	slices.SortStableFunc(items, func(a, b entry) int { return b.at.Compare(a.at) })
	var b strings.Builder
	fmt.Fprintf(&b, "%s in the last %s, newest first (now %s):\n", recentHeader, "2 h", now.Local().Format("01-02 15:04"))
	for i, it := range items {
		if i == recentMax {
			fmt.Fprintf(&b, "- … %d older\n", len(items)-recentMax)
			break
		}
		b.WriteString("- " + it.line + "\n")
	}
	b.WriteString(recentFooter + "\n\n")
	return b.String()
}

// itemNameLocked names a triggered item: its ref (a Sentry short id) when its trigger links it,
// else the start of its text. Caller holds w.mu.
func (w *Worker) itemNameLocked(trigger, key, summary string) string {
	if m, ok := w.linkMeta[trigger+"/"+key]; ok && m.Ref != "" {
		return m.Ref
	}
	return cmp.Or(preview(summary, 80), key)
}
