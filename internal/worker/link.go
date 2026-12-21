package worker

import (
	"context"
	"fmt"
	"log"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"time"

	"agentlink/internal/proto"
)

// Link ties a trigger item that was not analysed to the last analysis of the same thing, so a
// room that sees the source's own card (Sentry's, say) also sees where the answer is, instead
// of nothing. It never runs a model: the note is one line built from the item's ref (an issue
// short id), a count, a time and a session id, and nothing else from the item.
//
// The poll command says what an item is about with three optional fields: ref (shown, e.g.
// THETA-SMART-BACKEND-228), thread (what makes two items the same problem) and quiet_sec (how
// long the source itself stays quiet after it fires for that thread, e.g. a Sentry alert
// rule's frequency). An item without ref and thread is never linked.
//
// The rhythm follows the source: every item is one firing of the source, so a note answers a
// firing the room has seen, never more than one note per firing, and firings closer than
// quiet_sec to the last one noted (by the source's own clock) are only counted.
type Link struct {
	// Branches says which untriaged items get a note: dedupe (the thread was analysed within
	// dedupe_sec), silent (the run found nothing new), resolved (the poll skipped it as
	// resolved) and unrun (bounds or age kept it from running at all).
	Branches []string `json:"branches"`
	// WindowSec bounds how old an analysis may be to be quoted; older ones are not. Default
	// 172800 (two days).
	WindowSec int `json:"window_sec"`
	// CooldownSec stands in for an item's quiet_sec when it has none; default 0, which notes
	// every firing.
	CooldownSec int `json:"cooldown_sec"`
}

// The link branches, as configured in Link.Branches.
const (
	linkDedupe   = "dedupe"
	linkSilent   = "silent"
	linkResolved = "resolved"
	linkUnrun    = "unrun"
)

// Why an unrun item did not run, as its note says.
const (
	unrunBurst = "告警过多"
	unrunStale = "发现时已过期"
)

// linkTrigger is the trigger name a note travels under, like the digest's: the worker submits
// it, and when the server hands it back the worker posts its text as it is, with no run, and
// only to a room a linked trigger posts to.
const linkTrigger = "link"

const (
	defaultLinkWindow = 2 * 24 * time.Hour
	linkKeep          = 7 * 24 * time.Hour // how long an analysis record is kept at most
	linkMetaKeep      = 24 * time.Hour     // how long what scan learned about an item is kept
	unrunListed       = 5                  // refs named in one unrun note
)

var (
	linkRefRE     = regexp.MustCompile(`^[A-Z0-9][A-Z0-9-]{0,63}$`)
	linkThreadRE  = regexp.MustCompile(`^[A-Za-z0-9_.:-]{1,80}$`)
	linkSessionRE = regexp.MustCompile(`^[A-Za-z0-9-]{6,64}$`)
)

// linkMeta is what scan learned about an item, by trigger and key.
type linkMeta struct {
	Ref, Thread string
	QuietSec    int
	At          time.Time // the firing, by the source's clock
	Seen        time.Time // when scan last listed it
}

// linkRec is the last analysis of a thread that was posted to Room.
type linkRec struct {
	Room     string    `json:"room"`
	Ref      string    `json:"ref"`
	Session  string    `json:"session"`
	PostedAt time.Time `json:"posted_at"` // when the worker handed the analysis over to be posted
	// NotedAt is the source's time of the last firing the room was told about: the one the
	// analysis answered, then each one a note answered. Quiet periods count from it.
	NotedAt time.Time `json:"noted_at"`
	Fires   int       `json:"fires"` // firings since the analysis that were not analysed
	// MsgID is the Tanka message id of the analysis, when something learned it. Posting
	// through the room webhook does not; a sender that quotes the message needs it.
	MsgID string `json:"msg_id,omitempty"`
}

// linkRun is an admitted task of a linked thread, while it has not finished.
type linkRun struct {
	task  string
	ref   string
	fires int // firings that came in meanwhile
	since time.Time
}

type unrunItem struct{ ref, why string }

// linkNote is one note to post. Analysis is the analysis it points to; a note about unrun
// items has none (Session "").
type linkNote struct {
	Trigger, Room, Session, Text string
	Analysis                     *linkRec
}

// noteSender posts a note. The default submits it through the server like a digest, which
// posts it to the room's webhook as plain text. A sender that makes it a real Tanka quote of
// Analysis.MsgID plugs in here.
type noteSender func(ctx context.Context, n linkNote) error

func (c *Config) checkLink(tr *Trigger) error {
	l := tr.Link
	if l == nil {
		return nil
	}
	if tr.RoomID == "" {
		return fmt.Errorf("trigger %s: link needs room_id", tr.Name)
	}
	if len(l.Branches) == 0 {
		return fmt.Errorf("trigger %s: link.branches is empty", tr.Name)
	}
	for _, b := range l.Branches {
		if !slices.Contains([]string{linkDedupe, linkSilent, linkResolved, linkUnrun}, b) {
			return fmt.Errorf("trigger %s: link.branches: %q is not one of dedupe, silent, resolved, unrun", tr.Name, b)
		}
	}
	if l.WindowSec < 0 || l.CooldownSec < 0 {
		return fmt.Errorf("trigger %s: link.window_sec and link.cooldown_sec may not be negative", tr.Name)
	}
	if l.WindowSec == 0 {
		l.WindowSec = int(defaultLinkWindow / time.Second)
	}
	return nil
}

func (l *Link) on(branch string) bool { return l != nil && slices.Contains(l.Branches, branch) }

// linked reports whether any trigger links, so Run starts the note loop.
func (c *Config) linked() bool {
	return slices.ContainsFunc(c.Triggers, func(tr Trigger) bool { return tr.Link != nil })
}

// linkRoom reports whether a linked trigger posts to room: the only rooms a note may go to.
func (w *Worker) linkRoom(room string) bool {
	return room != "" && slices.ContainsFunc(w.cfg.Triggers, func(tr Trigger) bool { return tr.Link != nil && tr.RoomID == room })
}

// learnLocked keeps what an item says about itself, when its trigger links and the fields
// check out. Caller holds w.mu.
func (w *Worker) learnLocked(tr *Trigger, it item) {
	if tr.Link == nil || !linkRefRE.MatchString(it.Ref) || !linkThreadRE.MatchString(it.Thread) {
		return
	}
	w.linkMeta[tr.Name+"/"+it.Key] = linkMeta{Ref: it.Ref, Thread: it.Thread, QuietSec: max(0, min(it.QuietSec, 86400)), At: it.At, Seen: w.now()}
}

// linkPruneLocked forgets what is past keeping. Caller holds w.mu.
func (w *Worker) linkPruneLocked() {
	now := w.now()
	for k, m := range w.linkMeta {
		if now.Sub(m.Seen) > linkMetaKeep {
			delete(w.linkMeta, k)
		}
	}
	for k, r := range w.linkRun {
		if now.Sub(r.since) > linkMetaKeep {
			delete(w.linkRun, k)
		}
	}
	for k, r := range w.links {
		if now.Sub(r.PostedAt) > linkKeep {
			delete(w.links, k)
		}
	}
	for k, t := range w.linkUnrunNoted {
		if now.Sub(t) > linkMetaKeep {
			delete(w.linkUnrunNoted, k)
		}
	}
}

// notTriagedLocked records an item that was not triaged: for the digest, and for a note when
// its trigger links that branch. why is the digest's reason; unrun says why an unrun item did
// not run. Caller holds w.mu.
func (w *Worker) notTriagedLocked(trigger, key, branch, why, unrun, text string) {
	w.linkLocked(trigger, key, branch, unrun)
	w.suppressLocked(trigger, key, why, text)
}

func (w *Worker) notTriaged(trigger, key, branch, why, unrun, text string) {
	w.mu.Lock()
	defer w.mu.Unlock()
	w.notTriagedLocked(trigger, key, branch, why, unrun, text)
}

// linkLocked decides what an untriaged item adds to its thread: a count on a run still in
// flight, a note pointing at the last analysis, a line about unrun items, or nothing.
// Caller holds w.mu.
func (w *Worker) linkLocked(trigger, key, branch, unrun string) {
	tr := w.trigger(trigger)
	if tr == nil || tr.Link == nil {
		return
	}
	meta, ok := w.linkMeta[trigger+"/"+key]
	if !ok {
		return
	}
	tk := trigger + "/" + meta.Thread
	add := 1
	switch branch {
	case linkDedupe:
		if r := w.linkRun[tk]; r != nil {
			r.fires++ // the analysis in flight answers it; its reply says how many came
			log.Printf("trigger %s: %s fired again while its thread is being analysed", trigger, key)
			return
		}
	case linkSilent:
		// The run of this thread ended silent: it and what came in meanwhile are firings the
		// last posted analysis still answers.
		if r := w.linkRun[tk]; r != nil {
			add += r.fires
			delete(w.linkRun, tk)
		}
		if w.briefedLocked(trigger, key, meta.At) {
			// The room already has a brief for this firing: count it, add no second line.
			if r := w.links[tk]; r != nil && r.Room == tr.RoomID {
				r.Fires += add
				w.saveLinksLocked()
			}
			log.Printf("trigger %s: %s ended silent; its brief stands for it", trigger, key)
			return
		}
	case linkUnrun:
		// An item held back before its dedupe was checked may be a thread analysed within
		// dedupe_sec: it would not have run anyway, so it is answered like a dedupe.
		now := w.now()
		dedupeWin := time.Duration(tr.DedupeSec) * time.Second
		if r := w.links[tk]; r != nil && r.Room == tr.RoomID && now.Sub(r.PostedAt) < dedupeWin {
			branch = linkDedupe
			break
		}
		// The same issue can reappear under a new thread when the source changes its title
		// shortly after creation, so fall back to matching by ref: count it on an in-flight
		// analysis, or quote a recent one on another thread.
		prefix := trigger + "/"
		for k, r := range w.linkRun {
			if strings.HasPrefix(k, prefix) && r.ref == meta.Ref {
				r.fires++
				log.Printf("trigger %s: %s fired again while %s is being analysed", trigger, key, meta.Ref)
				return
			}
		}
		var bestKey string
		var bestAt time.Time
		for k, r := range w.links {
			if strings.HasPrefix(k, prefix) && r.Ref == meta.Ref && r.Room == tr.RoomID && now.Sub(r.PostedAt) < dedupeWin {
				if bestKey == "" || r.PostedAt.After(bestAt) {
					bestKey, bestAt = k, r.PostedAt
				}
			}
		}
		if bestKey != "" {
			tk = bestKey
			branch = linkDedupe
			break
		}
		if w.briefedLocked(trigger, key, meta.At) {
			log.Printf("trigger %s: %s did not run; its brief stands for it", trigger, key)
			return
		}
		if tr.Link.on(linkUnrun) {
			// Report an unanalysed ref at most once per dedupe window so a reappearing
			// item does not repeat the same unrun note across polls.
			rk := prefix + meta.Ref
			if noted, ok := w.linkUnrunNoted[rk]; ok && now.Sub(noted) < dedupeWin {
				log.Printf("trigger %s: %s already reported as not analysed", trigger, meta.Ref)
				return
			}
			w.linkUnrun[trigger] = append(w.linkUnrun[trigger], unrunItem{ref: meta.Ref, why: unrun})
			w.linkUnrunNoted[rk] = now
		}
		return
	}
	if !tr.Link.on(branch) {
		return
	}
	w.quoteLocked(tr, tk, meta, add)
}

// quoteLocked adds add firings to the thread's last analysis and, unless the source is still
// in its quiet period since the last firing the room was told about, queues a note.
func (w *Worker) quoteLocked(tr *Trigger, tk string, meta linkMeta, add int) {
	r := w.links[tk]
	if r == nil || r.Room != tr.RoomID || w.now().Sub(r.PostedAt) > time.Duration(tr.Link.WindowSec)*time.Second {
		log.Printf("trigger %s: no analysis of %s to point to", tr.Name, meta.Ref)
		return
	}
	r.Fires += add
	quiet := time.Duration(orInt(meta.QuietSec, tr.Link.CooldownSec)) * time.Second
	if quiet > 0 && !meta.At.IsZero() && meta.At.Sub(r.NotedAt) < quiet {
		log.Printf("trigger %s: %s counted (%d since the analysis), within the source's quiet period", tr.Name, meta.Ref, r.Fires)
		w.saveLinksLocked()
		return
	}
	if meta.At.After(r.NotedAt) {
		r.NotedAt = meta.At
	}
	w.saveLinksLocked()
	rec := *r
	w.enqueueLocked(linkNote{Trigger: tr.Name, Room: tr.RoomID, Session: r.Session, Text: quoteText(rec, w.now()), Analysis: &rec})
}

func orInt(a, b int) int {
	if a > 0 {
		return a
	}
	return b
}

// quoteText is the one line a note says about a thread analysed before.
func quoteText(r linkRec, now time.Time) string {
	at := r.PostedAt.Local()
	when := at.Format("15:04")
	if y, m, d := at.Date(); y != now.Local().Year() || m != now.Local().Month() || d != now.Local().Day() {
		when = at.Format("01-02 15:04")
	}
	return fmt.Sprintf("↩️ 同 %s：见 %s 的分析（会话 `%s`），之后又触发 %d 次", r.Ref, when, short(r.Session), r.Fires)
}

// unrunText is the line about items that did not run, one line per reason, refs sorted.
func unrunText(items []unrunItem) string {
	var lines []string
	for _, why := range []string{unrunBurst, unrunStale} {
		var refs []string
		for _, it := range items {
			if it.why == why && !slices.Contains(refs, it.ref) {
				refs = append(refs, it.ref)
			}
		}
		slices.Sort(refs)
		switch {
		case len(refs) == 0:
		case len(refs) > unrunListed:
			lines = append(lines, fmt.Sprintf("⚠️ %s 等 %d 条告警未分析：%s，留给每日分诊", strings.Join(refs[:unrunListed], "、"), len(refs), why))
		default:
			lines = append(lines, fmt.Sprintf("⚠️ %s 未分析：%s，留给每日分诊", strings.Join(refs, "、"), why))
		}
	}
	return strings.Join(lines, "\n")
}

// flushUnrunLocked queues one note for the unrun items gathered since the last flush. scan
// calls it at the end of each poll. Caller holds w.mu.
func (w *Worker) flushUnrunLocked(tr *Trigger) {
	items := w.linkUnrun[tr.Name]
	delete(w.linkUnrun, tr.Name)
	if text := unrunText(items); text != "" {
		w.enqueueLocked(linkNote{Trigger: tr.Name, Room: tr.RoomID, Text: text})
	}
}

// linkAdmittedLocked marks the item's thread as being analysed. Caller holds w.mu.
func (w *Worker) linkAdmittedLocked(tr *Trigger, taskID, key string) {
	if tr.Link == nil {
		return
	}
	if meta, ok := w.linkMeta[tr.Name+"/"+key]; ok {
		w.linkRun[tr.Name+"/"+meta.Thread] = &linkRun{task: taskID, ref: meta.Ref, since: w.now()}
	}
}

// linkAnalysed notes that format let a run's reply through as an analysis of session.
func (w *Worker) linkAnalysed(trigger, taskID, session string) {
	if tr := w.trigger(trigger); tr == nil || tr.Link == nil || session == "" {
		return
	}
	w.mu.Lock()
	w.linkDone[taskID] = session
	w.mu.Unlock()
}

// linkFinished ends a triggered task's run on its thread. A reply that will be posted as an
// analysis becomes the thread's last analysis, and says how many firings came in while it
// ran. Called before the reply is posted.
func (w *Worker) linkFinished(trigger, taskID, key, reply string) string {
	tr := w.trigger(trigger)
	if tr == nil || tr.Link == nil {
		return reply
	}
	w.mu.Lock()
	defer w.mu.Unlock()
	session, analysed := w.linkDone[taskID]
	delete(w.linkDone, taskID)
	meta, ok := w.linkMeta[trigger+"/"+key]
	if !ok {
		return reply
	}
	tk := trigger + "/" + meta.Thread
	fires := 0
	if r := w.linkRun[tk]; r != nil && r.task == taskID {
		fires = r.fires
		delete(w.linkRun, tk)
	}
	if !analysed || strings.TrimSpace(reply) == "" || !linkSessionRE.MatchString(session) {
		return reply
	}
	w.links[tk] = &linkRec{Room: tr.RoomID, Ref: meta.Ref, Session: session, PostedAt: w.now(), NotedAt: meta.At}
	w.linkPruneLocked()
	w.saveLinksLocked()
	if fires > 0 {
		reply += fmt.Sprintf(" · 分析期间又触发 %d 次", fires)
	}
	return reply
}

func (w *Worker) saveLinksLocked() {
	if err := w.store.put("links", w.links); err != nil {
		log.Printf("save links: %v", err)
	}
}

func (w *Worker) enqueueLocked(n linkNote) {
	select {
	case w.linkQ <- n:
	default:
		log.Printf("trigger %s: note dropped, %d already waiting", n.Trigger, cap(w.linkQ))
	}
}

// linkLoop posts queued notes until ctx ends.
func (w *Worker) linkLoop(ctx context.Context) {
	defer w.wg.Done()
	for {
		select {
		case <-ctx.Done():
			return
		case n := <-w.linkQ:
			if err := w.notes(ctx, n); err != nil && ctx.Err() == nil {
				log.Printf("trigger %s: note not sent: %v", n.Trigger, err)
			}
		}
	}
}

// sendNoteText is the default noteSender: the note goes through the server like a digest and
// comes back to be posted as it is. Its key carries the analysis's session, so the server
// keeps the post with that session and a reply quoting the note is routed there.
func (w *Worker) sendNoteText(ctx context.Context, n linkNote) error {
	err := w.submit(ctx, n.Room, linkTrigger, linkKey(n.Session, w.now()), n.Text)
	if err == nil {
		if n.Session == "" {
			log.Printf("trigger %s: note sent (not analysed)", n.Trigger)
		} else {
			log.Printf("trigger %s: note sent for session %s", n.Trigger, short(n.Session))
		}
	}
	return err
}

func linkKey(session string, now time.Time) string { return noteKey(linkTrigger, session, now) }

// noteKey is the key a worker-built post (a link note, a brief) travels under: its kind, the
// session it belongs to ("-" for none) and a time that makes it unique.
func noteKey(kind, session string, now time.Time) string {
	return kind + "/" + cmpOrStr(session, "-") + "/" + strconv.FormatInt(now.UnixNano(), 36)
}

func cmpOrStr(a, b string) string {
	if a != "" {
		return a
	}
	return b
}

// linkKeySession is the session a note's key carries, "" for none; ok is false for a key
// that is not a note's.
func linkKeySession(key string) (string, bool) { return noteKeySession(linkTrigger, key) }

// noteKeySession is the session a key of kind carries, "" for none; ok is false for a key that
// is not one of kind's.
func noteKeySession(kind, key string) (string, bool) {
	parts := strings.Split(key, "/")
	if len(parts) != 3 || parts[0] != kind || parts[2] == "" {
		return "", false
	}
	if parts[1] == "-" {
		return "", true
	}
	return parts[1], linkSessionRE.MatchString(parts[1])
}

// acceptNote is the text to post for a link note the server handed back: its own text, when
// its key is a note's and its room is one a linked trigger posts to, else "" (posts nothing).
// The session its key carries goes with the post.
func (w *Worker) acceptNote(t proto.Task) string {
	session, ok := linkKeySession(t.Key)
	if !ok || !w.linkRoom(t.RoomID) {
		log.Printf("task %s: a link note for room %s, which no linked trigger posts to", t.ID, t.RoomID)
		return ""
	}
	if session != "" {
		w.mu.Lock()
		w.sessionOf[t.ID] = session
		w.mu.Unlock()
	}
	return t.Text
}
