package worker

import (
	"context"
	"fmt"
	"log"
	"math"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"time"
	"unicode"
	"unicode/utf8"

	"agentlink/internal/proto"
)

// Brief posts a short, script-built summary of a trigger item next to the source's own card,
// for cards that say too little on their own (a Sentry monitor card shows neither the monitor
// nor the value). It never runs a model. The poll command hands over structured fields
// (item.Brief); the worker checks each against its own shape and builds the text itself, so no
// free text from the source reaches the room: no issue title, no message, no request data.
//
// The rhythm follows the source, like Link: a brief answers one firing the poll has seen
// (the source's card already exists), at most one per firing, no sooner than MinDelaySec after
// the firing by the source's clock, and no more often per thread than the larger of WindowSec
// and the item's quiet_sec. When Link will point the firing at an earlier analysis, the brief
// stays out of the way; when the brief went out, Link does not add its own line for the same
// firing. Until Live is set a brief is only logged.
type Brief struct {
	// Live posts briefs. Off (the default) a brief is written to the log and nothing is posted.
	Live bool `json:"live"`
	// Projects are the source projects whose items may get a brief: those whose cards the
	// room actually receives (for Sentry, the relay's RELAYED_PROJECTS). Required.
	Projects []string `json:"projects"`
	// WindowSec is the least time between two briefs of a thread, by the source's clock;
	// default 14400 (4 h). An item's quiet_sec raises it, never lowers it.
	WindowSec int `json:"window_sec"`
	// MinDelaySec is how long after the firing a brief waits, so it lands after the card;
	// default 30.
	MinDelaySec int `json:"min_delay_sec"`
	// MaxPerMin bounds briefs a trigger sends in any minute; default 3. Over it, briefs are
	// dropped (logged), never queued.
	MaxPerMin int `json:"max_per_min"`
}

// briefFields is what an item says for its brief. Every field is optional; a field that does
// not have its expected shape is left out of the text.
type briefFields struct {
	Kind      string    `json:"kind"`       // "monitor"; nothing else is briefed yet
	Project   string    `json:"project"`    // the source project, checked against Brief.Projects
	Name      string    `json:"name"`       // the monitor's configured name (not an issue title)
	Value     *float64  `json:"value"`      // the value that fired
	Aggregate string    `json:"aggregate"`  // e.g. count(), p95(measurements.ttfd)
	WindowSec int       `json:"window_sec"` // the monitor's time window
	Op        string    `json:"op"`         // gt, gte, lt, lte
	Critical  *float64  `json:"critical"`   // the critical threshold
	Warning   *float64  `json:"warning"`    // the warning threshold
	Envs      []string  `json:"envs"`       // environments the monitor's query covers
	Marker    string    `json:"marker"`     // the marker string the query matches
	Runbook   string    `json:"runbook"`    // anchor in docs/operations/sentry-alerts.md
	FirstSeen time.Time `json:"first_seen"` // when the issue was first seen
	Ledger    string    `json:"ledger"`     // the triage ledger's status for it
	Jira      string    `json:"jira"`       // the ledger's ticket
}

// briefTrigger is the trigger name a brief travels under, like a link note's: the worker
// submits it, and when the server hands it back the worker posts its text as it is, with no
// run, and only to a room a live brief trigger posts to.
const briefTrigger = "brief"

const (
	defaultBriefWindow   = 4 * time.Hour
	defaultBriefDelay    = 30 * time.Second
	defaultBriefPerMin   = 3
	briefNameMax         = 120 // runes
	briefRunbookDoc      = "sentry-alerts.md"
	briefMaxQuietSeconds = 7 * 24 * 3600
)

var (
	briefTokenRE   = regexp.MustCompile(`^[A-Za-z0-9_.-]{1,64}$`)
	briefEnvRE     = regexp.MustCompile(`^[A-Z][A-Z0-9_-]{0,31}$`)
	briefAggRE     = regexp.MustCompile(`^[a-z_]{1,32}\([A-Za-z0-9_.]{0,48}\)$`)
	briefMarkerRE  = regexp.MustCompile(`^[a-z][a-z0-9_]*(\.[a-z0-9_]+)+$`)
	briefAnchorRE  = regexp.MustCompile(`^[a-z0-9-]{1,80}$`)
	briefJiraRE    = regexp.MustCompile(`^TH-[0-9]{1,6}$`)
	briefMentionRE = regexp.MustCompile(`<@[^>]*>?|\[\[|\]\]`)
)

// briefLedger maps the triage ledger's status values to what the brief says.
var briefLedger = map[string]string{
	"draft":            "草稿",
	"watch":            "观察中",
	"covered":          "已覆盖",
	"no-action":        "无需处理",
	"fixed-online":     "已修复上线",
	"fixed-unreleased": "已修复待发版",
	"filed":            "已建单",
	"dismissed":        "已忽略",
}

var briefOps = map[string]string{"gt": ">", "gte": "≥", "lt": "<", "lte": "≤"}

// briefJob is one brief waiting for its time.
type briefJob struct {
	Trigger, Room, Ref, Session, Text string
	Due                               time.Time
	Live                              bool
}

func (c *Config) checkBrief(tr *Trigger) error {
	b := tr.Brief
	if b == nil {
		return nil
	}
	if tr.RoomID == "" {
		return fmt.Errorf("trigger %s: brief needs room_id", tr.Name)
	}
	if len(b.Projects) == 0 {
		return fmt.Errorf("trigger %s: brief.projects is empty", tr.Name)
	}
	for _, p := range b.Projects {
		if !briefTokenRE.MatchString(p) {
			return fmt.Errorf("trigger %s: brief.projects: %q is not a project slug", tr.Name, p)
		}
	}
	if b.WindowSec < 0 || b.MinDelaySec < 0 || b.MaxPerMin < 0 {
		return fmt.Errorf("trigger %s: brief.window_sec, min_delay_sec and max_per_min may not be negative", tr.Name)
	}
	b.WindowSec = defaultInt(b.WindowSec, int(defaultBriefWindow/time.Second))
	b.MinDelaySec = defaultInt(b.MinDelaySec, int(defaultBriefDelay/time.Second))
	b.MaxPerMin = defaultInt(b.MaxPerMin, defaultBriefPerMin)
	return nil
}

// briefed reports whether any trigger briefs, so Run starts the brief loop.
func (c *Config) briefed() bool {
	return slices.ContainsFunc(c.Triggers, func(tr Trigger) bool { return tr.Brief != nil })
}

// briefRoom reports whether a trigger posts live briefs to room: the only rooms a brief may go to.
func (w *Worker) briefRoom(room string) bool {
	return room != "" && slices.ContainsFunc(w.cfg.Triggers, func(tr Trigger) bool {
		return tr.Brief != nil && tr.Brief.Live && tr.RoomID == room
	})
}

// briefThread is what makes two of tr's items the same thing for a brief: the item's thread
// when it has a usable one, else its key.
func briefThread(tr *Trigger, it item) string {
	if linkThreadRE.MatchString(it.Thread) {
		return tr.Name + "/" + it.Thread
	}
	return tr.Name + "/" + it.Key
}

// briefLocked decides whether a fresh item gets a brief and queues it. scan calls it for each
// firing it has not seen before, whether the item runs now, waits, or will be refused later.
// Caller holds w.mu.
func (w *Worker) briefLocked(tr *Trigger, it item) {
	b := tr.Brief
	if b == nil || it.Brief == nil || it.Skip != "" {
		return
	}
	f := it.Brief
	if f.Kind != "monitor" || !slices.Contains(b.Projects, f.Project) {
		return // not briefed yet, or the room gets no card for that project
	}
	thread := briefThread(tr, it)
	mark := "brief/" + thread
	window := time.Duration(max(b.WindowSec, min(it.QuietSec, briefMaxQuietSeconds))) * time.Second
	if last, ok := w.marks[mark]; ok && it.At.Sub(last) < window {
		return // briefed this thread within the window (or this very firing)
	}
	ref := ""
	if linkRefRE.MatchString(it.Ref) {
		ref = it.Ref
	}
	// The last analysis of the thread in this room. When Link will quote it for this firing
	// (a run of the thread is in flight, or the key ran within dedupe_sec, so it will not run
	// again), the brief stays out of the way: one quick line per firing.
	session := ""
	if tr.Link != nil {
		tk := tr.Name + "/" + it.Thread
		if w.linkRun[tk] != nil {
			log.Printf("trigger %s: no brief for %s: its thread is being analysed", tr.Name, it.Key)
			return
		}
		if r := w.links[tk]; r != nil && r.Room == tr.RoomID {
			ran, did := w.marks["ran/"+tr.Name+"/"+it.Key]
			fresh := w.now().Sub(r.PostedAt) <= time.Duration(tr.Link.WindowSec)*time.Second
			if fresh && tr.Link.on(linkDedupe) && did && w.now().Sub(ran) < time.Duration(tr.DedupeSec)*time.Second {
				log.Printf("trigger %s: no brief for %s: a link note points it at session %s", tr.Name, it.Key, short(r.Session))
				return
			}
			session = r.Session
			if !linkSessionRE.MatchString(session) {
				session = ""
			}
		}
	}
	text := briefText(*f, ref, w.links[tr.Name+"/"+it.Thread], session, w.now())
	if !w.briefBurstLocked(tr) {
		log.Printf("trigger %s: brief for %s dropped: over brief.max_per_min %d", tr.Name, it.Key, b.MaxPerMin)
		return
	}
	w.setMarkLocked(mark, it.At)
	if b.Live {
		w.briefedAt[tr.Name+"/"+it.Key] = it.At
	}
	job := briefJob{Trigger: tr.Name, Room: tr.RoomID, Ref: ref, Session: session, Text: text,
		Due: it.At.Add(time.Duration(b.MinDelaySec) * time.Second), Live: b.Live}
	select {
	case w.briefQ <- job:
	default:
		log.Printf("trigger %s: brief for %s dropped, %d already waiting", tr.Name, it.Key, cap(w.briefQ))
	}
}

// briefBurstLocked spends one of tr's briefs for this minute, or reports there is none left.
func (w *Worker) briefBurstLocked(tr *Trigger) bool {
	cut := w.now().Add(-time.Minute)
	runs := slices.DeleteFunc(w.briefRuns[tr.Name], func(at time.Time) bool { return at.Before(cut) })
	if len(runs) >= tr.Brief.MaxPerMin {
		w.briefRuns[tr.Name] = runs
		return false
	}
	w.briefRuns[tr.Name] = append(runs, w.now())
	return true
}

// briefedLocked reports whether a live brief went out for this firing of trigger's key, so
// Link need not add a line of its own for it. Caller holds w.mu.
func (w *Worker) briefedLocked(trigger, key string, at time.Time) bool {
	b, ok := w.briefedAt[trigger+"/"+key]
	return ok && !at.IsZero() && b.Equal(at)
}

// briefPruneLocked forgets briefed firings past keeping. Caller holds w.mu.
func (w *Worker) briefPruneLocked() {
	cut := w.now().Add(-linkMetaKeep)
	for k, at := range w.briefedAt {
		if at.Before(cut) {
			delete(w.briefedAt, k)
		}
	}
}

// briefText builds a brief from fields that passed their checks; the others are left out.
// last is the thread's last analysis in the room, if any, and session its session when the
// brief points to it.
func briefText(f briefFields, ref string, last *linkRec, session string, now time.Time) string {
	name := briefName(f.Name)
	if name == "" {
		name = "（未命名 monitor）"
	}
	lines := []string{"【速览】指标告警 · " + name}

	if f.Value != nil && finite(*f.Value) {
		var b strings.Builder
		b.WriteString("- 触发：")
		if w := briefWindow(f.WindowSec); w != "" {
			b.WriteString(w + " ")
		}
		agg := "值"
		if briefAggRE.MatchString(f.Aggregate) {
			agg = f.Aggregate
		}
		b.WriteString(agg + " = " + num(*f.Value))
		op, okOp := briefOps[f.Op]
		var th []string
		level := ""
		if okOp && f.Warning != nil && finite(*f.Warning) {
			th = append(th, op+" "+num(*f.Warning)+" 警告")
			if crosses(f.Op, *f.Value, *f.Warning) {
				level = "警告"
			}
		}
		if okOp && f.Critical != nil && finite(*f.Critical) {
			th = append(th, op+" "+num(*f.Critical)+" 严重")
			if crosses(f.Op, *f.Value, *f.Critical) {
				level = "严重"
			}
		}
		if level != "" {
			b.WriteString(" → " + level)
		}
		if len(th) > 0 {
			b.WriteString("（" + strings.Join(th, "，") + "）")
		}
		lines = append(lines, b.String())
	}

	var scope []string
	var envs []string
	for _, e := range f.Envs {
		e = strings.ToUpper(e)
		if briefEnvRE.MatchString(e) && !slices.Contains(envs, e) && len(envs) < 6 {
			envs = append(envs, e)
		}
	}
	if len(envs) > 0 {
		scope = append(scope, "范围 "+strings.Join(envs, " / ")+"（查询条件）")
	}
	if briefMarkerRE.MatchString(f.Marker) && len(f.Marker) <= 80 {
		scope = append(scope, "marker `"+f.Marker+"`")
	}
	if ref != "" {
		scope = append(scope, ref)
	}
	if !f.FirstSeen.IsZero() {
		scope = append(scope, "首次 "+f.FirstSeen.Local().Format("01-02"))
	}
	if len(scope) > 0 {
		lines = append(lines, "- "+strings.Join(scope, " · "))
	}

	var known []string
	if s, ok := briefLedger[f.Ledger]; ok {
		known = append(known, "台账："+s)
	}
	if briefJiraRE.MatchString(f.Jira) {
		known = append(known, f.Jira)
	}
	if briefAnchorRE.MatchString(f.Runbook) {
		known = append(known, "处置："+briefRunbookDoc+"#"+f.Runbook)
	}
	if len(known) > 0 {
		lines = append(lines, "- "+strings.Join(known, " · "))
	}
	if last != nil && session != "" {
		lines = append(lines, fmt.Sprintf("- 上次分析：%s（会话 `%s`）", when(last.PostedAt, now), short(session)))
	}
	lines = append(lines, "（脚本整理的告警字段，不是分析结论）")
	return strings.Join(lines, "\n")
}

// briefName is a monitor's name made safe for one line of a room message: control characters
// and line breaks become spaces, backticks and mention or marker syntax go, runs of spaces
// collapse, and it is cut to briefNameMax runes.
func briefName(s string) string {
	if !utf8.ValidString(s) {
		s = strings.ToValidUTF8(s, "")
	}
	s = briefMentionRE.ReplaceAllString(s, "")
	s = strings.Map(func(r rune) rune {
		switch {
		case r == '`':
			return -1
		case unicode.IsControl(r) || unicode.IsSpace(r):
			return ' '
		}
		return r
	}, s)
	s = strings.Join(strings.Fields(s), " ")
	if r := []rune(s); len(r) > briefNameMax {
		s = string(r[:briefNameMax]) + "…"
	}
	return s
}

func briefWindow(sec int) string {
	switch {
	case sec <= 0 || sec > 7*24*3600:
		return ""
	case sec%3600 == 0:
		return strconv.Itoa(sec/3600) + " 小时"
	case sec%60 == 0:
		return strconv.Itoa(sec/60) + " 分钟"
	}
	return strconv.Itoa(sec) + " 秒"
}

func finite(v float64) bool { return !math.IsNaN(v) && !math.IsInf(v, 0) }

func num(v float64) string { return strconv.FormatFloat(v, 'f', -1, 64) }

func crosses(op string, v, th float64) bool {
	switch op {
	case "gt":
		return v > th
	case "gte":
		return v >= th
	case "lt":
		return v < th
	case "lte":
		return v <= th
	}
	return false
}

// when is a time the way notes say it: HH:MM today, MM-DD HH:MM otherwise.
func when(at, now time.Time) string {
	at = at.Local()
	if y, m, d := at.Date(); y == now.Local().Year() && m == now.Local().Month() && d == now.Local().Day() {
		return at.Format("15:04")
	}
	return at.Format("01-02 15:04")
}

// briefLoop sends queued briefs when they are due, until ctx ends.
func (w *Worker) briefLoop(ctx context.Context) {
	defer w.wg.Done()
	for {
		var job briefJob
		select {
		case <-ctx.Done():
			return
		case job = <-w.briefQ:
		}
		if d := job.Due.Sub(w.now()); d > 0 {
			t := time.NewTimer(d)
			select {
			case <-ctx.Done():
				t.Stop()
				return
			case <-t.C:
			}
		}
		w.sendBrief(ctx, job)
	}
}

// sendBrief posts a brief through the server like a link note, or only logs it when its
// trigger is not live.
func (w *Worker) sendBrief(ctx context.Context, job briefJob) {
	w.logRun(runRecord{Event: "brief", Trigger: job.Trigger, Bytes: len(job.Text), DryRun: !job.Live})
	if !job.Live {
		log.Printf("trigger %s: brief (dry run, not posted) for %s:\n%s", job.Trigger, cmpOrStr(job.Ref, "-"), job.Text)
		return
	}
	if err := w.submit(ctx, job.Room, briefTrigger, noteKey(briefTrigger, job.Session, w.now()), job.Text); err != nil {
		if ctx.Err() == nil {
			log.Printf("trigger %s: brief for %s not sent: %v", job.Trigger, cmpOrStr(job.Ref, "-"), err)
		}
		return
	}
	log.Printf("trigger %s: brief sent for %s", job.Trigger, cmpOrStr(job.Ref, "-"))
}

// acceptBrief is the text to post for a brief the server handed back: its own text, when its
// key is a brief's and its room is one a live brief trigger posts to, else "" (posts nothing).
// The session its key carries, if any, goes with the post.
func (w *Worker) acceptBrief(t proto.Task) string {
	session, ok := noteKeySession(briefTrigger, t.Key)
	if !ok || !w.briefRoom(t.RoomID) {
		log.Printf("task %s: a brief for room %s, which no live brief trigger posts to", t.ID, t.RoomID)
		return ""
	}
	if session != "" {
		w.mu.Lock()
		w.sessionOf[t.ID] = session
		w.mu.Unlock()
	}
	return t.Text
}
