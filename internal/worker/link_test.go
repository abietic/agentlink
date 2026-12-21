package worker

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"agentlink/internal/proto"
	"agentlink/internal/seal"
)

const linkSession = "1f85c3d6-aaaa-bbbb-cccc-000000000001"

// secretish stands in for an item's text: notes must never carry any of it.
const secretish = "SECRET-ERROR-TEXT patient=Alice"

func linkWorker(t *testing.T, l *Link, mod func(*Trigger)) (*Worker, *time.Time) {
	t.Helper()
	f := newFixture(t)
	tr := Trigger{Name: "sentry", RoomID: "R1", DedupeSec: 43200, MaxPending: -1, MaxPerMin: -1, Link: l}
	if mod != nil {
		mod(&tr)
	}
	f.cfg.Triggers = []Trigger{tr}
	if err := f.cfg.checkTriggers(); err != nil {
		t.Fatal(err)
	}
	w, err := New(f.cfg)
	if err != nil {
		t.Fatal(err)
	}
	now := time.Date(2026, 12, 18, 19, 0, 0, 0, time.Local)
	w.now = func() time.Time { return now }
	return w, &now
}

// fire is one firing of the source as scan sees it: what the item says about itself.
func fire(w *Worker, key, ref, thread string, at time.Time) {
	w.mu.Lock()
	defer w.mu.Unlock()
	w.learnLocked(&w.cfg.Triggers[0], item{Key: key, At: at, Text: secretish, Ref: ref, Thread: thread, QuietSec: 1800})
}

// analyse admits key and finishes it as a posted analysis in session.
func analyse(t *testing.T, w *Worker, id, key string) string {
	t.Helper()
	if err := w.admit(proto.Task{ID: id, Trigger: "sentry", Key: key, Text: secretish}); err != nil {
		t.Fatal(err)
	}
	w.linkAnalysed("sentry", id, linkSession)
	return w.linkFinished("sentry", id, key, "【跟进中】analysis\n\nsession `1f85c3d6`")
}

// dedupe is what dispatch does with a task admit refuses as already run.
func dedupe(t *testing.T, w *Worker, key string) {
	t.Helper()
	err := w.admit(proto.Task{ID: "d-" + key, Trigger: "sentry", Key: key, Text: secretish})
	if !errors.Is(err, errAlreadyRan) {
		t.Fatalf("admit %s: %v, want already ran", key, err)
	}
	w.notTriaged("sentry", key, linkDedupe, whyDedupe, "", secretish)
}

func notes(w *Worker) []linkNote {
	var out []linkNote
	for {
		select {
		case n := <-w.linkQ:
			out = append(out, n)
		default:
			return out
		}
	}
}

func checkNote(t *testing.T, n linkNote, want string) {
	t.Helper()
	if n.Text != want {
		t.Fatalf("note %q\nwant %q", n.Text, want)
	}
	if strings.Contains(n.Text, "\n") || strings.Contains(n.Text, "SECRET") || strings.Contains(n.Text, "Alice") {
		t.Fatalf("a note is one line of ids and counts only: %q", n.Text)
	}
	if n.Room != "R1" || n.Trigger != "sentry" {
		t.Fatalf("note addressed to %+v", n)
	}
}

func TestLinkConfig(t *testing.T) {
	f := newFixture(t)
	for _, tc := range []struct {
		tr   Trigger
		want string
	}{
		{Trigger{Name: "a", Link: &Link{Branches: []string{"dedupe"}}}, "link needs room_id"},
		{Trigger{Name: "a", RoomID: "R1", Link: &Link{}}, "branches is empty"},
		{Trigger{Name: "a", RoomID: "R1", Link: &Link{Branches: []string{"all"}}}, `"all" is not one of`},
		{Trigger{Name: "a", RoomID: "R1", Link: &Link{Branches: []string{"dedupe"}, CooldownSec: -1}}, "may not be negative"},
		{Trigger{Name: linkTrigger}, "link notes' name"},
	} {
		c := f.cfg
		c.Triggers = []Trigger{tc.tr}
		if err := c.checkTriggers(); err == nil || !strings.Contains(err.Error(), tc.want) {
			t.Errorf("%+v: err = %v, want %q", tc.tr, err, tc.want)
		}
	}
	c := f.cfg
	c.Triggers = []Trigger{{Name: "a", RoomID: "R1", Link: &Link{Branches: []string{"dedupe", "silent"}}}}
	if err := c.checkTriggers(); err != nil {
		t.Fatal(err)
	}
	if l := c.Triggers[0].Link; l.WindowSec != 172800 || l.CooldownSec != 0 {
		t.Fatalf("defaults: %+v", l)
	}
	if !c.linked() {
		t.Fatal("linked() missed the trigger")
	}
}

// TestLinkFollowsTheSource walks one issue through an analysis and the firings after it:
// one note per firing the room saw, none within the source's own quiet period, counts kept.
func TestLinkFollowsTheSource(t *testing.T) {
	w, now := linkWorker(t, &Link{Branches: []string{"dedupe", "silent", "unrun"}}, nil)
	t0 := now.Add(-2 * time.Minute)
	fire(w, "sentry:g1:100", "THETA-SMART-BACKEND-228", "g1", t0)
	if err := w.admit(proto.Task{ID: "a1", Trigger: "sentry", Key: "sentry:g1:100", Text: secretish}); err != nil {
		t.Fatal(err)
	}
	// Firing again while it is analysed: counted on the analysis, no note.
	fire(w, "sentry:g1:100", "THETA-SMART-BACKEND-228", "g1", t0.Add(time.Minute))
	dedupe(t, w, "sentry:g1:100")
	if n := notes(w); len(n) != 0 {
		t.Fatalf("a note while the analysis runs: %+v", n)
	}
	*now = now.Add(4 * time.Minute) // 19:04
	w.linkAnalysed("sentry", "a1", linkSession)
	reply := w.linkFinished("sentry", "a1", "sentry:g1:100", "【需处理】…\n\nsession `1f85c3d6`")
	if !strings.HasSuffix(reply, "session `1f85c3d6` · 分析期间又触发 1 次") {
		t.Fatalf("analysis reply: %q", reply)
	}

	// The source's next firing, past its quiet period: one note.
	*now = now.Add(35 * time.Minute)
	fire(w, "sentry:g1:100", "THETA-SMART-BACKEND-228", "g1", t0.Add(32*time.Minute))
	dedupe(t, w, "sentry:g1:100")
	n := notes(w)
	if len(n) != 1 {
		t.Fatalf("notes: %+v", n)
	}
	checkNote(t, n[0], "↩️ 同 THETA-SMART-BACKEND-228：见 19:04 的分析（会话 `1f85c3d6`），之后又触发 1 次")
	if n[0].Session != linkSession || n[0].Analysis == nil || n[0].Analysis.PostedAt.IsZero() {
		t.Fatalf("note does not point at the analysis: %+v", n[0])
	}
	// Another workflow firing for the same thread inside the quiet period is only counted.
	fire(w, "sentry:g1:101", "THETA-SMART-BACKEND-229", "g1", t0.Add(40*time.Minute))
	w.admit(proto.Task{ID: "x", Trigger: "sentry", Key: "sentry:g1:101"}) // a new key runs...
	w.linkFinished("sentry", "x", "sentry:g1:101", "")                    // ...and fails without a reply
	fire(w, "sentry:g1:100", "THETA-SMART-BACKEND-228", "g1", t0.Add(45*time.Minute))
	dedupe(t, w, "sentry:g1:100")
	if n := notes(w); len(n) != 0 {
		t.Fatalf("a note within the quiet period: %+v", n)
	}
	// Past it, the count says what came meanwhile; the next day shows the date.
	*now = now.Add(20 * time.Hour)
	fire(w, "sentry:g1:100", "THETA-SMART-BACKEND-228", "g1", t0.Add(20*time.Hour))
	w.marks = map[string]time.Time{"ran/sentry/sentry:g1:100": *now} // still within dedupe_sec
	dedupe(t, w, "sentry:g1:100")
	n = notes(w)
	if len(n) != 1 {
		t.Fatalf("notes: %+v", n)
	}
	checkNote(t, n[0], "↩️ 同 THETA-SMART-BACKEND-228：见 12-18 19:04 的分析（会话 `1f85c3d6`），之后又触发 3 次")

	// The record survives a restart.
	w2, err := New(w.cfg)
	if err != nil {
		t.Fatal(err)
	}
	if r := w2.links["sentry/g1"]; r == nil || r.Session != linkSession || r.Fires != 3 {
		t.Fatalf("after restart: %+v", r)
	}
}

// TestLinkSilent checks a silent run of an analysed thread notes the last analysis, only within
// the window, and only with silent on.
func TestLinkSilent(t *testing.T) {
	for _, tc := range []struct {
		name    string
		link    *Link
		age     time.Duration
		want    string
		wantRun bool
	}{
		{"within the window", &Link{Branches: []string{"silent"}}, 30 * time.Hour, "↩️ 同 A-1：见 12-17 13:00 的分析（会话 `1f85c3d6`），之后又触发 2 次", false},
		{"past the window", &Link{Branches: []string{"silent"}}, 49 * time.Hour, "", false},
		{"silent off", &Link{Branches: []string{"dedupe"}}, time.Hour, "", false},
		{"one-day window", &Link{Branches: []string{"silent"}, WindowSec: 86400}, 30 * time.Hour, "", false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			w, now := linkWorker(t, tc.link, func(tr *Trigger) { tr.DedupeSec = 60 })
			start := *now
			*now = start.Add(-tc.age)
			fire(w, "k1", "A-1", "g1", *now)
			analyse(t, w, "a1", "k1")
			*now = start
			// A new issue of the thread runs, another firing comes in, and the run ends silent.
			fire(w, "k2", "A-1", "g1", start.Add(-time.Minute))
			if err := w.admit(proto.Task{ID: "a2", Trigger: "sentry", Key: "k2"}); err != nil {
				t.Fatal(err)
			}
			w.marks["ran/sentry/k2"] = start
			dedupe(t, w, "k2")
			ctx := context.Background()
			if got := w.format(ctx, proto.Task{ID: "a2", Trigger: "sentry", Key: "k2", Text: secretish}, Run{}, RunResult{Text: "[[silent]]", SessionID: "s2"}, nil, nil); got != "" {
				t.Fatalf("silent reply posted: %q", got)
			}
			if w.linkFinished("sentry", "a2", "k2", "") != "" {
				t.Fatal("silent reply grew a footer")
			}
			n := notes(w)
			if tc.want == "" {
				if len(n) != 0 {
					t.Fatalf("notes: %+v", n)
				}
			} else {
				if len(n) != 1 {
					t.Fatalf("notes: %+v", n)
				}
				checkNote(t, n[0], tc.want)
			}
			if len(w.linkRun) != 0 {
				t.Fatalf("run left behind: %+v", w.linkRun)
			}
		})
	}
}

// TestLinkUnrun checks items kept from running by the bounds or by age are named in one line
// per poll, and that one of a thread analysed within dedupe_sec points at that analysis.
func TestLinkUnrun(t *testing.T) {
	hs := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { fmt.Fprint(w, `{"id":"x"}`) }))
	defer hs.Close()
	f := newFixture(t)
	items := filepath.Join(t.TempDir(), "items.jsonl")
	write := func(its ...item) {
		var b []byte
		for _, it := range its {
			l, _ := json.Marshal(it)
			b = append(append(b, l...), '\n')
		}
		os.WriteFile(items, b, 0o600)
	}
	f.cfg.ServerURL = hs.URL
	f.cfg.Triggers = []Trigger{{Name: "sentry", RoomID: "R1", Command: []string{"cat", items}, DedupeSec: 43200, MaxPending: 1, MaxPerMin: -1,
		Link: &Link{Branches: []string{"dedupe", "unrun"}}}}
	if err := f.cfg.checkTriggers(); err != nil {
		t.Fatal(err)
	}
	w, err := New(f.cfg)
	if err != nil {
		t.Fatal(err)
	}
	w.setIdentity(Identity{DeviceID: "d", DeviceKey: seal.NewPrivateKey().Bytes(), ServerKey: seal.NewPrivateKey().PublicKey().Bytes()})
	ctx := context.Background()
	now := time.Now()
	it := func(key, ref, thread string, age time.Duration) item {
		return item{Key: key, At: now.Add(-age), Text: secretish, Ref: ref, Thread: thread, QuietSec: 1800}
	}

	// An old analysis of thread gZ, within dedupe_sec.
	w.mu.Lock()
	w.learnLocked(&w.cfg.Triggers[0], it("z", "Z-9", "gZ", time.Hour))
	w.mu.Unlock()
	analyse(t, w, "az", "z") // takes the one slot until finished
	write(it("a", "A-1", "gA", time.Minute), it("b", "B-2", "gB", time.Minute), it("z2", "Z-9", "gZ", time.Minute),
		it("old", "O-3", "gO", 2*time.Hour), item{Key: "noref", At: now.Add(-2 * time.Hour), Text: secretish})
	if err := w.scan(ctx, w.cfg.Triggers[0]); err != nil {
		t.Fatal(err)
	}
	n := notes(w)
	if len(n) != 1 {
		t.Fatalf("after the first poll: %+v", n)
	}
	checkNote(t, n[0], "⚠️ O-3 未分析：发现时已过期，留给每日分诊")
	if n[0].Session != "" || n[0].Analysis != nil {
		t.Fatalf("an unrun note points at an analysis: %+v", n[0])
	}
	// They leave the list while held: unrun, except gZ, analysed this morning.
	write()
	if err := w.scan(ctx, w.cfg.Triggers[0]); err != nil {
		t.Fatal(err)
	}
	n = notes(w)
	if len(n) != 2 {
		t.Fatalf("after they left: %+v", n)
	}
	got := []string{n[0].Text, n[1].Text}
	want := []string{"↩️ 同 Z-9：见", "⚠️ A-1、B-2 未分析：告警过多，留给每日分诊"}
	if !strings.HasPrefix(got[0], want[0]) || got[1] != want[1] {
		t.Fatalf("notes %q, want %q", got, want)
	}
	// Burst refusals at admit wait for the next poll's line; more than five are cut short.
	w.mu.Lock()
	for i := range 7 {
		w.learnLocked(&w.cfg.Triggers[0], it(fmt.Sprint("p", i), fmt.Sprint("P-", i), fmt.Sprint("gP", i), time.Minute))
	}
	w.mu.Unlock()
	for i := range 7 {
		if err := w.admit(proto.Task{Trigger: "sentry", Key: fmt.Sprint("p", i)}); err == nil {
			t.Fatal("the burst gate let one in")
		}
	}
	if n := notes(w); len(n) != 0 {
		t.Fatalf("a refusal posted at once: %+v", n)
	}
	w.scan(ctx, w.cfg.Triggers[0])
	n = notes(w)
	if len(n) != 1 || n[0].Text != "⚠️ P-0、P-1、P-2、P-3、P-4 等 7 条告警未分析：告警过多，留给每日分诊" {
		t.Fatalf("burst line: %+v", n)
	}
}

// TestLinkUnrunSameIssueNewThread checks an issue whose thread tag changes between polls is
// still recognised by ref: counted on an in-flight analysis and quoted against a finished one,
// with no unrun note in either case.
func TestLinkUnrunSameIssueNewThread(t *testing.T) {
	hs := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { fmt.Fprint(w, `{"id":"x"}`) }))
	defer hs.Close()
	f := newFixture(t)
	items := filepath.Join(t.TempDir(), "items.jsonl")
	write := func(its ...item) {
		var b []byte
		for _, it := range its {
			l, _ := json.Marshal(it)
			b = append(append(b, l...), '\n')
		}
		os.WriteFile(items, b, 0o600)
	}
	f.cfg.ServerURL = hs.URL
	f.cfg.Triggers = []Trigger{{Name: "sentry", RoomID: "R1", Command: []string{"cat", items}, DedupeSec: 43200, MaxPending: 1, MaxPerMin: -1,
		Link: &Link{Branches: []string{"dedupe", "unrun"}}}}
	if err := f.cfg.checkTriggers(); err != nil {
		t.Fatal(err)
	}
	w, err := New(f.cfg)
	if err != nil {
		t.Fatal(err)
	}
	w.setIdentity(Identity{DeviceID: "d", DeviceKey: seal.NewPrivateKey().Bytes(), ServerKey: seal.NewPrivateKey().PublicKey().Bytes()})
	now := time.Date(2026, 12, 18, 19, 0, 0, 0, time.Local)
	w.now = func() time.Time { return now }
	ctx := context.Background()
	const ref = "THETA-SMART-BACKEND-232"

	// Item A is admitted and running, taking the one slot.
	fire(w, "sentry:gaaa:1", ref, "gaaa", now.Add(-time.Minute))
	if err := w.admit(proto.Task{ID: "a1", Trigger: "sentry", Key: "sentry:gaaa:1", Text: secretish}); err != nil {
		t.Fatal(err)
	}

	// Item B (same ref, new thread) is held at the burst bounds and leaves the list: counted
	// on A's in-flight run, no unrun note.
	write(item{Key: "sentry:gbbb:1", At: now, Text: secretish, Ref: ref, Thread: "gbbb", QuietSec: 1800})
	if err := w.scan(ctx, w.cfg.Triggers[0]); err != nil {
		t.Fatal(err)
	}
	write()
	if err := w.scan(ctx, w.cfg.Triggers[0]); err != nil {
		t.Fatal(err)
	}
	if n := notes(w); len(n) != 0 {
		t.Fatalf("unrun note while same ref is being analysed: %+v", n)
	}

	// A finishes and its reply carries the firing that arrived under the new thread.
	now = now.Add(4 * time.Minute) // 19:04
	w.linkAnalysed("sentry", "a1", linkSession)
	reply := w.linkFinished("sentry", "a1", "sentry:gaaa:1", "【需处理】…\n\nsession `1f85c3d6`")
	if !strings.HasSuffix(reply, " · 分析期间又触发 1 次") {
		t.Fatalf("analysis reply: %q", reply)
	}

	// Item C (same ref, third thread) becomes unrun after A's analysis was recorded and past
	// the quiet period: answered with a quote note pointing at A's session, no unrun note.
	now = now.Add(35 * time.Minute)
	write(item{Key: "sentry:gccc:1", At: now, Text: secretish, Ref: ref, Thread: "gccc", QuietSec: 1800})
	if err := w.scan(ctx, w.cfg.Triggers[0]); err != nil {
		t.Fatal(err)
	}
	write()
	if err := w.scan(ctx, w.cfg.Triggers[0]); err != nil {
		t.Fatal(err)
	}
	n := notes(w)
	if len(n) != 1 {
		t.Fatalf("notes after C left: %+v", n)
	}
	checkNote(t, n[0], "↩️ 同 THETA-SMART-BACKEND-232：见 19:04 的分析（会话 `1f85c3d6`），之后又触发 1 次")
	if n[0].Session != linkSession {
		t.Fatalf("note session %q, want %q", n[0].Session, linkSession)
	}
}

// TestLinkUnrunOncePerRef checks an unanalysed ref that becomes unrun in two consecutive polls
// is reported only once within the dedupe window.
func TestLinkUnrunOncePerRef(t *testing.T) {
	hs := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { fmt.Fprint(w, `{"id":"x"}`) }))
	defer hs.Close()
	f := newFixture(t)
	items := filepath.Join(t.TempDir(), "items.jsonl")
	write := func(its ...item) {
		var b []byte
		for _, it := range its {
			l, _ := json.Marshal(it)
			b = append(append(b, l...), '\n')
		}
		os.WriteFile(items, b, 0o600)
	}
	f.cfg.ServerURL = hs.URL
	f.cfg.Triggers = []Trigger{{Name: "sentry", RoomID: "R1", Command: []string{"cat", items}, DedupeSec: 43200, MaxPending: 1, MaxPerMin: -1,
		Link: &Link{Branches: []string{"dedupe", "unrun"}}}}
	if err := f.cfg.checkTriggers(); err != nil {
		t.Fatal(err)
	}
	w, err := New(f.cfg)
	if err != nil {
		t.Fatal(err)
	}
	w.setIdentity(Identity{DeviceID: "d", DeviceKey: seal.NewPrivateKey().Bytes(), ServerKey: seal.NewPrivateKey().PublicKey().Bytes()})
	now := time.Date(2026, 12, 18, 19, 0, 0, 0, time.Local)
	w.now = func() time.Time { return now }
	ctx := context.Background()

	// Hold the one slot with an unrelated issue so ref R cannot run.
	fire(w, "sentry:other:1", "OTHER-1", "gOther", now.Add(-time.Minute))
	if err := w.admit(proto.Task{ID: "other", Trigger: "sentry", Key: "sentry:other:1", Text: secretish}); err != nil {
		t.Fatal(err)
	}

	const ref = "THETA-SMART-BACKEND-232"
	// First unrun: held, then leaves the list -> one unrun note.
	write(item{Key: "sentry:gaaa:1", At: now, Text: secretish, Ref: ref, Thread: "gaaa", QuietSec: 1800})
	if err := w.scan(ctx, w.cfg.Triggers[0]); err != nil {
		t.Fatal(err)
	}
	write()
	if err := w.scan(ctx, w.cfg.Triggers[0]); err != nil {
		t.Fatal(err)
	}
	n := notes(w)
	if len(n) != 1 {
		t.Fatalf("after first unrun: %+v", n)
	}
	checkNote(t, n[0], "⚠️ THETA-SMART-BACKEND-232 未分析：告警过多，留给每日分诊")

	// It reappears in the next poll and leaves again: no second unrun note.
	now = now.Add(2 * time.Minute)
	write(item{Key: "sentry:gbbb:1", At: now, Text: secretish, Ref: ref, Thread: "gbbb", QuietSec: 1800})
	if err := w.scan(ctx, w.cfg.Triggers[0]); err != nil {
		t.Fatal(err)
	}
	write()
	if err := w.scan(ctx, w.cfg.Triggers[0]); err != nil {
		t.Fatal(err)
	}
	if n := notes(w); len(n) != 0 {
		t.Fatalf("second unrun note for the same ref: %+v", n)
	}
}

// TestLinkOff checks a trigger without link behaves as before: no notes, no footers, nothing
// learned; and that resolved stays silent unless it is listed.
func TestLinkOff(t *testing.T) {
	w, now := linkWorker(t, nil, nil)
	w.mu.Lock()
	w.learnLocked(&w.cfg.Triggers[0], item{Key: "k", At: *now, Ref: "A-1", Thread: "g1"})
	w.mu.Unlock()
	if len(w.linkMeta) != 0 {
		t.Fatal("learned without link")
	}
	if err := w.admit(proto.Task{ID: "a", Trigger: "sentry", Key: "k"}); err != nil {
		t.Fatal(err)
	}
	w.linkAnalysed("sentry", "a", linkSession)
	if r := w.linkFinished("sentry", "a", "k", "reply"); r != "reply" {
		t.Fatalf("reply changed: %q", r)
	}
	dedupe(t, w, "k")
	if n := notes(w); len(n) != 0 || len(w.links) != 0 {
		t.Fatalf("notes without link: %+v %+v", n, w.links)
	}

	w, now = linkWorker(t, &Link{Branches: []string{"dedupe"}}, nil)
	fire(w, "k", "A-1", "g1", *now)
	analyse(t, w, "a", "k")
	fire(w, "sentry:resolved:1", "A-1", "g1", now.Add(time.Hour))
	w.notTriaged("sentry", "sentry:resolved:1", linkResolved, "skipped", "", secretish)
	if n := notes(w); len(n) != 0 {
		t.Fatalf("resolved noted while off: %+v", n)
	}
	// Refs and threads that do not look like ids are not learned.
	for _, bad := range []item{{Key: "x", Ref: "a b", Thread: "g"}, {Key: "y", Ref: "A-1", Thread: "g 1"}, {Key: "z", Ref: "A-1"}} {
		w.mu.Lock()
		w.learnLocked(&w.cfg.Triggers[0], bad)
		w.mu.Unlock()
		if _, ok := w.linkMeta["sentry/"+bad.Key]; ok {
			t.Fatalf("learned %+v", bad)
		}
	}
}

// TestLinkNoteComesBack checks what the worker posts for a note the server hands back.
func TestLinkNoteComesBack(t *testing.T) {
	w, now := linkWorker(t, &Link{Branches: []string{"dedupe"}}, nil)
	key := linkKey(linkSession, *now)
	if s, ok := linkKeySession(key); !ok || s != linkSession {
		t.Fatalf("key %q → %q %v", key, s, ok)
	}
	if got := w.acceptNote(proto.Task{ID: "t1", RoomID: "R1", Trigger: linkTrigger, Key: key, Text: "↩️ note"}); got != "↩️ note" || w.sessionOf["t1"] != linkSession {
		t.Fatalf("accepted %q, session %q", got, w.sessionOf["t1"])
	}
	if got := w.acceptNote(proto.Task{ID: "t2", RoomID: "R1", Trigger: linkTrigger, Key: linkKey("", *now), Text: "⚠️ unrun"}); got != "⚠️ unrun" || w.sessionOf["t2"] != "" {
		t.Fatalf("unrun note: %q", got)
	}
	for _, bad := range []proto.Task{
		{ID: "t3", RoomID: "R9", Key: key, Text: "elsewhere"},
		{ID: "t4", RoomID: "R1", Key: "link/x y/1", Text: "bad session"},
		{ID: "t5", RoomID: "R1", Key: "sentry:1", Text: "not a note key"},
	} {
		if got := w.acceptNote(bad); got != "" {
			t.Fatalf("%+v posted %q", bad, got)
		}
	}
	// The default sender submits it under the link trigger, to the note's room.
	var got proto.TriggerRequest
	hs := httptest.NewServer(http.HandlerFunc(func(rw http.ResponseWriter, r *http.Request) {
		json.NewDecoder(r.Body).Decode(&got)
		fmt.Fprint(rw, `{"id":"x"}`)
	}))
	defer hs.Close()
	w.client = NewClient(hs.URL)
	dev, srv := seal.NewPrivateKey(), seal.NewPrivateKey()
	w.setIdentity(Identity{DeviceID: "d", DeviceKey: dev.Bytes(), ServerKey: srv.PublicKey().Bytes()})
	if err := w.notes(context.Background(), linkNote{Trigger: "sentry", Room: "R1", Session: linkSession, Text: "↩️ note"}); err != nil {
		t.Fatal(err)
	}
	plain, err := seal.Open(srv, dev.PublicKey(), proto.TriggerContext("d", "R1"), got.Sealed)
	if err != nil {
		t.Fatal(err)
	}
	var body proto.TriggerBody
	json.Unmarshal(plain, &body)
	if got.RoomID != "R1" || body.Trigger != linkTrigger || body.Text != "↩️ note" || !strings.HasPrefix(body.Key, "link/"+linkSession+"/") {
		t.Fatalf("submitted %+v %+v", got, body)
	}
}

// TestDedupeIsDigested checks a dedupe refusal now reaches the digest.
func TestDedupeIsDigested(t *testing.T) {
	w, _ := linkWorker(t, nil, nil)
	w.cfg.Digest = &Digest{RoomID: "R2"}
	if err := w.admit(proto.Task{ID: "a", Trigger: "sentry", Key: "k"}); err != nil {
		t.Fatal(err)
	}
	dedupe(t, w, "k")
	if len(w.supp.Items) != 1 || w.supp.Items[0].Why != whyDedupe {
		t.Fatalf("digest: %+v", w.supp.Items)
	}
}
