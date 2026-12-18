package worker

import (
	"context"
	"encoding/json"
	"fmt"
	"math"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"agentlink/internal/proto"
	"agentlink/internal/seal"
)

func fp(v float64) *float64 { return &v }

// monitorFields is a backend monitor's brief as the poll hands it over.
func monitorFields() *briefFields {
	return &briefFields{
		Kind: "monitor", Project: "theta-smart-backend",
		Name:  "[Availability] MIZAR remote pool unavailable (mizar.remote_pool.unavailable)",
		Value: fp(1), Aggregate: "count()", WindowSec: 900, Op: "gt", Critical: fp(20), Warning: fp(0),
		Envs: []string{"PROD", "gray"}, Marker: "mizar.remote_pool.unavailable", Runbook: "backend-mizar-remote-pool",
		FirstSeen: time.Date(2026, 12, 10, 9, 0, 0, 0, time.Local), Ledger: "watch", Jira: "TH-2998",
	}
}

func briefWorker(t *testing.T, b *Brief, l *Link) (*Worker, *time.Time) {
	t.Helper()
	return linkWorker(t, l, func(tr *Trigger) {
		if b != nil {
			tr.Brief = b
		}
	})
}

// firing is one fresh monitor firing as scan hands it to briefLocked.
func firing(w *Worker, key, ref, thread string, at time.Time, f *briefFields) {
	w.mu.Lock()
	defer w.mu.Unlock()
	it := item{Key: key, At: at, Text: secretish, Ref: ref, Thread: thread, QuietSec: 1800, Brief: f}
	w.learnLocked(&w.cfg.Triggers[0], it)
	w.briefLocked(&w.cfg.Triggers[0], it)
}

func briefs(w *Worker) []briefJob {
	var out []briefJob
	for {
		select {
		case j := <-w.briefQ:
			out = append(out, j)
		default:
			return out
		}
	}
}

func TestBriefConfig(t *testing.T) {
	f := newFixture(t)
	for _, tc := range []struct {
		tr   Trigger
		want string
	}{
		{Trigger{Name: "a", Brief: &Brief{Projects: []string{"p"}}}, "brief needs room_id"},
		{Trigger{Name: "a", RoomID: "R1", Brief: &Brief{}}, "brief.projects is empty"},
		{Trigger{Name: "a", RoomID: "R1", Brief: &Brief{Projects: []string{"a b"}}}, "is not a project slug"},
		{Trigger{Name: "a", RoomID: "R1", Brief: &Brief{Projects: []string{"p"}, WindowSec: -1}}, "may not be negative"},
		{Trigger{Name: briefTrigger}, "briefs' name"},
	} {
		c := f.cfg
		c.Triggers = []Trigger{tc.tr}
		if err := c.checkTriggers(); err == nil || !strings.Contains(err.Error(), tc.want) {
			t.Errorf("%+v: err = %v, want %q", tc.tr, err, tc.want)
		}
	}
	c := f.cfg
	c.Triggers = []Trigger{{Name: "a", RoomID: "R1", Brief: &Brief{Projects: []string{"theta-smart-backend"}}}}
	if err := c.checkTriggers(); err != nil {
		t.Fatal(err)
	}
	if b := c.Triggers[0].Brief; b.Live || b.WindowSec != 14400 || b.MinDelaySec != 30 || b.MaxPerMin != 3 {
		t.Fatalf("defaults: %+v (a brief must default to dry run)", b)
	}
	if !c.briefed() {
		t.Fatal("briefed() missed the trigger")
	}
	var parsed Trigger
	if err := json.Unmarshal([]byte(`{"name":"sentry","brief":{"live":true,"projects":["theta-smart-backend"],"window_sec":7200}}`), &parsed); err != nil || !parsed.Brief.Live || parsed.Brief.WindowSec != 7200 {
		t.Fatalf("json: %+v %v", parsed.Brief, err)
	}
}

func TestBriefText(t *testing.T) {
	now := time.Date(2026, 12, 18, 19, 0, 0, 0, time.Local)
	got := briefText(*monitorFields(), "THETA-SMART-BACKEND-226", nil, "", now)
	want := strings.Join([]string{
		"【速览】指标告警 · [Availability] MIZAR remote pool unavailable (mizar.remote_pool.unavailable)",
		"- 触发：15 分钟 count() = 1 → 警告（> 0 警告，> 20 严重）",
		"- 范围 PROD / GRAY（查询条件） · marker `mizar.remote_pool.unavailable` · THETA-SMART-BACKEND-226 · 首次 12-10",
		"- 台账：观察中 · TH-2998 · 处置：sentry-alerts.md#backend-mizar-remote-pool",
		"（脚本整理的告警字段，不是分析结论）",
	}, "\n")
	if got != want {
		t.Fatalf("got\n%s\nwant\n%s", got, want)
	}
	f := monitorFields()
	f.Value = fp(25)
	last := &linkRec{PostedAt: now.Add(-30 * time.Hour), Session: linkSession}
	got = briefText(*f, "THETA-SMART-BACKEND-226", last, linkSession, now)
	if !strings.Contains(got, "= 25 → 严重") || !strings.Contains(got, "- 上次分析：12-17 13:00（会话 `1f85c3d6`）") {
		t.Fatalf("critical / last analysis:\n%s", got)
	}
}

// TestBriefTextShapes feeds fields that do not have their shape: each is left out, and
// nothing outside the whitelist reaches the text.
func TestBriefTextShapes(t *testing.T) {
	now := time.Date(2026, 12, 18, 19, 0, 0, 0, time.Local)
	f := briefFields{
		Kind: "monitor", Project: "theta-smart-backend",
		Name:  "<@all> line1\nline2 `x` [[silent]] " + strings.Repeat("长", 200),
		Value: fp(math.NaN()), Aggregate: "count() OR 1=1", Op: "gt", Critical: fp(20),
		Envs:   []string{"prod", "a b", "user=Alice", "PROD"},
		Marker: "patient Alice", Runbook: "../../etc/passwd", Ledger: "patient=Alice", Jira: "TH-1; rm",
	}
	got := briefText(f, "", nil, "", now)
	for _, bad := range []string{"<@", "[[", "]]", "`x`", "\nline2", "NaN", "1=1", "Alice", "a b", "passwd", "rm", "触发"} {
		if strings.Contains(got, bad) {
			t.Fatalf("%q leaked into\n%s", bad, got)
		}
	}
	first := strings.SplitN(got, "\n", 2)[0]
	if !strings.HasPrefix(first, "【速览】指标告警 · line1 line2 x ") || !strings.HasSuffix(first, "…") || len([]rune(first)) > len([]rune("【速览】指标告警 · "))+briefNameMax+1 {
		t.Fatalf("name line: %q", first)
	}
	if !strings.Contains(got, "- 范围 PROD（查询条件）") {
		t.Fatalf("envs: %s", got)
	}
	if got := briefText(briefFields{Kind: "monitor"}, "", nil, "", now); got != "【速览】指标告警 · （未命名 monitor）\n（脚本整理的告警字段，不是分析结论）" {
		t.Fatalf("empty fields: %q", got)
	}
}

// TestBriefFollowsTheSource: one brief per firing, none within the window by the source's
// clock, a quiet_sec longer than the window stretches it, and only monitor items of the
// listed projects are briefed.
func TestBriefFollowsTheSource(t *testing.T) {
	w, now := briefWorker(t, &Brief{Projects: []string{"theta-smart-backend"}}, nil)
	t0 := now.Add(-time.Minute)
	firing(w, "sentry:226", "THETA-SMART-BACKEND-226", "g1", t0, monitorFields())
	firing(w, "sentry:226", "THETA-SMART-BACKEND-226", "g1", t0, monitorFields()) // the same firing, seen again
	j := briefs(w)
	if len(j) != 1 || j[0].Live || j[0].Room != "R1" || !j[0].Due.Equal(t0.Add(30*time.Second)) || j[0].Session != "" {
		t.Fatalf("first firing: %+v", j)
	}
	if strings.Contains(j[0].Text, "SECRET") {
		t.Fatal("item text in a brief")
	}
	firing(w, "sentry:226", "THETA-SMART-BACKEND-226", "g1", t0.Add(3*time.Hour), monitorFields())
	if j := briefs(w); len(j) != 0 {
		t.Fatalf("within 4 h: %+v", j)
	}
	firing(w, "sentry:226", "THETA-SMART-BACKEND-226", "g1", t0.Add(4*time.Hour), monitorFields())
	if j := briefs(w); len(j) != 1 {
		t.Fatalf("after 4 h: %+v", j)
	}
	// A source quieter than the window stretches it.
	w.mu.Lock()
	it := item{Key: "sentry:9", At: t0, Thread: "g9", QuietSec: 6 * 3600, Brief: monitorFields()}
	w.briefLocked(&w.cfg.Triggers[0], it)
	it.At = t0.Add(5 * time.Hour)
	w.briefLocked(&w.cfg.Triggers[0], it)
	w.mu.Unlock()
	if j := briefs(w); len(j) != 1 {
		t.Fatalf("quiet_sec 6 h: %+v", j)
	}
	// Not briefed: another project (no card in the room), another kind, a skipped item, no fields.
	other := monitorFields()
	other.Project = "theta-wellness-ios"
	errs := monitorFields()
	errs.Kind = "error"
	firing(w, "sentry:ios", "THETA-WELLNESS-IOS-1", "gi", t0, other)
	firing(w, "sentry:err", "THETA-SMART-BACKEND-1", "ge", t0, errs)
	firing(w, "sentry:none", "THETA-SMART-BACKEND-2", "gn", t0, nil)
	w.mu.Lock()
	w.briefLocked(&w.cfg.Triggers[0], item{Key: "sentry:resolved:3", At: t0, Thread: "gr", Skip: "resolved", Brief: monitorFields()})
	w.mu.Unlock()
	if j := briefs(w); len(j) != 0 {
		t.Fatalf("briefed what it must not: %+v", j)
	}
	// Off: nothing at all.
	w, _ = briefWorker(t, nil, nil)
	firing(w, "sentry:226", "THETA-SMART-BACKEND-226", "g1", t0, monitorFields())
	if j := briefs(w); len(j) != 0 {
		t.Fatalf("brief while off: %+v", j)
	}
}

func TestBriefBurst(t *testing.T) {
	w, now := briefWorker(t, &Brief{Projects: []string{"theta-smart-backend"}}, nil)
	for i := range 5 {
		firing(w, fmt.Sprintf("sentry:%d", i), "THETA-SMART-BACKEND-1", fmt.Sprintf("g%d", i), now.Add(-time.Minute), monitorFields())
	}
	if j := briefs(w); len(j) != 3 {
		t.Fatalf("max_per_min 3: %d briefs", len(j))
	}
	// A dropped one was not marked, so its next firing a minute later is briefed.
	*now = now.Add(61 * time.Second)
	firing(w, "sentry:4", "THETA-SMART-BACKEND-1", "g4", now.Add(-time.Second), monitorFields())
	if j := briefs(w); len(j) != 1 {
		t.Fatalf("after the minute: %d briefs", len(j))
	}
}

// TestBriefAndLink: one quick line per firing. A firing Link will point at an analysis gets no
// brief; one it would not gets a brief naming the last analysis; and a live brief stands in
// for Link's silent and unrun lines.
func TestBriefAndLink(t *testing.T) {
	l := &Link{Branches: []string{"dedupe", "silent", "unrun"}}
	w, now := briefWorker(t, &Brief{Live: true, Projects: []string{"theta-smart-backend"}}, l)
	ref := "THETA-SMART-BACKEND-226"
	t0 := now.Add(-time.Hour)
	fire(w, "sentry:226", ref, "g1", t0)
	analyse(t, w, "a1", "sentry:226")
	briefs(w)
	// Within dedupe_sec of the run: Link quotes the analysis, so no brief.
	*now = now.Add(5 * time.Hour)
	firing(w, "sentry:226", ref, "g1", now.Add(-time.Minute), monitorFields())
	if j := briefs(w); len(j) != 0 {
		t.Fatalf("brief beside a link note: %+v", j)
	}
	// While a run of the thread is in flight: the analysis is coming, no brief.
	w.mu.Lock()
	w.linkRun["sentry/g2"] = &linkRun{task: "x", since: *now}
	w.mu.Unlock()
	firing(w, "sentry:227", "THETA-SMART-BACKEND-227", "g2", now.Add(-time.Minute), monitorFields())
	if j := briefs(w); len(j) != 0 {
		t.Fatalf("brief while analysed: %+v", j)
	}
	// Past dedupe_sec (12 h) but within a week: briefed, pointing at the last analysis.
	*now = now.Add(10 * time.Hour)
	firing(w, "sentry:226", ref, "g1", now.Add(-time.Minute), monitorFields())
	j := briefs(w)
	if len(j) != 1 || j[0].Session != linkSession || !strings.Contains(j[0].Text, "上次分析") || !j[0].Live {
		t.Fatalf("brief after dedupe: %+v", j)
	}
	// The run of that firing ends silent: the brief stands for it, no link note, fires counted.
	before := w.links["sentry/g1"].Fires
	if err := w.admit(proto.Task{ID: "a2", Trigger: "sentry", Key: "sentry:226", Text: secretish}); err != nil {
		t.Fatal(err)
	}
	w.notTriaged("sentry", "sentry:226", linkSilent, "silent", "", secretish)
	if n := notes(w); len(n) != 0 || w.links["sentry/g1"].Fires != before+1 {
		t.Fatalf("silent beside a brief: %+v, fires %d", n, w.links["sentry/g1"].Fires)
	}
	// An unrun firing that got a brief is not listed again in an unrun line.
	firing(w, "sentry:300", "THETA-SMART-BACKEND-300", "g3", now.Add(-time.Minute), monitorFields())
	briefs(w)
	w.notTriaged("sentry", "sentry:300", linkUnrun, whyBurst, unrunBurst, secretish)
	w.mu.Lock()
	w.flushUnrunLocked(&w.cfg.Triggers[0])
	w.mu.Unlock()
	if n := notes(w); len(n) != 0 {
		t.Fatalf("unrun line beside a brief: %+v", n)
	}

	// In a dry run nothing was posted, so Link's lines stay as they were.
	w, now = briefWorker(t, &Brief{Projects: []string{"theta-smart-backend"}}, l)
	firing(w, "sentry:300", "THETA-SMART-BACKEND-300", "g3", now.Add(-time.Minute), monitorFields())
	if j := briefs(w); len(j) != 1 || j[0].Live {
		t.Fatalf("dry-run brief: %+v", j)
	}
	w.notTriaged("sentry", "sentry:300", linkUnrun, whyBurst, unrunBurst, secretish)
	w.mu.Lock()
	w.flushUnrunLocked(&w.cfg.Triggers[0])
	w.mu.Unlock()
	if n := notes(w); len(n) != 1 || !strings.Contains(n[0].Text, "THETA-SMART-BACKEND-300 未分析") {
		t.Fatalf("dry run must leave the unrun line: %+v", n)
	}
}

// TestBriefComesBack checks what the worker posts for a brief the server hands back, and that
// a brief of no session leaves the room's last post (R1) alone.
func TestBriefComesBack(t *testing.T) {
	w, now := briefWorker(t, &Brief{Live: true, Projects: []string{"theta-smart-backend"}}, nil)
	key := noteKey(briefTrigger, linkSession, *now)
	if got := w.acceptBrief(proto.Task{ID: "t1", RoomID: "R1", Trigger: briefTrigger, Key: key, Text: "【速览】x"}); got != "【速览】x" || w.sessionOf["t1"] != linkSession {
		t.Fatalf("accepted %q, session %q", got, w.sessionOf["t1"])
	}
	for _, bad := range []proto.Task{
		{ID: "t2", RoomID: "R9", Key: key, Text: "elsewhere"},
		{ID: "t3", RoomID: "R1", Key: linkKey(linkSession, *now), Text: "a link key"},
		{ID: "t4", RoomID: "R1", Key: "brief/x y/1", Text: "bad session"},
	} {
		if got := w.acceptBrief(bad); got != "" {
			t.Fatalf("%+v posted %q", bad, got)
		}
	}
	dry, _ := briefWorker(t, &Brief{Projects: []string{"theta-smart-backend"}}, nil)
	if got := dry.acceptBrief(proto.Task{ID: "t5", RoomID: "R1", Key: key, Text: "dry"}); got != "" {
		t.Fatalf("a dry-run room posted %q", got)
	}

	// post: the room's last post stays the analysis's when a brief of no session goes out.
	hs := httptest.NewServer(http.HandlerFunc(func(rw http.ResponseWriter, r *http.Request) { fmt.Fprint(rw, `{}`) }))
	defer hs.Close()
	w.client = NewClient(hs.URL)
	dev, srv := seal.NewPrivateKey(), seal.NewPrivateKey()
	w.setIdentity(Identity{DeviceID: "d", DeviceKey: dev.Bytes(), ServerKey: srv.PublicKey().Bytes()})
	w.mu.Lock()
	w.roomLocked("R1").LastPost = &LastPost{Session: linkSession, At: now.Add(-time.Minute)}
	w.mu.Unlock()
	w.post(proto.Task{ID: "b1", RoomID: "R1", Trigger: briefTrigger, Key: noteKey(briefTrigger, "", *now)}, "【速览】no session")
	if lp := w.state["R1"].LastPost; lp == nil || lp.Session != linkSession {
		t.Fatalf("a brief of no session moved the last post: %+v", lp)
	}
	w.sessionOf["b2"] = linkSession
	*now = now.Add(time.Minute)
	w.post(proto.Task{ID: "b2", RoomID: "R1", Trigger: briefTrigger}, "【速览】with session")
	if lp := w.state["R1"].LastPost; lp == nil || lp.Session != linkSession || !lp.At.Equal(*now) {
		t.Fatalf("a brief of a session is a last post: %+v", lp)
	}
}

// TestBriefSend: a dry run only logs; a live brief is submitted under the brief trigger with
// its session in the key; the loop waits for the due time.
func TestBriefSend(t *testing.T) {
	var mu sync.Mutex
	var got []proto.TriggerRequest
	hs := httptest.NewServer(http.HandlerFunc(func(rw http.ResponseWriter, r *http.Request) {
		var req proto.TriggerRequest
		json.NewDecoder(r.Body).Decode(&req)
		mu.Lock()
		got = append(got, req)
		mu.Unlock()
		fmt.Fprint(rw, `{"id":"x"}`)
	}))
	defer hs.Close()
	w, now := briefWorker(t, &Brief{Live: true, Projects: []string{"theta-smart-backend"}}, nil)
	w.client = NewClient(hs.URL)
	dev, srv := seal.NewPrivateKey(), seal.NewPrivateKey()
	w.setIdentity(Identity{DeviceID: "d", DeviceKey: dev.Bytes(), ServerKey: srv.PublicKey().Bytes()})

	w.sendBrief(context.Background(), briefJob{Trigger: "sentry", Room: "R1", Text: "dry", Live: false})
	if len(got) != 0 {
		t.Fatal("a dry run was submitted")
	}
	w.sendBrief(context.Background(), briefJob{Trigger: "sentry", Room: "R1", Session: linkSession, Text: "【速览】live", Live: true})
	if len(got) != 1 {
		t.Fatalf("live: %d submitted", len(got))
	}
	plain, err := seal.Open(srv, dev.PublicKey(), proto.TriggerContext("d", "R1"), got[0].Sealed)
	if err != nil {
		t.Fatal(err)
	}
	var body proto.TriggerBody
	json.Unmarshal(plain, &body)
	if body.Trigger != briefTrigger || body.Text != "【速览】live" || !strings.HasPrefix(body.Key, "brief/"+linkSession+"/") {
		t.Fatalf("submitted %+v", body)
	}
	runs, _ := os.ReadFile(w.runLogPath())
	if !strings.Contains(string(runs), `"event":"brief"`) || !strings.Contains(string(runs), `"dry_run":true`) || strings.Contains(string(runs), "live") {
		t.Fatalf("runs.jsonl: %s", runs)
	}

	// The loop holds a brief until its due time.
	w.now = time.Now
	ctx, cancel := context.WithCancel(context.Background())
	w.wg.Add(1)
	go w.briefLoop(ctx)
	start := time.Now()
	w.briefQ <- briefJob{Trigger: "sentry", Room: "R1", Text: "【速览】due", Live: true, Due: start.Add(300 * time.Millisecond)}
	deadline := time.After(5 * time.Second)
	for {
		mu.Lock()
		n := len(got)
		mu.Unlock()
		if n == 2 {
			break
		}
		select {
		case <-deadline:
			t.Fatal("the loop never sent the brief")
		case <-time.After(20 * time.Millisecond):
		}
	}
	if time.Since(start) < 300*time.Millisecond {
		t.Fatal("sent before its due time")
	}
	cancel()
	w.wg.Wait()
	_ = now
}

// TestScanBriefs runs a poll through scan: a fresh firing is briefed even when the trigger is
// at its bounds and holds the item, and a firing seen before is not briefed again.
func TestScanBriefs(t *testing.T) {
	hs := httptest.NewServer(http.HandlerFunc(func(rw http.ResponseWriter, r *http.Request) { fmt.Fprint(rw, `{"id":"x"}`) }))
	defer hs.Close()
	f := newFixture(t)
	items := filepath.Join(t.TempDir(), "items.jsonl")
	at := time.Now().Add(-time.Minute).UTC().Truncate(time.Second)
	var b []byte
	for _, k := range []string{"a", "b"} {
		l, _ := json.Marshal(item{Key: "sentry:" + k, At: at, Text: "triage " + k, Ref: "THETA-SMART-BACKEND-" + strings.ToUpper(k), Thread: "g" + k, Brief: monitorFields()})
		b = append(append(b, l...), '\n')
	}
	os.WriteFile(items, b, 0o600)
	f.cfg.ServerURL = hs.URL
	f.cfg.Triggers = []Trigger{{Name: "sentry", RoomID: "R1", Command: []string{"cat", items}, MaxPending: 1, MaxPerMin: -1,
		Brief: &Brief{Projects: []string{"theta-smart-backend"}}}}
	if err := f.cfg.checkTriggers(); err != nil {
		t.Fatal(err)
	}
	w, err := New(f.cfg)
	if err != nil {
		t.Fatal(err)
	}
	dev, srv := seal.NewPrivateKey(), seal.NewPrivateKey()
	w.setIdentity(Identity{DeviceID: "d", DeviceKey: dev.Bytes(), ServerKey: srv.PublicKey().Bytes()})
	if err := w.scan(context.Background(), w.cfg.Triggers[0]); err != nil {
		t.Fatal(err)
	}
	j := briefs(w)
	if len(j) != 2 || j[0].Ref != "THETA-SMART-BACKEND-A" || j[1].Ref != "THETA-SMART-BACKEND-B" {
		t.Fatalf("briefs: %+v", j)
	}
	if _, held := w.tgWait["sentry"]["sentry:b"]; !held {
		t.Fatalf("b should be held at the bounds: %+v", w.tgWait)
	}
	// The next poll lists both again (b is queued now): neither is briefed a second time.
	if err := w.scan(context.Background(), w.cfg.Triggers[0]); err != nil {
		t.Fatal(err)
	}
	if j := briefs(w); len(j) != 0 {
		t.Fatalf("briefed again: %+v", j)
	}
}
