// Package worker pulls tasks for this device from agentlink-server, runs them with the
// room's harness (the Claude Agent SDK, or mirasim) in its workdir and session, and sends
// the result back.
//
// Tasks and results travel sealed between this device's and the server's X25519 keys;
// local state (identity, keys, rooms, session history) is kept encrypted in SQLite.
package worker

import (
	"cmp"
	"context"
	"crypto/ecdh"
	"encoding/json"
	"errors"
	"fmt"
	"log"
	"maps"
	"net/http"
	"net/url"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"
	"unicode/utf8"

	"agentlink/internal/proto"
	"agentlink/internal/seal"
	"agentlink/internal/tanka"
)

const (
	maxSessions   = 50 // remembered per room: alerts open sessions often, and people come back to them
	listSessions  = 15 // shown by `sessions`
	otherSessions = 5  // listed for a hand-off, see handoff.go
	queueSize     = 16 // waiting tasks per queue
)

// silentMarker as the whole of a triggered task's reply posts nothing. A trigger whose run
// finds nothing worth saying answers with it, so routine alarms do not fill the room; an
// error, a timeout or a denied tool call still posts.
const silentMarker = "[[silent]]"

type Session struct {
	ID       string    `json:"id"`
	Workdir  string    `json:"workdir"`
	Title    string    `json:"title"` // start of the first prompt
	LastUsed time.Time `json:"last_used"`
	Harness  string    `json:"harness,omitempty"` // empty: legacyHarness
	Trigger  string    `json:"trigger,omitempty"` // the trigger that started it, if one did
	Reply    string    `json:"reply,omitempty"`   // first line of its last reply, see replyLine
}

// RoomState is what a room has selected on this device.
type RoomState struct {
	Workdir   string    `json:"workdir"`
	Harness   string    `json:"harness,omitempty"`    // empty: the config's default
	SessionID string    `json:"session_id,omitempty"` // continued by default; empty = next prompt starts one
	Sessions  []Session `json:"sessions,omitempty"`   // most recent first
	LastPost  *LastPost `json:"last_post,omitempty"`  // the worker's last post to the room
}

// LastPost is when the worker last posted to a room, and the session the post came from ("" for
// a post no session made, such as a digest). A prompt that names no session and quotes nothing
// goes to that session for a while after it (see inferRoute).
type LastPost struct {
	Session string    `json:"session,omitempty"`
	At      time.Time `json:"at"`
}

// Identity is this device's registration with one server.
type Identity struct {
	ServerURL   string `json:"server_url"`
	Bot         string `json:"bot"`
	DeviceID    string `json:"device_id"`
	DeviceToken string `json:"device_token"`
	DeviceKey   []byte `json:"device_key"` // X25519 private key
	ServerKey   []byte `json:"server_key"` // pinned at registration
}

type running struct {
	room, session string
	since         time.Time
	prompt        string
}

// queue holds tasks that run one after another: a room's own commands and prompts on its
// current session, one addressed session, or one triggered task. Different queues run side
// by side, up to max_concurrency.
type queue struct {
	room  string
	tasks []proto.Task // the head is running
}

type sessionLock struct {
	mu      sync.Mutex
	holders int // running or waiting
}

type Worker struct {
	cfg     Config
	client  *Client
	runners map[string]Runner // by harness name
	store   *store
	sem     chan struct{} // every run
	tSem    chan struct{} // triggered runs only: one lane fewer, so a burst cannot take the last one
	now     func() time.Time
	wg      sync.WaitGroup
	files   *http.Client        // downloads attachments
	fileOK  func(*url.URL) bool // which attachment links may be downloaded

	mu        sync.Mutex
	id        Identity
	key       *ecdh.PrivateKey
	serverKey *ecdh.PublicKey
	state     map[string]*RoomState // by room_id
	queues    map[string]*queue     // by queueKey
	running   map[string]running    // by task id
	locks     map[string]*sessionLock
	marks     map[string]time.Time   // trigger dedupe: "seen/<trigger>/<key>" and "ran/<trigger>/<key>"
	limits    map[string]Limit       // by harness: the usage limit it last hit, until a run on it finishes without one
	pending   map[string]*pendingRun // the recovery ledger, by pendingKey
	authDown  map[string]bool        // by harness: a retried run on it could not sign in and the room was told, until a run on it finishes
	sessionOf map[string]string      // by task id: the session its last run left, sent with its result
	claudeDir string                 // Claude Code's config directory, where it keeps session titles

	// What this worker checked itself when tanka_verify is set; see tanka_verify.go.
	tankaSecret   []byte
	tankaSeen     map[string]time.Time // Tanka event id → when to forget it
	triggerLedger map[string]time.Time // trigger submissions not yet matched by their task
	tankaFailed   int                  // tasks whose Tanka event or trigger ledger did not check out
	tankaRejected int                  // of those, tasks dropped because tanka_verify is "require"

	// A trigger's burst budget, kept in memory: what it has admitted and not yet answered,
	// what it admitted in the last minute, and what it dropped since it last said anything.
	tgLoad map[string]int
	tgRuns map[string][]time.Time
	tgDrop map[string]int
	tgWait map[string]map[string]string // items scan holds back while the trigger is at its bounds: key → text
	supp   suppressedLog                // trigger items not triaged since the last digest

	// Link notes (see link.go): what scan learned about items, each thread's last analysis
	// (kept in the store), threads being analysed, analyses format let through, unrun items
	// waiting for the end of the poll, refs already reported as unrun, notes waiting to be
	// posted, and how they are posted.
	linkMeta       map[string]linkMeta
	links          map[string]*linkRec
	linkRun        map[string]*linkRun
	linkDone       map[string]string
	linkUnrun      map[string][]unrunItem
	linkUnrunNoted map[string]time.Time
	linkQ          chan linkNote
	notes          noteSender

	// Briefs (see brief.go): those waiting for their time, what each trigger sent in the last
	// minute, and the firings a live brief went out for.
	briefQ    chan briefJob
	briefRuns map[string][]time.Time
	briefedAt map[string]time.Time

	runLogMu sync.Mutex
}

func New(cfg Config) (*Worker, error) {
	st, err := openStore(cfg.StateDir)
	if err != nil {
		return nil, err
	}
	w := &Worker{
		cfg:       cfg,
		client:    NewClient(cfg.ServerURL),
		runners:   map[string]Runner{},
		store:     st,
		sem:       make(chan struct{}, cfg.MaxConcurrency),
		tSem:      make(chan struct{}, triggerLane(cfg.MaxConcurrency)),
		now:       time.Now,
		queues:    map[string]*queue{},
		running:   map[string]running{},
		locks:     map[string]*sessionLock{},
		marks:     map[string]time.Time{},
		limits:    map[string]Limit{},
		pending:   map[string]*pendingRun{},
		authDown:  map[string]bool{},
		sessionOf: map[string]string{},
		tgLoad:    map[string]int{},
		tgRuns:    map[string][]time.Time{},
		tgDrop:    map[string]int{},
		tgWait:    map[string]map[string]string{},
		claudeDir: claudeConfigDir(),
		files:     attachmentClient,
		fileOK:    tankaFile,

		tankaSeen:     map[string]time.Time{},
		triggerLedger: map[string]time.Time{},

		linkMeta:       map[string]linkMeta{},
		links:          map[string]*linkRec{},
		linkRun:        map[string]*linkRun{},
		linkDone:       map[string]string{},
		linkUnrun:      map[string][]unrunItem{},
		linkUnrunNoted: map[string]time.Time{},
		linkQ:          make(chan linkNote, 32),

		briefQ:    make(chan briefJob, 32),
		briefRuns: map[string][]time.Time{},
		briefedAt: map[string]time.Time{},
	}
	w.notes = w.sendNoteText
	for name, h := range cfg.Harnesses {
		w.runners[name] = h.runner(cfg.timeout(), cfg.stall())
	}
	if w.state, err = st.rooms(); err != nil {
		return nil, err
	}
	if _, err := st.get("marks", &w.marks); err != nil {
		return nil, err
	}
	if _, err := st.get("limits", &w.limits); err != nil {
		return nil, err
	}
	if _, err := st.get("pending", &w.pending); err != nil {
		return nil, err
	}
	if _, err := st.get("suppressed", &w.supp); err != nil {
		return nil, err
	}
	if _, err := st.get("links", &w.links); err != nil {
		return nil, err
	}
	if _, err := st.get(secretKeyTanka, &w.tankaSecret); err != nil {
		return nil, err
	}
	if _, err := st.get("tanka_seen", &w.tankaSeen); err != nil {
		return nil, err
	}
	if _, err := st.get("trigger_ledger", &w.triggerLedger); err != nil {
		return nil, err
	}
	if w.cfg.TankaVerify != "" && len(w.tankaSecret) == 0 {
		return nil, fmt.Errorf("tanka_verify is %q but no Tanka signing secret is stored: run `agentlink-worker set-secret tanka` and give it the app's signing secret on stdin, or set tanka_verify to \"\"", w.cfg.TankaVerify)
	}
	if err := pruneRunLog(w.runLogPath(), w.now()); err != nil {
		log.Printf("run log: %v", err)
	}
	var id Identity
	if _, err := st.get("identity", &id); err != nil {
		return nil, err
	}
	if id.DeviceToken != "" {
		if err := w.setIdentity(id); err != nil {
			return nil, err
		}
	}
	return w, nil
}

func (w *Worker) setIdentity(id Identity) error {
	key, err := seal.ParsePrivateKey(id.DeviceKey)
	if err != nil {
		return fmt.Errorf("device key: %w", err)
	}
	serverKey, err := seal.ParsePublicKey(id.ServerKey)
	if err != nil {
		return fmt.Errorf("server key: %w", err)
	}
	w.id, w.key, w.serverKey = id, key, serverKey
	w.client.Token = id.DeviceToken
	return nil
}

func (w *Worker) DeviceID() string { return w.id.DeviceID }

// Register gets a device id and token from the server unless this device already has one
// for that server and bot. Each registration makes a new key pair.
func (w *Worker) Register(ctx context.Context) error {
	if w.id.DeviceToken != "" && w.id.ServerURL == w.client.BaseURL && (w.cfg.Bot == "" || w.cfg.Bot == w.id.Bot) {
		return nil
	}
	if w.cfg.EnrollToken == "" {
		return errors.New("not registered with " + w.client.BaseURL + " yet: set enroll_token (or AGENTLINK_ENROLL_TOKEN) for the first start")
	}
	key := seal.NewPrivateKey()
	reg, err := w.client.Register(ctx, w.cfg.EnrollToken, proto.RegisterRequest{Name: w.cfg.Name, Bot: w.cfg.Bot, PublicKey: key.PublicKey().Bytes()})
	if err != nil {
		return fmt.Errorf("register: %w", err)
	}
	id := Identity{ServerURL: w.client.BaseURL, Bot: reg.Bot, DeviceID: reg.DeviceID, DeviceToken: reg.DeviceToken, DeviceKey: key.Bytes(), ServerKey: reg.ServerKey}
	if err := w.setIdentity(id); err != nil {
		return err
	}
	return w.store.put("identity", id)
}

// Run polls for tasks until ctx ends, then waits for running tasks to report back.
func (w *Worker) Run(ctx context.Context) error {
	if len(w.cfg.AllowedUsers)+len(w.cfg.AllowedBots) == 0 {
		log.Printf("allowed_users and allowed_bots are empty: every task is refused, and the reply shows the sender's id")
	}
	w.adopt()
	if len(w.cfg.Recovery) > 0 {
		w.wg.Add(1)
		go w.recoverLoop(ctx)
	}
	for _, tr := range w.cfg.Triggers {
		if len(tr.Command) > 0 {
			w.wg.Add(1)
			go w.watch(ctx, tr)
		}
	}
	if w.cfg.Digest != nil {
		w.wg.Add(1)
		go w.digestLoop(ctx)
	}
	if w.cfg.linked() {
		w.wg.Add(1)
		go w.linkLoop(ctx)
	}
	if w.cfg.briefed() {
		w.wg.Add(1)
		go w.briefLoop(ctx)
	}
	backoff := time.Second
	var err error
	for ctx.Err() == nil {
		var env *proto.Envelope
		env, err = w.client.Poll(ctx, w.status())
		if errors.Is(err, ErrUnauthorized) {
			break
		}
		if err != nil {
			if ctx.Err() == nil {
				log.Printf("poll: %v (retrying in %s)", err, backoff)
			}
			select {
			case <-ctx.Done():
			case <-time.After(backoff):
			}
			backoff = min(backoff*2, 30*time.Second)
			continue
		}
		backoff = time.Second
		if env == nil {
			continue
		}
		var t proto.Task
		plain, oerr := seal.Open(w.key, w.serverKey, proto.TaskContext(w.id.DeviceID, env.ID), env.Sealed)
		if oerr == nil {
			oerr = json.Unmarshal(plain, &t)
		}
		if oerr != nil || t.ID != env.ID {
			log.Printf("task %s: does not decrypt for this device (%v); the server will time it out", env.ID, oerr)
			continue
		}
		t.Reply = env.Reply
		w.dispatch(ctx, t)
	}
	w.wg.Wait()
	if errors.Is(err, ErrUnauthorized) {
		return err
	}
	return ctx.Err()
}

// status is what this worker tells the server about itself with each poll.
func (w *Worker) status() proto.WorkerStatus {
	w.mu.Lock()
	defer w.mu.Unlock()
	st := proto.WorkerStatus{Version: proto.Version, Running: len(w.running), TankaVerify: w.cfg.TankaVerify}
	for _, q := range w.queues {
		st.Queued += len(q.tasks)
	}
	st.Queued = max(st.Queued-st.Running, 0) // a queue's head is the one running
	for _, h := range slices.Sorted(maps.Keys(w.cfg.Harnesses)) {
		if l, ok := w.limitedLocked(h); ok {
			st.Limits = append(st.Limits, proto.HarnessLimit{Harness: h, Limit: l.Name, Until: l.ResetsAt})
		}
	}
	return st
}

func (w *Worker) dispatch(ctx context.Context, t proto.Task) {
	if !w.checkTanka(&t) {
		// Rejected: an empty result posts nothing, so a forged task cannot reach the room,
		// and the server does not announce it as timed out either.
		go w.post(t, "")
		return
	}
	if t.Command != "" {
		go w.confirmCommand(t)
		return
	}
	if t.Trigger == digestTrigger {
		// The worker's own digest, back from the server: post it as it is, with no run. Only
		// to the digest's room, so a digest cannot be pointed anywhere else.
		text := ""
		if d := w.cfg.Digest; d != nil && t.RoomID == d.RoomID {
			text = t.Text
		} else {
			log.Printf("task %s: a digest for room %s, which is not the digest's room", t.ID, t.RoomID)
		}
		go w.post(t, text)
		return
	}
	if t.Trigger == linkTrigger {
		// A link note, back from the server: post it as it is, with no run, and only to a room
		// a linked trigger posts to. The session it points to goes with the post, so a reply
		// quoting the note is routed to that analysis.
		go w.post(t, w.acceptNote(t))
		return
	}
	if t.Trigger == briefTrigger {
		// A brief, back from the server: post it as it is, with no run, and only to a room a
		// live brief trigger posts to.
		go w.post(t, w.acceptBrief(t))
		return
	}
	if t.Trigger != "" {
		err := w.claimOrAdmit(t)
		if err == errAnswered {
			return
		}
		if errors.Is(err, errAlreadyRan) {
			w.notTriaged(t.Trigger, t.Key, linkDedupe, whyDedupe, "", t.Text)
		}
		if err != nil {
			log.Printf("task %s: trigger %s not run: %v", t.ID, t.Trigger, err)
			go w.send(t, "") // posts nothing
			return
		}
	} else if !slices.Contains(w.cfg.AllowedUsers, t.UserID) && !slices.Contains(w.cfg.AllowedBots, t.UserID) {
		log.Printf("task %s: user %s is in neither allowed_users nor allowed_bots", t.ID, t.UserID)
		if t.SenderType == "bot" {
			go w.post(t, "") // posts nothing: a bot may answer whatever it is told
			return
		}
		// Not mentioned: a server from before SenderType does not say whether the sender is a bot.
		go w.post(t, fmt.Sprintf("User `%s` may not use device `%s`. Its owner can add that id to `allowed_users` (a person) or `allowed_bots` (a bot) in the worker config.", t.UserID, w.id.DeviceID))
		return
	} else if cmd := parseCommand(t.Text); cmd.name == "status" || cmd.name == "sessions" {
		go w.send(t, w.query(t.RoomID, cmd.name)) // read-only, so it answers even while a prompt runs
		return
	}
	w.inferRoute(&t)
	if !w.enqueue(ctx, w.queueKey(t), t) {
		if t.Trigger != "" {
			w.triggerFinished(t.Trigger, "", false) // it will not run, so its slot must go back
		}
		go w.send(t, fmt.Sprintf("%d tasks are already waiting for this session on this device; try again later.", queueSize))
	}
}

var errAnswered = errors.New("answered from the recovery ledger")

// errAlreadyRan is admit refusing a key that ran within its trigger's dedupe_sec.
var errAlreadyRan = errors.New("already ran")

// claimOrAdmit admits a triggered task, through the recovery ledger if its trigger has a
// Recovery. errAnswered means the task carried a notice or a final reply the ledger was
// waiting to post, and that it has been sent.
func (w *Worker) claimOrAdmit(t proto.Task) error {
	tr := w.trigger(t.Trigger)
	if tr == nil || w.recovery(t.Trigger) == nil {
		return w.admit(t)
	}
	reply, retry, ok, err := w.claim(t)
	if err != nil {
		return err
	}
	if !ok {
		go w.send(t, reply)
		return errAnswered
	}
	return w.admitTrigger(tr, t, retry)
}

// queueKey picks the queue t waits in. A triggered task starts its own session, so it waits
// for nothing; a task addressed to a session other than the room's current one waits only
// for that session; everything else is the room's.
func (w *Worker) queueKey(t proto.Task) string {
	if t.Trigger != "" {
		return "task " + t.ID
	}
	if s, _, _, ok := w.target(t); ok {
		w.mu.Lock()
		current := w.roomLocked(t.RoomID).SessionID
		w.mu.Unlock()
		if s.ID != current {
			return "session " + t.RoomID + " " + s.ID
		}
	}
	return "room " + t.RoomID
}

// enqueue appends t to its queue, starting a goroutine to drain the queue if none is.
func (w *Worker) enqueue(ctx context.Context, key string, t proto.Task) bool {
	w.mu.Lock()
	defer w.mu.Unlock()
	q := w.queues[key]
	if q == nil {
		q = &queue{room: t.RoomID}
		w.queues[key] = q
		w.wg.Add(1)
		go w.drain(ctx, key, q)
	} else if len(q.tasks) > queueSize {
		return false
	}
	q.tasks = append(q.tasks, t)
	return true
}

// triggerLane is how many triggered runs may go at once: one fewer than all runs, so however
// many alerts arrive, a person's prompt always finds a free lane. With a single lane there is
// nothing to reserve.
func triggerLane(max int) int {
	if max <= 1 {
		return 1
	}
	return max - 1
}

// withLane runs f holding the lanes a task of its kind needs: every run takes a sem slot, and
// a triggered run takes a tSem slot as well, so triggers together never hold the last sem
// slot. It reports false if ctx ended before both lanes were free. A person's prompt waiting
// for a sem slot is ahead of any trigger that comes later, since a channel's waiters are FIFO.
func (w *Worker) withLane(ctx context.Context, t proto.Task, f func()) bool {
	if t.Trigger != "" {
		select {
		case w.tSem <- struct{}{}:
		case <-ctx.Done():
			return false
		}
		defer func() { <-w.tSem }()
	}
	select {
	case w.sem <- struct{}{}:
	case <-ctx.Done():
		return false
	}
	defer func() { <-w.sem }()
	f()
	return true
}

// drain runs one queue's tasks in order and exits once it is empty.
func (w *Worker) drain(ctx context.Context, key string, q *queue) {
	defer w.wg.Done()
	for {
		w.mu.Lock()
		if len(q.tasks) == 0 {
			delete(w.queues, key)
			w.mu.Unlock()
			return
		}
		t := q.tasks[0]
		w.mu.Unlock()
		ran := false
		reply := ""
		if ctx.Err() == nil {
			ran = w.withLane(ctx, t, func() { reply = w.handle(ctx, t) })
		}
		if !ran {
			reply = w.unrun(t)
		}
		if t.Trigger != "" {
			reply = w.linkFinished(t.Trigger, t.ID, t.Key, reply)
			reply = w.triggerFinished(t.Trigger, reply, true)
		}
		w.send(t, reply)
		w.mu.Lock()
		q.tasks = q.tasks[1:]
		w.mu.Unlock()
	}
}

// lockSession waits until no other run uses sid, so two runs never resume one transcript at
// once whichever queues they came through. The returned func releases it.
func (w *Worker) lockSession(sid string) func() {
	w.mu.Lock()
	l := w.locks[sid]
	if l == nil {
		l = &sessionLock{}
		w.locks[sid] = l
	}
	l.holders++
	w.mu.Unlock()
	l.mu.Lock()
	return func() {
		l.mu.Unlock()
		w.mu.Lock()
		if l.holders--; l.holders == 0 {
			delete(w.locks, sid)
		}
		w.mu.Unlock()
	}
}

// send posts a reply that mentions its sender, unless the sender is a bot (see AllowedBots).
func (w *Worker) send(t proto.Task, text string) {
	if !slices.Contains(w.cfg.AllowedBots, t.UserID) {
		text = mentionSender(t, text)
	}
	w.post(t, text)
}

// post seals and posts a result, retrying only when the request may not have reached the server.
// Every reply leaves through here, so it redacts secrets once more no matter how the text was
// built; format already redacts before truncating, but notes and notices do not pass through it.
func (w *Worker) post(t proto.Task, text string) {
	if clean, n := redactSecrets(text); n > 0 {
		log.Printf("task %s: redacted %d secret-like strings", t.ID, n)
		text = withRedactionNote(clean, n)
	}
	rec := runRecord{Event: "result", Task: t.ID, Trigger: t.Trigger, Bytes: len(text)}
	defer func() { w.logRun(rec) }()
	w.mu.Lock()
	res := proto.Result{Text: text, SessionID: w.sessionOf[t.ID]}
	delete(w.sessionOf, t.ID)
	// A brief that belongs to no session is not a turn of any conversation: it leaves the
	// room's last post alone, so a follow-up still goes to the analysis posted before it.
	if strings.TrimSpace(text) != "" && t.RoomID != "" && (t.Trigger != briefTrigger || res.SessionID != "") {
		w.roomLocked(t.RoomID).LastPost = &LastPost{Session: res.SessionID, At: w.now()}
		w.saveLocked(t.RoomID)
	}
	w.mu.Unlock()
	if tr := w.trigger(t.Trigger); tr != nil {
		res.Theme = theme(tr.Themes, text)
	}
	w.deliver(t, res, &rec)
}

// confirmCommand answers a server's request to confirm a pair or unpair typed in the room
// (see proto.Task.Command). It confirms only what a person in allowed_users typed, and pair
// only when it names this device; the event itself was verified by checkTanka already.
func (w *Worker) confirmCommand(t proto.Task) {
	word, arg := proto.CutWord(t.Text)
	ok := t.Trigger == "" && t.SenderType != "bot" && slices.Contains(w.cfg.AllowedUsers, t.UserID) && proto.Keyword(word) == t.Command
	switch t.Command {
	case "pair":
		ok = ok && arg == w.id.DeviceID
	case "unpair":
	default:
		ok = false
	}
	log.Printf("task %s: %s from user %s confirmed: %v", t.ID, t.Command, t.UserID, ok)
	rec := runRecord{Event: "result", Task: t.ID}
	defer func() { w.logRun(rec) }()
	w.deliver(t, proto.Result{Confirm: ok}, &rec)
}

// deliver seals and posts res, retrying only when the request may not have reached the server.
func (w *Worker) deliver(t proto.Task, res proto.Result, rec *runRecord) {
	plain, _ := json.Marshal(res)
	sealed, err := seal.Seal(w.key, w.serverKey, proto.ResultContext(w.id.DeviceID, t.ID), plain)
	if err != nil {
		log.Printf("task %s: seal result: %v", t.ID, err)
		rec.Error = "seal: " + err.Error()
		return
	}
	for attempt := 1; ; attempt++ {
		ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
		err := w.client.Result(ctx, proto.Envelope{ID: t.ID, Sealed: sealed, Reply: t.Reply})
		cancel()
		if err == nil {
			return
		}
		var ue *url.Error
		if !errors.As(err, &ue) || attempt == 3 {
			log.Printf("task %s: result not delivered: %v", t.ID, err)
			rec.Error = err.Error()
			return
		}
		time.Sleep(time.Duration(attempt) * 2 * time.Second)
	}
}

// mentionable is what a Tanka member id looks like; it also keeps "<@all>" out.
var mentionable = regexp.MustCompile(`^[0-9A-Za-z]{8,64}$`)

// mentionSender puts a mention of whoever sent t on a line of its own above the reply, so
// Tanka notifies them when it lands. Triggered tasks have no sender, a bot would answer the
// mention, and an empty reply posts
// nothing.
func mentionSender(t proto.Task, text string) string {
	if text == "" || t.Trigger != "" || t.SenderType == "bot" || !mentionable.MatchString(t.UserID) {
		return text
	}
	return "<@" + t.UserID + ">\n\n" + text
}

type command struct{ name, arg, prompt string }

func parseCommand(text string) command {
	word, rest := proto.CutWord(text)
	switch kw := proto.Keyword(word); kw {
	case "status", "sessions":
		if rest == "" {
			return command{name: kw}
		}
	case "new":
		return command{name: "new", prompt: rest}
	case "resume":
		ref, p := proto.CutWord(rest)
		return command{name: "resume", arg: ref, prompt: p}
	case "cd", "workdir":
		return command{name: "cd", arg: rest}
	case "harness":
		return command{name: "harness", arg: rest}
	}
	return command{name: "prompt", prompt: strings.TrimSpace(text)}
}

// handle runs a task that may change room state or start a run; it returns the reply.
func (w *Worker) handle(ctx context.Context, t proto.Task) string {
	if tr := w.trigger(t.Trigger); tr != nil { // the text is a prompt, never a room command
		if pol := w.recovery(t.Trigger); pol != nil {
			return w.triggered(ctx, t, tr, pol)
		}
		return w.prompt(ctx, t, Run{Harness: w.cfg.Harness, Workdir: tr.Workdir, Prompt: t.Text}, false)
	}
	if s, text, route, ok := w.target(t); ok {
		if text == "" && len(t.Attachments) == 0 {
			return fmt.Sprintf("Session `%s` is in `%s`. Start a message with its id to continue it, or `resume %s` to make it this room's current session.", short(s.ID), tilde(s.Workdir), short(s.ID))
		}
		if _, err := resolveWorkdir(w.cfg.WorkdirRoots, "/", s.Workdir); err != nil {
			return "Cannot continue: " + err.Error()
		}
		run := Run{Harness: s.harness(), Workdir: s.Workdir, SessionID: s.ID, Resume: true, Prompt: text, Route: route}
		if t.RouteNote == routeLastPost && w.mayHandOff(t) {
			// Only a guess from timing: the session may still hand the prompt on.
			return w.promptOrHandOff(ctx, t, run)
		}
		return w.prompt(ctx, t, run, false)
	}
	cmd := parseCommand(t.Text)
	switch cmd.name {
	case "cd":
		return w.chdir(t.RoomID, cmd.arg)
	case "harness":
		return w.setHarness(t.RoomID, cmd.arg)
	case "new":
		w.mu.Lock()
		w.roomLocked(t.RoomID).SessionID = ""
		w.saveLocked(t.RoomID)
		w.mu.Unlock()
		if cmd.prompt == "" && len(t.Attachments) == 0 {
			return "Started a new session: the next prompt opens it."
		}
	case "resume":
		if msg, ok := w.resume(t.RoomID, cmd.arg); !ok || cmd.prompt == "" && len(t.Attachments) == 0 {
			return msg
		}
	}
	// A bot's mention is not offered a hand-off: bots hand work to each other on purpose.
	if cmd.name == "prompt" && w.mayHandOff(t) {
		return w.promptOrHandOff(ctx, t, Run{Prompt: cmd.prompt})
	}
	return w.prompt(ctx, t, Run{Prompt: cmd.prompt}, true)
}

// target picks the session a task goes to other than through the room's selection: the
// session whose id starts the text, or else, for a prompt, the one the server matched the
// message the task quotes to (proto.Task.RouteSessionID). route is the footer's note on an
// inferred one, so the room can see it and correct it with an id; a typed id needs none. A
// matched session this room no longer has is no target.
func (w *Worker) target(t proto.Task) (s Session, text, route string, ok bool) {
	if s, text, ok := w.addressed(t.RoomID, t.Text); ok {
		return s, text, "", true
	}
	if t.RouteSessionID == "" || t.Trigger != "" || parseCommand(t.Text).name != "prompt" {
		return Session{}, "", "", false
	}
	w.mu.Lock()
	s, ok = sessionByID(w.roomLocked(t.RoomID).Sessions, t.RouteSessionID)
	w.mu.Unlock()
	if !ok {
		return Session{}, "", "", false
	}
	note := cmp.Or(t.RouteNote, "按引用的消息接到会话 `%s`")
	return s, strings.TrimSpace(t.Text), fmt.Sprintf(note, short(s.ID)), true
}

// addressed reports whether text starts with the id (or a 6+ character prefix of it) of one
// of the room's sessions, and returns that session and the rest of the text.
func (w *Worker) addressed(roomID, text string) (Session, string, bool) {
	word, rest := proto.CutWord(text)
	ref := strings.ToLower(strings.Trim(word, "`#"))
	if len(ref) < 6 || strings.Trim(ref, "0123456789abcdef-") != "" {
		return Session{}, "", false
	}
	w.mu.Lock()
	defer w.mu.Unlock()
	s, ok := sessionByPrefix(w.roomLocked(roomID).Sessions, ref)
	return s, rest, ok
}

func (w *Worker) chdir(roomID, arg string) string {
	w.mu.Lock()
	defer w.mu.Unlock()
	rs := w.roomLocked(roomID)
	if arg == "" {
		return fmt.Sprintf("Workdir is `%s`.", tilde(rs.Workdir))
	}
	dir, err := resolveWorkdir(w.cfg.WorkdirRoots, rs.Workdir, arg)
	if err != nil {
		return "Workdir unchanged: " + err.Error()
	}
	rs.Workdir, rs.SessionID = dir, ""
	w.saveLocked(roomID)
	return fmt.Sprintf("Workdir is now `%s`; the next prompt starts a new session there.", tilde(dir))
}

func (w *Worker) setHarness(roomID, name string) string {
	w.mu.Lock()
	defer w.mu.Unlock()
	rs := w.roomLocked(roomID)
	names := slices.Sorted(maps.Keys(w.cfg.Harnesses))
	if name == "" {
		return fmt.Sprintf("Harness is `%s`; this device has `%s`.", w.harnessLocked(rs), strings.Join(names, "`, `"))
	}
	if _, ok := w.cfg.Harnesses[name]; !ok {
		return fmt.Sprintf("Harness unchanged: this device has no harness `%s`, only `%s`.", name, strings.Join(names, "`, `"))
	}
	rs.Harness, rs.SessionID = name, ""
	w.saveLocked(roomID)
	return fmt.Sprintf("Harness is now `%s`; the next prompt starts a new session with it.", name)
}

func (w *Worker) harnessLocked(rs *RoomState) string { return cmp.Or(rs.Harness, w.cfg.Harness) }

func (s Session) harness() string { return cmp.Or(s.Harness, legacyHarness) }

func (w *Worker) resume(roomID, ref string) (string, bool) {
	w.mu.Lock()
	defer w.mu.Unlock()
	rs := w.roomLocked(roomID)
	if ref == "" {
		return "Usage: `resume <n|session-id> [prompt]`; `sessions` lists this room's sessions.", false
	}
	s, ok := findSession(rs.Sessions, ref)
	if !ok {
		if !isUUID(ref) {
			return fmt.Sprintf("No session in this room matches `%s`; `sessions` lists them.", ref), false
		}
		s = Session{ID: ref, Workdir: rs.Workdir, Harness: w.harnessLocked(rs)} // e.g. one started in a terminal: it runs in the current workdir and harness
	}
	if _, err := resolveWorkdir(w.cfg.WorkdirRoots, "/", s.Workdir); err != nil {
		return "Cannot resume: " + err.Error(), false
	}
	rs.SessionID, rs.Workdir, rs.Harness = s.ID, s.Workdir, s.harness()
	w.saveLocked(roomID)
	return fmt.Sprintf("Resumed session `%s` in `%s` (`%s`).", short(s.ID), tilde(s.Workdir), s.harness()), true
}

// prompt runs run; with current it runs in the room's workdir and current session, and the
// session it ends in becomes current. Otherwise the room's selection is left alone and the
// session is only added to its history.
func (w *Worker) prompt(ctx context.Context, t proto.Task, run Run, current bool) string {
	reply, _ := w.run(ctx, t, run, current)
	return reply
}

// run is prompt, and also says how the run ended.
func (w *Worker) run(ctx context.Context, t proto.Task, run Run, current bool) (string, outcome) {
	var skipped []string
	if len(t.Attachments) > 0 {
		run.Images, skipped = fetchImages(ctx, w.files, w.fileOK, t.Attachments)
		log.Printf("task %s: passing on %d of %d attachments", t.ID, len(run.Images), len(t.Attachments))
	}
	if run.Prompt == "" && len(run.Images) == 0 {
		return "Nothing to run: the message has no text, and its attachments were not passed on: " + strings.Join(skipped, ", ") + ".", outcome{}
	}
	if t.Trigger == "" {
		run.UserID = t.UserID
		if w.mayHandOff(t) && run.Context == "" {
			run.Context = w.earlierBlock(t) + w.quotedBlock(t) + w.recentBlock(t.RoomID)
		}
	}
	text := cmp.Or(run.Prompt, "(image)")
	if current {
		w.mu.Lock()
		rs := w.roomLocked(t.RoomID)
		run.Harness, run.Workdir, run.SessionID, run.Resume = w.harnessLocked(rs), rs.Workdir, rs.SessionID, rs.SessionID != ""
		if s, ok := sessionByID(rs.Sessions, rs.SessionID); ok && s.harness() != run.Harness {
			// The room's harness changed under its session, or a fallback started it: it
			// continues on the harness that has its history, or anew if that one is gone.
			if w.runners[s.harness()] != nil {
				run.Harness = s.harness()
			} else {
				run.Resume = false
			}
		}
		w.mu.Unlock()
	}
	if w.runners[run.Harness] == nil {
		return fmt.Sprintf("This device has no harness `%s` any more; `harness` lists the ones it has.", run.Harness), outcome{}
	}

	var notes, resting []string // what to tell the room; harnesses at a limit
	out := outcome{end: endLimit}
	chain := w.chain(run.Harness)
	promptTaken := false // the previous harness in the chain stopped at a limit, so the session has the prompt
	for i, h := range chain {
		r := run
		if h != run.Harness {
			hh := w.cfg.Harnesses[h]
			r.Harness = h
			// A fallback that resumes continues the same Claude Code session — same history,
			// tools and working directory — with its own model. Only when the limited harness
			// already took the prompt is it replaced by "continue"; a limit that was resting
			// the primary before this turn never took it, and the original prompt is sent.
			r.Resume = hh.Resume && run.SessionID != ""
			if r.Resume && promptTaken {
				r.Prompt = cmp.Or(hh.ResumePrompt, defaultResumePrompt)
			}
		}
		replaced := r.Resume && promptTaken && h != run.Harness
		promptTaken = false
		w.mu.Lock()
		l, limited := w.limitedLocked(h)
		w.mu.Unlock()
		if limited {
			resting = append(resting, fmt.Sprintf("`%s` is at %s until %s", h, l, l.until()))
			if !w.fallsBackOn(h, l) {
				break // this limit is waited out here, not served elsewhere
			}
			continue
		}
		if !r.Resume {
			r.SessionID = newUUID()
		}
		handoff := r.Others != "" && w.handsOff(h)
		if handoff {
			r.Prompt = r.Others + r.Prompt
		}
		if !replaced {
			r.Prompt = r.Context + r.Prompt
		}
		// A resumed fallback only stands in: the session is still the room's harness's, so a
		// later turn goes back to it (resuming) once its limit lifts.
		home := h
		if r.Resume && h != run.Harness {
			home = run.Harness
		}
		res, err := w.attempt(ctx, t, r, current, text, home)
		out.ran = true
		if res.SessionID != "" || res.Stopped || r.Resume {
			out.session, out.harness = cmp.Or(res.SessionID, r.SessionID), h
		}
		if res.Limit != nil && !res.Stopped {
			if n := w.hitLimit(h, *res.Limit); n != "" {
				notes = append(notes, n)
			}
			w.mu.Lock()
			l, _ := w.limitedLocked(h)
			w.mu.Unlock()
			resting = append(resting, fmt.Sprintf("`%s` is at %s until %s", h, l, l.until()))
			if !w.fallsBackOn(h, *res.Limit) {
				break
			}
			promptTaken = true
			continue
		}
		if err != nil && res.SessionID == "" && !res.Stopped && i < len(chain)-1 {
			notes = append(notes, fmt.Sprintf("⚠️ `%s` could not run: %v", h, err))
			continue
		}
		end := endOf(ctx, res, err)
		if err == nil {
			w.clearLimit(h)
		}
		if end != endAuth && err == nil {
			w.mu.Lock()
			delete(w.authDown, h)
			w.mu.Unlock()
		}
		if h != run.Harness && run.Resume {
			why := ""
			if len(notes) == 0 && len(resting) > 0 {
				why = strings.Join(resting, "; ") + ", so "
			}
			notes = append(notes, fmt.Sprintf("%s`%s` took this over in a new session, without session `%s`'s history.", why, h, short(run.SessionID)))
		}
		out.end, out.noResult = end, (end == endError || end == endAuth) && err != nil
		if end == endAuth {
			out.harness = h
		}
		if handoff && end == "" {
			out.handoff, out.handedOn = parseHandoff(res.Text)
		}
		return joinNotes(notes, w.format(ctx, t, r, res, err, skipped)), out
	}
	log.Printf("task %s: not run: %s", t.ID, strings.Join(resting, "; "))
	w.mu.Lock()
	for _, h := range chain {
		if l, ok := w.limitedLocked(h); ok && (out.retryAt.IsZero() || l.ResetsAt.Before(out.retryAt)) {
			out.retryAt = l.ResetsAt
		}
	}
	w.mu.Unlock()
	out.notice = strings.Join(notes, "\n\n")
	if t.Trigger != "" {
		if len(notes) == 0 {
			return "", out // the room was told when the limit was hit; posts nothing
		}
		return joinNotes(notes, fmt.Sprintf("This `%s` task was not run.", t.Trigger)), out
	}
	return joinNotes(notes, "Nothing ran: "+strings.Join(resting, "; ")+"."), out
}

// chain is h and then its fallbacks, each once.
func (w *Worker) chain(h string) []string {
	out := []string{h}
	for _, f := range w.cfg.Harnesses[h].Fallback {
		if !slices.Contains(out, f) {
			out = append(out, f)
		}
	}
	return out
}

func joinNotes(notes []string, reply string) string {
	return strings.Join(append(notes, reply), "\n\n")
}

// attempt runs run on its harness and records the session it leaves in the room; with
// current, that session becomes the room's current one.
func (w *Worker) attempt(ctx context.Context, t proto.Task, run Run, current bool, text, home string) (RunResult, error) {
	defer w.lockSession(run.SessionID)()
	w.mu.Lock()
	w.running[t.ID] = running{room: t.RoomID, session: run.SessionID, since: w.now(), prompt: text}
	w.mu.Unlock()

	log.Printf("task %s: running %s in %s, session %s (resume=%v)", t.ID, run.Harness, run.Workdir, short(run.SessionID), run.Resume)
	res, err := w.runners[run.Harness].Run(ctx, run)

	w.mu.Lock()
	delete(w.running, t.ID)
	if res.SessionID != "" || res.Stopped { // a stopped run still leaves a resumable transcript
		sid := cmp.Or(res.SessionID, run.SessionID)
		rs := w.roomLocked(t.RoomID)
		if current {
			rs.SessionID = sid
		}
		rs.remember(Session{ID: sid, Workdir: run.Workdir, Title: preview(text, 40), LastUsed: w.now(), Harness: home,
			Trigger: t.Trigger, Reply: replyLine(res, err)})
		w.saveLocked(t.RoomID)
		w.sessionOf[t.ID] = sid
	}
	w.mu.Unlock()
	log.Printf("task %s: finished in %s (error=%v, limit=%v, auth=%v)", t.ID, res.Duration.Round(time.Second), err != nil || res.IsError, res.Limit != nil, authFailed(res, err))
	rec := runRecord{Event: "run", Task: t.ID, Trigger: t.Trigger, Harness: run.Harness, Session: cmp.Or(res.SessionID, run.SessionID),
		Seconds: res.Duration.Seconds(), Failed: err != nil || res.IsError, Stopped: res.Stopped, Turns: res.Turns, CostUSD: res.CostUSD}
	if res.Limit != nil {
		rec.Limit = cmp.Or(res.Limit.Name, "unnamed")
	}
	w.logRun(rec)
	return res, err
}

func (w *Worker) format(ctx context.Context, t proto.Task, run Run, res RunResult, err error, skipped []string) string {
	if t.Trigger != "" && strings.TrimSpace(res.Text) == silentMarker {
		if err == nil && !res.IsError && !res.Stopped && !res.Stalled && res.Denials == 0 {
			w.notTriaged(t.Trigger, t.Key, linkSilent, whySilent, "", t.Text)
			return ""
		}
		// Something still has to be said (a denial, an error), but the marker is not for
		// people: the run found nothing new, so the body says that.
		res.Text = "Nothing new to report."
	}
	// Redact before the body is truncated to max_output_chars: a cut through a secret would
	// leave a fragment no pattern matches. post redacts again as the final net.
	var nRedacted int
	res.Text, nRedacted = redactSecrets(res.Text)
	var b strings.Builder
	switch {
	case res.Stopped && ctx.Err() != nil:
		b.WriteString("**Stopped:** the worker shut down during this run.")
	case res.Stalled:
		fmt.Fprintf(&b, "**Stalled:** nothing happened in this run for %s, so it was stopped. The session keeps what was done so far; send a follow-up to continue it.", w.cfg.stall())
	case res.Stopped:
		fmt.Fprintf(&b, "**Timed out** after %s. The session keeps what was done so far; send a follow-up to continue it.", w.cfg.timeout())
	case err != nil:
		fmt.Fprintf(&b, "**Run failed:** %v", err)
	case res.IsError:
		fmt.Fprintf(&b, "**%s ended with an error:**\n\n%s", run.Harness, tanka.Truncate(res.Text, w.cfg.MaxOutputChars))
	default:
		b.WriteString(tanka.Truncate(res.Text, w.cfg.MaxOutputChars))
		if t.Trigger != "" && res.Denials == 0 {
			w.linkAnalysed(t.Trigger, t.ID, cmp.Or(res.SessionID, run.SessionID))
		}
	}
	if res.Denials > 0 {
		fmt.Fprintf(&b, "\n\n⚠️ %d tool call(s) were denied by this device's permission settings.", res.Denials)
	}
	if len(skipped) > 0 {
		fmt.Fprintf(&b, "\n\n⚠️ Not passed on to %s: %s.", run.Harness, strings.Join(skipped, ", "))
	}
	session := "none"
	if res.SessionID != "" || res.Stopped || run.Resume {
		session = short(cmp.Or(res.SessionID, run.SessionID))
	}
	b.WriteString("\n\n")
	if t.Trigger == "" { // a trigger's room may be wider than the people who drive this device
		fmt.Fprintf(&b, "`%s` · `%s` · ", w.id.DeviceID, tilde(run.Workdir))
	}
	if len(w.cfg.Harnesses) > 1 {
		fmt.Fprintf(&b, "%s · ", run.Harness)
	}
	fmt.Fprintf(&b, "session `%s`", session)
	if run.Route != "" {
		fmt.Fprintf(&b, " · %s", run.Route)
	}
	if t.Trigger != "" && session != "none" {
		fmt.Fprintf(&b, " (to follow up, @ me and start with `%s`)", session)
	}
	if res.Turns > 0 {
		fmt.Fprintf(&b, " · %d turns", res.Turns)
	}
	fmt.Fprintf(&b, " · %s", res.Duration.Round(time.Second))
	if res.CostUSD > 0 {
		fmt.Fprintf(&b, " · $%.2f", res.CostUSD)
	}
	if nRedacted > 0 {
		log.Printf("task %s: redacted %d secret-like strings", t.ID, nRedacted)
		b.WriteString("\n\n")
		b.WriteString(redactionNote(nRedacted))
	}
	return b.String()
}

func (w *Worker) query(roomID, name string) string {
	w.mu.Lock()
	defer w.mu.Unlock()
	rs := w.roomLocked(roomID)
	var b strings.Builder
	if name == "sessions" {
		if len(rs.Sessions) == 0 {
			return "No sessions in this room yet."
		}
		b.WriteString("**Recent sessions** (start a message with an id to continue that session; `resume <n>` switches the room to it)\n")
		for i, s := range rs.Sessions[:min(len(rs.Sessions), listSessions)] {
			mark := ""
			if s.ID == rs.SessionID {
				mark = " ← current"
			}
			h := ""
			if len(w.cfg.Harnesses) > 1 {
				h = s.harness() + " · "
			}
			fmt.Fprintf(&b, "%d. `%s` · %s`%s` · %s · %s%s\n", i+1, short(s.ID), h, tilde(s.Workdir), s.LastUsed.Local().Format("01-02 15:04"), s.Title, mark)
		}
		if n := len(rs.Sessions) - listSessions; n > 0 {
			fmt.Fprintf(&b, "… and %d older\n", n)
		}
		return strings.TrimRight(b.String(), "\n")
	}
	fmt.Fprintf(&b, "- **Device** `%s` (%s)\n", w.id.DeviceID, w.cfg.Name)
	fmt.Fprintf(&b, "- **Workdir** `%s`\n", tilde(rs.Workdir))
	fmt.Fprintf(&b, "- **Harness** `%s`\n", w.harnessLocked(rs))
	if rs.SessionID == "" {
		b.WriteString("- **Session** none yet: the next prompt starts one\n")
	} else {
		fmt.Fprintf(&b, "- **Session** `%s`: prompts continue it, `new` starts another\n", short(rs.SessionID))
	}
	var runs []running
	for _, r := range w.running {
		if r.room == roomID {
			runs = append(runs, r)
		}
	}
	slices.SortFunc(runs, func(a, b running) int { return a.since.Compare(b.since) })
	if len(runs) == 0 {
		b.WriteString("- **Running** nothing\n")
	}
	for _, r := range runs {
		fmt.Fprintf(&b, "- **Running** `%s` for %s: %s\n", short(r.session), w.now().Sub(r.since).Round(time.Second), preview(r.prompt, 60))
	}
	queued := 0
	for _, q := range w.queues {
		if q.room == roomID {
			queued += max(len(q.tasks)-1, 0)
		}
	}
	if queued > 0 {
		fmt.Fprintf(&b, "- **Queued** %d\n", queued)
	}
	if w.cfg.TankaVerify != "" {
		fmt.Fprintf(&b, "- **Tanka verification** `%s` · %d failed · %d rejected\n", w.cfg.TankaVerify, w.tankaFailed, w.tankaRejected)
	}
	b.WriteString(w.limitsLocked())
	return strings.TrimRight(b.String(), "\n")
}

func (w *Worker) roomLocked(roomID string) *RoomState {
	rs := w.state[roomID]
	if rs == nil {
		rs = &RoomState{Workdir: w.cfg.DefaultWorkdir}
		w.state[roomID] = rs
	}
	return rs
}

func (w *Worker) saveLocked(roomID string) {
	if err := w.store.putRoom(roomID, w.state[roomID]); err != nil {
		log.Printf("save room %s: %v", roomID, err)
	}
}

// remember moves s to the front of the history, keeping the title it first got.
func (rs *RoomState) remember(s Session) {
	out := []Session{s}
	for _, x := range rs.Sessions {
		if x.ID == s.ID {
			if x.Title != "" {
				out[0].Title = x.Title
			}
			out[0].Trigger = cmp.Or(x.Trigger, s.Trigger)
			out[0].Reply = cmp.Or(s.Reply, x.Reply)
			continue
		}
		if len(out) < maxSessions {
			out = append(out, x)
		}
	}
	rs.Sessions = out
}

// findSession matches a 1-based position in the history or a unique id prefix (4+ chars).
func findSession(ss []Session, ref string) (Session, bool) {
	if n, err := strconv.Atoi(ref); err == nil && len(ref) < 4 { // an id prefix may be all digits
		if n >= 1 && n <= len(ss) {
			return ss[n-1], true
		}
		return Session{}, false
	}
	return sessionByPrefix(ss, ref)
}

func sessionByID(ss []Session, id string) (Session, bool) {
	i := slices.IndexFunc(ss, func(s Session) bool { return s.ID == id })
	if i < 0 {
		return Session{}, false
	}
	return ss[i], true
}

func sessionByPrefix(ss []Session, ref string) (Session, bool) {
	var hit []Session
	for _, s := range ss {
		if len(ref) >= 4 && strings.HasPrefix(s.ID, ref) {
			hit = append(hit, s)
		}
	}
	if len(hit) == 1 {
		return hit[0], true
	}
	return Session{}, false
}

func isUUID(s string) bool {
	if len(s) != 36 {
		return false
	}
	for i, c := range s {
		if i == 8 || i == 13 || i == 18 || i == 23 {
			if c != '-' {
				return false
			}
		} else if !strings.ContainsRune("0123456789abcdefABCDEF", c) {
			return false
		}
	}
	return true
}

func short(id string) string {
	if len(id) > 8 {
		return id[:8]
	}
	return id
}

func preview(s string, n int) string {
	s = strings.Join(strings.Fields(s), " ")
	if utf8.RuneCountInString(s) <= n {
		return s
	}
	return string([]rune(s)[:n]) + "…"
}
