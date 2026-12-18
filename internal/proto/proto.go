// Package proto is the wire format between agentlink-server and agentlink-worker.
package proto

import (
	"strings"
	"time"
	"unicode"
)

// Version is the release a binary was built from; the release build sets it with
// -ldflags "-X agentlink/internal/proto.Version=<tag>".
var Version = "dev"

// HeaderWorkerStatus carries a WorkerStatus as JSON on each poll. It holds no task content,
// so it travels unsealed.
const HeaderWorkerStatus = "Agentlink-Worker-Status"

// WorkerStatus is what a worker tells the server about itself with each poll.
type WorkerStatus struct {
	Version string         `json:"version"`
	Running int            `json:"running"` // runs in progress
	Queued  int            `json:"queued"`  // tasks it has taken but not started
	Limits  []HarnessLimit `json:"limits,omitempty"`
	// TankaVerify is the worker's tanka_verify. A bot with verify "worker" queues nothing for
	// a device that does not report "require", since that device would run unsigned events.
	TankaVerify string `json:"tanka_verify,omitempty"`
}

// HarnessLimit is a harness resting at a usage limit.
type HarnessLimit struct {
	Harness string    `json:"harness"`
	Limit   string    `json:"limit,omitempty"` // the harness's own name for it
	Until   time.Time `json:"until"`
}

// Task is one @-mention routed to a worker device. It travels sealed (see Envelope).
type Task struct {
	ID       string `json:"id"`
	RoomID   string `json:"room_id"`
	RoomName string `json:"room_name"`
	UserID   string `json:"user_id"`
	UserName string `json:"user_name"`
	Text     string `json:"text"` // message text with the leading bot mention removed
	// SenderType is Tanka's sender_type: "bot" when another bot or a webhook sent the mention.
	SenderType string    `json:"sender_type,omitempty"`
	CreatedAt  time.Time `json:"created_at"`
	// Trigger names the source of a task nobody typed: a worker trigger, or a server hook
	// such as "sentry". It runs in a new session, which becomes the room's current one.
	Trigger string `json:"trigger,omitempty"`
	// Key says what a triggered task is about; the worker skips one whose key it already
	// ran within the trigger's dedupe window, so a hook and a poller can watch one source.
	Key string `json:"key,omitempty"`
	// Attachments sent with the mention. The worker downloads the images among them; the
	// server only passes the links on, sealed, since anyone holding one can download it.
	Attachments []Attachment `json:"attachments,omitempty"`
	// ReplyMessageID is set when the mention quotes another message (Tanka's
	// event.message.reply_message_id). Tanka does not send the quoted text.
	ReplyMessageID string `json:"reply_message_id,omitempty"`
	// RouteSessionID is the session the server matched the quoted message to: the session a
	// person's earlier mention ran in, or the one a reply posted at the quoted message's time
	// came from. The worker treats it like a session id at the start of the text, unless the
	// text starts with one.
	RouteSessionID string `json:"route_session_id,omitempty"`
	// Raw is the Tanka request body that carried this mention, byte for byte, and RawTS and
	// RawSig are its X-Tanka-Request-Timestamp and X-Tanka-Signature headers. A worker with a
	// signing secret verifies them itself instead of trusting the fields above; a triggered
	// or Sentry task carries none.
	Raw    []byte `json:"raw,omitempty"`
	RawTS  string `json:"raw_ts,omitempty"`
	RawSig string `json:"raw_sig,omitempty"`
	// Command is "pair" or "unpair" when a bot with verify "worker" asks this device to
	// confirm one typed in the room: the server could not check the event, so the binding
	// changes only if the device verifies it and answers with Result.Confirm.
	Command string `json:"command,omitempty"`
	// Reply is the Envelope's Reply, kept by the worker to send back with the result.
	Reply []byte `json:"-"`
	// QuotedText and QuotedFrom are the text and sender name of the message the mention
	// quotes, from Tanka's event.reply_message. The worker fills them from a signed event
	// only; the server cannot set them.
	QuotedText string `json:"-"`
	QuotedFrom string `json:"-"`
	// Earlier are the sender's own messages in the room before this one, oldest first, as
	// the signed Tanka event lists them (previous_messages); the worker fills them, never the
	// server.
	Earlier []EarlierMessage `json:"-"`
	// RouteNote, when the worker inferred RouteSessionID itself, says how, for the footer.
	RouteNote string `json:"-"`
}

type Attachment struct {
	URL  string `json:"url"`
	Name string `json:"name"`
}

// Result is the worker's reply to a task, posted to the task's room as markdown.
// An empty Text posts nothing.
type Result struct {
	Text  string `json:"text"`
	Theme string `json:"theme,omitempty"` // Tanka message theme, see tanka.Themes
	// SessionID is the session the reply came from, if a run made it; the server keeps it
	// with the post so a later reply quoting it can be routed there (see RouteSessionID).
	SessionID string `json:"session_id,omitempty"`
	// Confirm answers a Task.Command: the device verified the event and its sender, so the
	// server may carry the command out. The server posts its own message about it.
	Confirm bool `json:"confirm,omitempty"`
}

// TriggerRequest asks the server to queue a triggered task for the device paired with
// RoomID. Sealed holds a TriggerBody under TriggerContext.
type TriggerRequest struct {
	RoomID string `json:"room_id"`
	Sealed []byte `json:"sealed"`
}

type TriggerBody struct {
	Trigger string `json:"trigger"`
	Key     string `json:"key"`
	Text    string `json:"text"`
}

// Envelope carries a Task (server to worker) or a Result (worker to server) sealed
// between the server's and the device's X25519 keys, under TaskContext / ResultContext.
type Envelope struct {
	ID     string `json:"id"`
	Sealed []byte `json:"sealed"`
	// Reply says where a task's result goes, boxed with the server's storage key. The server
	// sends it with a task and forgets the task; the worker sends it back with the result.
	Reply []byte `json:"reply,omitempty"`
}

func TaskContext(deviceID, taskID string) string    { return "task " + deviceID + " " + taskID }
func ResultContext(deviceID, taskID string) string  { return "result " + deviceID + " " + taskID }
func TriggerContext(deviceID, roomID string) string { return "trigger " + deviceID + " " + roomID }

type RegisterRequest struct {
	Name      string `json:"name"`
	Bot       string `json:"bot,omitempty"` // empty: the server's default bot
	PublicKey []byte `json:"public_key"`    // the device's X25519 key
}

type RegisterResponse struct {
	DeviceID    string `json:"device_id"`
	DeviceToken string `json:"device_token"`
	Bot         string `json:"bot"`
	ServerKey   []byte `json:"server_key"` // the server's X25519 key; the worker pins it
}

// CutWord splits s into its first whitespace-separated word and the trimmed rest.
func CutWord(s string) (word, rest string) {
	s = strings.TrimSpace(s)
	i := strings.IndexFunc(s, unicode.IsSpace)
	if i < 0 {
		return s, ""
	}
	return s[:i], strings.TrimSpace(s[i:])
}

// Keyword normalizes a command word: case-insensitive, with an optional leading "/".
func Keyword(word string) string {
	return strings.ToLower(strings.TrimPrefix(word, "/"))
}

// EarlierMessage is one of a sender's messages before the one a task came from.
type EarlierMessage struct {
	Text string
	At   time.Time // zero when the event did not say
}
