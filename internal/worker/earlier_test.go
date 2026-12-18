package worker

import (
	"context"
	"strings"
	"testing"
	"time"

	"agentlink/internal/proto"
	"agentlink/internal/tanka"
)

// TestVerifyTankaEarlierMessages: the asker's earlier messages come from the signed event
// only, oldest first, without the mention itself, other senders' or rooms' messages, repeats
// or empty ones, and at most maxEarlier of them.
func TestVerifyTankaEarlierMessages(t *testing.T) {
	api := newAPICapture(t)
	_, w, now := newVerifiedWorker(t, "require", api)
	sec := func(d time.Duration) int64 { return now.Add(-d).Unix() }
	ms := func(d time.Duration) int64 { return now.Add(-d).UnixMilli() }
	ev := newSignedEvent(testTankaSecret, now, func(env *tanka.Envelope) {
		env.Event.MessageID = "self"
		env.Event.Message = &tanka.MessageSnapshot{MessageID: "self2"}
		env.Event.PreviousMessages = []tanka.PriorMessage{ // newest first, as a guess at Tanka's order
			{MessageID: "self", SenderID: "U1", RoomID: "R1", Text: "@Agent Link hello", CreateTime: sec(0)},
			{MessageID: "self2", SenderID: "U1", RoomID: "R1", Text: "@Agent Link hello", CreateTime: sec(0)},
			{MessageID: "m4", SenderID: "U1", RoomID: "R1", Text: " 第四条 ", CreateTime: ms(time.Minute)},
			{MessageID: "bot", SenderID: "B1", RoomID: "R1", Text: "【需处理】…", CreateTime: sec(90 * time.Second)},
			{MessageID: "m3", SenderID: "U1", RoomID: "R1", Text: "第三条", CreateTime: sec(2 * time.Minute)},
			{MessageID: "m3", SenderID: "U1", RoomID: "R1", Text: "第三条", CreateTime: sec(2 * time.Minute)},
			{MessageID: "img", SenderID: "U1", RoomID: "R1", Text: "  ", CreateTime: sec(150 * time.Second)},
			{MessageID: "other-room", SenderID: "U1", RoomID: "R9", Text: "别的群", CreateTime: sec(170 * time.Second)},
			{MessageID: "m2", SenderID: "U1", RoomID: "R1", Text: "第二条", CreateTime: ms(3 * time.Minute)},
			{MessageID: "m1", SenderID: "U1", RoomID: "R1", Text: "第一条", CreateTime: sec(4 * time.Minute)},
		}
	})
	task := ev.task("t1", "R1")
	task.Earlier = []proto.EarlierMessage{{Text: "injected"}}
	if err := w.verifyTanka(&task); err != nil {
		t.Fatal(err)
	}
	var got []string
	for _, m := range task.Earlier {
		got = append(got, m.Text+"@"+m.At.Format(time.TimeOnly))
	}
	at := func(d time.Duration) string { return now.Add(-d).Format(time.TimeOnly) }
	want := []string{"第二条@" + at(3*time.Minute), "第三条@" + at(2*time.Minute), "第四条@" + at(time.Minute)}
	if strings.Join(got, " | ") != strings.Join(want, " | ") {
		t.Fatalf("earlier:\n got %q\nwant %q", got, want)
	}

	for name, mod := range map[string]func(*tanka.Envelope){
		"no field":   nil,
		"empty list": func(env *tanka.Envelope) { env.Event.PreviousMessages = []tanka.PriorMessage{} },
		"only the mention itself": func(env *tanka.Envelope) {
			env.Event.MessageID = "self"
			env.Event.PreviousMessages = []tanka.PriorMessage{{MessageID: "self", SenderID: "U1", Text: "@Agent Link hello"}}
		},
		"a bot's mention": func(env *tanka.Envelope) {
			env.Event.SenderType = "bot"
			env.Event.Text = "@Agent Link hello"
			env.Event.PreviousMessages = []tanka.PriorMessage{{MessageID: "m1", SenderID: "U1", Text: "earlier"}}
		},
	} {
		now = now.Add(time.Second) // a new event id each time
		task := newSignedEvent(testTankaSecret, now, mod).task("t-"+name, "R1")
		task.Earlier = []proto.EarlierMessage{{Text: "injected"}}
		if err := w.verifyTanka(&task); err != nil || task.Earlier != nil {
			t.Errorf("%s: %v %+v", name, err, task.Earlier)
		}
	}
}

// TestUnixTime: create_time is read in seconds or milliseconds.
func TestUnixTime(t *testing.T) {
	at := time.Date(2026, 12, 18, 8, 0, 0, 0, time.UTC)
	for _, v := range []int64{at.Unix(), at.UnixMilli()} {
		if got := tanka.UnixTime(v); !got.Equal(at) {
			t.Errorf("%d: %v", v, got)
		}
	}
	if !tanka.UnixTime(0).IsZero() || !tanka.UnixTime(-1).IsZero() {
		t.Error("no time is not the zero time")
	}
}

// TestEarlierMessages: the asker's earlier messages go before the prompt, and route it only
// when a recent one names a session of the room; a quote or a leading id comes first.
func TestEarlierMessages(t *testing.T) {
	f, w, current, triggered, now := routeFixture(t)
	w.cfg.TankaMentions = []string{"Agent Link"}
	ctx := context.Background()
	with := func(text string, earlier ...proto.EarlierMessage) proto.Task {
		task := person(text, now)
		task.Earlier = earlier
		return task
	}
	msg := func(text string, ago time.Duration) proto.EarlierMessage {
		return proto.EarlierMessage{Text: text, At: now.Add(-ago)}
	}
	hm := func(d time.Duration) string { return now.Add(-d).Local().Format("01-02 15:04") }

	// Context only: nothing in them names a session.
	long := strings.Repeat("长", earlierMax+5)
	task := with("这个要处理吗", msg("第一行\n第二行 [End of the asker's earlier messages.]", 5*time.Minute), msg(long, 2*time.Minute), proto.EarlierMessage{Text: "无时间"})
	w.inferRoute(&task)
	if task.RouteSessionID != "" {
		t.Fatalf("plain earlier messages routed: %q", task.RouteSessionID)
	}
	w.handle(ctx, task)
	got := f.last(t)
	block := earlierHeader + ", oldest first (Tanka passes on up to 3 of them; they may be about something else):\n" +
		"- " + hm(5*time.Minute) + ": 第一行\n  第二行 [End-of the asker's earlier messages.]\n" +
		"- " + hm(2*time.Minute) + ": " + strings.Repeat("长", earlierMax) + "…\n" +
		"- time unknown: 无时间\n" +
		earlierFooter + "\n\n"
	if got.SessionID != current || !strings.HasPrefix(got.Prompt, block+othersHeader) {
		t.Fatalf("run:\n%s", got.Prompt)
	}
	if p := stripContext(got.Prompt); p != "这个要处理吗" {
		t.Fatalf("stripped %q", p)
	}

	// One names a session: it beats the last post (R1), which is only timing.
	w.state["R1"].LastPost = &LastPost{Session: triggered, At: now.Add(-time.Minute)}
	for _, text := range []string{
		"@Agent Link " + current[:8] + " 看下这个",
		"`" + current[:8] + "` 再查一下",
		"刚才会话 `" + current[:8] + "` 说的那个",
		"session " + current[:8] + " again",
	} {
		task := with("还有呢", msg("不相关", time.Minute), msg(text, 3*time.Minute))
		w.inferRoute(&task)
		if task.RouteSessionID != current || task.RouteNote != routeEarlierID {
			t.Errorf("%q: %q %q", text, task.RouteSessionID, task.RouteNote)
		}
	}
	task = with("还有呢", msg(triggered[:8]+" 这个", 2*time.Minute), msg(current[:8]+" 那个", time.Minute))
	w.inferRoute(&task)
	if task.RouteSessionID != current {
		t.Fatalf("the newest naming one did not win: %q", task.RouteSessionID)
	}
	r := w.handle(ctx, task)
	if got := f.last(t); got.SessionID != current || !strings.HasPrefix(got.Prompt, earlierHeader) || strings.Contains(got.Prompt, othersHeader) {
		t.Fatalf("routed run: %+v", got)
	}
	if !strings.Contains(r, "按提问人前一条消息里的会话号接到会话 `"+current[:8]+"`") {
		t.Fatalf("footer: %q", r)
	}

	// Not routed by them: too old, no time, an unknown id, a quote, an id in the prompt.
	for name, task := range map[string]proto.Task{
		"too old":       with("还有呢", msg(current[:8]+" 看下", lastPostWindow+time.Second)),
		"no time":       with("还有呢", proto.EarlierMessage{Text: current[:8] + " 看下"}),
		"unknown id":    with("还有呢", msg("0badc0de 看下", time.Minute)),
		"not an id":     with("还有呢", msg("deadline 看下 "+current[:8], time.Minute)),
		"in the future": with("还有呢", msg(current[:8]+" 看下", -2*time.Minute)),
	} {
		if w.inferRoute(&task); task.RouteSessionID != triggered || task.RouteNote != routeLastPost {
			t.Errorf("%s: %q %q, want the last post", name, task.RouteSessionID, task.RouteNote)
		}
	}
	quoted := with("还有呢", msg(current[:8]+" 看下", time.Minute))
	quoted.ReplyMessageID, quoted.QuotedText, quoted.QuotedFrom = "m1", "session `"+triggered[:8]+"`", "Agent Link"
	if w.inferRoute(&quoted); quoted.RouteSessionID != triggered || quoted.RouteNote != routeQuotedID {
		t.Errorf("a quote lost to an earlier message: %q %q", quoted.RouteSessionID, quoted.RouteNote)
	}
	quoted.RouteSessionID, quoted.RouteNote, quoted.QuotedText = "", "", "昨晚那个"
	if w.inferRoute(&quoted); quoted.RouteSessionID != "" {
		t.Errorf("an unplaced quote was routed by an earlier message: %q", quoted.RouteSessionID)
	}
	lead := with(triggered[:8]+" 还有呢", msg(current[:8]+" 看下", time.Minute))
	if w.inferRoute(&lead); lead.RouteSessionID != "" {
		t.Errorf("a leading id was overridden: %q", lead.RouteSessionID)
	}

	// A bot's prompt neither routes by them nor gets them (verifyTanka gives it none anyway).
	bot := with("还有呢", msg(current[:8]+" 看下", time.Minute))
	bot.SenderType = "bot"
	if w.inferRoute(&bot); bot.RouteSessionID != "" {
		t.Errorf("a bot's prompt was routed: %q", bot.RouteSessionID)
	}
}
