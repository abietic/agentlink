# agentlink

在 Tanka 群里 @ 机器人，消息就交给一台配对好的机器，由那台机器上的 harness（Claude Agent SDK、mirasim 或 Kimi Code）执行，结果回帖到同一个群（挂在原消息下面）。服务端只负责收发和路由；源码、凭证和执行都留在 worker 所在的机器上。

```
Tanka 群 ──@bot──▶ agentlink-server ◀──长轮询── agentlink-worker ──▶ node sdk/runner.mjs ──▶ Agent SDK query()
   ▲   app_mention   (公网 HTTPS)  密文任务/结果  （本机 / 内网）        （工作目录 + 会话）
   └──────── response_url / 群 webhook ◀───────────┘
```

- **server**：校验 Tanka 签名，按 `(bot, room_id)` 找到配对的设备，把任务加密后放进该设备在内存里的队列；worker 取走时，任务就从 server 上删掉，回帖去向（`response_url` 等）用 server 的存储密钥封好随任务交给 worker，worker 交回结果时带回来，server 据此回帖，失败再用该群的 incoming webhook。消息不落盘：SQLite 里只有设备、配对、server 的密钥和元数据（任务流水、worker 上报的状态、回帖与 @ 对应的会话，见「元数据与统计」）。
- **worker**：凭 device id / token 与 server 配对，只发出站请求（不需要公网入口）。每个群在本机有自己的工作目录和当前会话：默认续接当前会话，也可以新建、切回旧会话或换目录。
- **执行走官方 Agent SDK**：Go 没有官方 SDK，worker 每条 prompt 起一个 `node sdk/runner.mjs`，由它调用 `@anthropic-ai/claude-agent-sdk` 的 `query()`。新会话用 `options.sessionId`（worker 自己生成的 UUID），续接用 `options.resume`，会话 id 不变；SIGTERM 会 abort 这次 query，已做的部分留在会话里。`sdk_options` 原样传给 `query()`。

## 多机器人、多设备

- server 可以同时接多个 Tanka 应用（`bots`），每个的事件地址是 `POST /tanka/events/<name>`；`POST /tanka/events` 是默认机器人。
- worker 用 `bot` 选择通过哪个机器人配对，不填就是 server 的默认机器人。设备只能在自己那个机器人所在的群里 `pair`。
- 每台设备有独立的任务队列，多台设备同时在线互不影响；同一台设备上，每个群按顺序执行，所有群合计最多同时跑 `max_concurrency` 个。
- 一台机器可以跑多个 worker（各自的配置文件和 `state_dir`），各自配对一个机器人，比如给 mirasim 单独一个机器人：见下面的 harness。

## Harness（用什么执行）

worker 配置里的 `harnesses` 列出这台设备能用的执行方式，`harness` 是默认的那个；群里发 `harness <名字>` 切换本群的，切换后下一条 prompt 新开会话。每个会话记着自己是哪个 harness 跑的，续接时（当前会话或用会话 id）都走原来的那个；设备默认 harness 改了，已有会话也照旧，`new` 才用新的。

| `type` | 怎么执行 | 配置 |
|---|---|---|
| `sdk`（默认） | `node sdk/runner.mjs` 调 Agent SDK 的 `query()`，见上面 | `runner`、`sdk_options`，不填就用顶层的；顶层配了 `runner` 就自动有一个叫 `claude` 的 |
| `mirasim` | `mirasim ui-cli prompt` 交给正在运行的 mirasim（默认桌面版，端口 4970），会话出现在 mirasim 的侧栏和手机端 | `command`（默认 `["mirasim"]`）、`port`、`agent`（默认 `claude`）、`model`、`effort`、`route`、`members` |
| `kimi` | Kimi Code CLI 的非交互模式 `kimi -p <prompt> --output-format stream-json`，续接用 `-S` | `command`（默认 `["kimi"]`）、`model`（不填用 kimi 自己的默认） |

每个 harness 都可以配 `fallback`（harness 名字的列表，按顺序）：它在用量上限里、或者根本起不来（没有返回会话）时，prompt 交给列表里下一个能用的。回退出来的是新会话，因为一个 harness 续接不了另一个的会话；这个新会话成为本群的当前会话，之后在它自己的 harness 上续接，`new` 才回到本群的 harness。

- `fallback_on`：只在这些上限上回退，按 harness 报上来的上限名做前缀匹配（`"seven_day"` 覆盖 `seven_day` 和 `seven_day_opus`、`seven_day_sonnet` 这类周窗口）。不填就是任何上限都回退。没列出的上限照旧在本 harness 上等刷新——5 小时这种短窗口通常值得等，不值得为它换会话。
- `fallback_wait_sec`：给上面「照旧等」设个上限（秒）。没列在 `fallback_on` 里的上限，离刷新还超过这么多秒、或者没说什么时候刷新，也交给回退；在这个时间内就照旧等。默认 0：一直等。例如 `600`：5 小时上限 10 分钟内能恢复才等，否则换回退。
- `resume`（只给 `sdk`）：回退时续接原 harness 正在跑的那个会话，而不是开新会话：同一个 Claude Code 会话（历史、工具、工作目录）换一个模型继续。上限是在这一轮中途撞上的，prompt 已经在会话记录里，回退收到的是 `resume_prompt`（默认“接着做，别重复已完成的工作”）；上限本来就让它休息、这一轮 prompt 根本没送出去时，回退收到的就是原 prompt。这个会话仍记在本群 harness 名下：它的上限解除后，同一个会话回到它身上续接，`new` 不是必须的。
- 回退 harness 用什么模型由它自己的 `runner` 决定。例如给 Claude Code 换 DeepSeek 模型：写一个设了 `ANTHROPIC_MODEL=deepseek-flash` 的包装脚本，exec 原来的 runner，经 ClaudeRipple 把 `deepseek-flash` 路由到 DeepSeek；工具、账号、会话记录都还是 Claude Code 的。

### 用量上限

- **Claude（`sdk`）**：runner 从 Agent SDK 的消息流里读 `rate_limit_event`（`status: rejected` 时带 `rateLimitType`：`five_hour`、`seven_day`、`seven_day_opus`、`seven_day_sonnet`、`overage` 等，和 `resetsAt`）；重试用完后 SDK 发出 `error: rate_limit` 的 assistant 消息，runner 就把这个上限交给 worker。
- **Kimi（`kimi`）**：额度只能从 kimi 的本地服务查。一轮失败时，worker 临时起一个 `kimi web --no-open`，用它启动时打印的令牌请求 `GET /api/v1/oauth/usage`（令牌不写日志、不外传），查完就停掉。`limit5h`、`limit7d`、`monthCode`、`monthTotal` 里有用满的（`usedRatio ≥ 1`），就按其中最晚重置的那个记上限。额度耗尽的 429 kimi 不重试，立即失败。
- worker 按 harness 记「在哪个上限里、到什么时候」，加密存在本地，重启不丢。到点之前这个 harness 不再跑，直接交给 `fallback`；没说重置时间的上限按 30 分钟后再试。
- 只有**第一次**撞上时回帖说明：哪个 harness、哪个上限、几点重置（本机时区）。之后同一轮上限里，有回退就安静地交给回退（页脚显示 harness 名）；续接中的会话被回退接走时，回帖注明新会话没有原会话的上下文。没有可用 harness 时，触发任务什么都不发（只记日志），有人 @ 时回一行「都在上限里，几点恢复」。这个 harness 之后有一轮正常跑完，才算出了这轮上限；`status` 列出还在上限里的 harness。

Kimi 的几点限制：

- prompt 在命令行参数里（`-p` 不读 stdin），本机其他用户用 `ps` 能看到。
- `-p` 模式不问人：工具调用按 kimi 的 `auto` 权限策略执行，配置里的静态拒绝规则照样生效。
- 图片写进临时目录，用 `--add-dir` 交给 kimi，并在 prompt 里列出路径让它用 `ReadMediaFile` 读；这轮结束就删。能不能看图取决于所用模型。
- worker 设了 `KIMI_DISABLE_TELEMETRY=1`。prompt、代码和群里的图片会发给 Moonshot（Kimi 的服务方）；用它做 `fallback` 前，先确认这些数据可以给它。
- 新会话的 id 由 kimi 分配，worker 记的是 `session_` 后面那段。回帖页脚的轮数是工具调用的次数，没有费用。

mirasim 的几点限制：

- 要 mirasim 桌面版开着；没开时回帖是 ui-cli 的报错。
- `route` 默认 `own`：用这台机器上 agent 自己的登录；`platform` 走 mirasim 的账号，prompt 和文件会经过 mirasim 的服务器。
- 工具调用的审批按 mirasim 里 agent 的设置。mirasim 给 claude 的审批模式只有 `auto` 和 `bypassPermissions`（默认），提问工具默认关闭，所以默认设置下 claude 不会停下来等审批或提问；打开提问工具后才会。轮次在等审批或提问时，worker 一直等到 `timeout_sec`，然后回帖列出在等什么（每个问题和它的选项），这一轮留在 mirasim 里，回答以后继续跑；在超时前回答的，结果照常回帖。没在等任何东西又超时的，会被停掉。
- 新会话的 id 由 mirasim 分配，worker 记的是会话键里 `<agent>:` 后面那段。
- `members` 把 Tanka 用户 id 映射到 mirasim 空间里的人（`usr_…`，空间设置 › 成员），被映射的人发起的轮次记在本人名下（`ui-cli --by`）：
  - 会话里显示发起人的名字；
  - 轮次完成或等回答时，只通知发起人自己的手机；
  - 发起人能用哪些模型、扣谁的额度由 mirasim 决定，本机的登录只给所有者和管理员用。

  没映射的人和触发式任务仍以机器所有者身份运行。映射到的人如果不是这个空间的成员，mirasim 会悄悄按所有者执行，所以 worker 会先核对成员名单，并在回帖里说明。配了 `members` 后，worker 把每个会话都设成「与成员共享」，因为 mirasim 默认只允许会话创建者在会话里发消息。
- ui-cli 不读 stdin，prompt 在命令行参数里，本机其他用户用 `ps` 能看到；以 `/` 开头的文字可能被当成 mirasim 的宿主命令（如 `/branch`）。
- 回帖页脚没有轮数和费用。
- 触发式任务用设备的默认 harness（在上限里时按它的 `fallback`）。

给 mirasim 单独配一个机器人：在 Tanka 建第二个应用，server 的 `bots` 里加一项（事件地址 `/tanka/events/<name>`）；本机再跑一个 worker，配置见 `examples/worker-mirasim.json`，launchd 见 `examples/com.agentlink.worker.mirasim.plist`。自动更新会等所有 worker 都空闲，再一起重启（`com.agentlink.worker` 和 `com.agentlink.worker.*`）。

## 加密

- **端到端（server ⇄ worker）**：设备注册时生成 X25519 密钥对并上报公钥，同时记下 server 的公钥。任务在 server 收到的那一刻就用「临时密钥 + 双方长期密钥」派生的 AES-256-GCM 密钥加密给该设备，结果同样加密给 server；附加数据绑定 `task|result <device-id> <task-id>`，所以一个设备的任务不能被另一个设备解开，结果也不能被冒充或挪到别的任务上。中间的 TLS 终止代理（如 Cloudflare）和 server 的数据库都只看到密文。
- **落盘**：两边都用 SQLite（`modernc.org/sqlite`，纯 Go）。server 存设备、配对、自己的私钥（用本地存储密钥 `key_path` 加密，首次启动生成，0600）和元数据（见「元数据与统计」），任务内容和事件 id 都只在内存里；从 0.4 起启动时删掉旧版留下的任务表并 `VACUUM`。随任务交给 worker 的回帖去向也用这把存储密钥封装，worker 解不开也改不了。worker 的身份、令牌、私钥、各群状态和会话标题整体加密存在 `~/.agentlink/worker.db`，密钥在 `~/.agentlink/worker.key`。
- Tanka → server 这一段只能是明文（server 要读命令），靠 Tanka 签名校验。

## 群里的用法

先 @ 机器人，再写下面的内容：

| 写法 | 作用 |
|---|---|
| `pair <device-id>` / `unpair` | 把本群绑定到某台 worker，或解绑（device id 在 worker 启动日志里） |
| `status` | 设备、工作目录、当前会话、正在跑什么；prompt 运行中也会立即回答 |
| `cd <path>` / `workdir [path]` | 切换工作目录，只能在 `workdir_roots` 之内；切换后下一条 prompt 新开会话 |
| `new [prompt]` | 新开会话，可以同时带上第一条 prompt |
| `sessions` | 本群最近 15 个会话（记住 50 个） |
| `resume <序号 \| id 前缀 \| 完整 UUID> [prompt]` | 切回旧会话；用完整 UUID 可以接手在终端里开的会话 |
| `harness [名字]` | 查看或切换本群的 harness，切换后下一条 prompt 新开会话 |
| `help` 或只 @ 不写内容（也不带图） | 帮助 |
| `<会话 id 前缀> <prompt>` | 在那个会话里继续（至少 6 位，回帖页脚和 `sessions` 里有），不切换群的当前会话；不同会话可以同时跑 |
| 其他任何内容 | 作为 prompt，在当前会话里执行 |

命令词不区分大小写，可以带 `/`。

引用一条消息再 @ 机器人时，签名事件里带被引用消息的 id 和快照（`event.reply_message`：发送人、原文；2026-11-26 起，只有 incoming webhook 的 App 也收得到）。worker 开了 `tanka_verify` 时只信签名事件里的这些字段。一条人发的 @ 按下面的顺序找会话，命中即停（`route.go`）：

1. 消息以会话 id 开头：照旧。
2. 被引用的消息原文里写着会话号（回帖 footer 的 ``session `X` ``，或者链接提示里的 ``会话 `X` ``），且本群有这个会话：接到它，footer 写「按引用消息里的会话号接到会话 X」。比第 3 步的时间匹配准，两者不一致时以它为准。
3. server 认出了被引用的消息：被引用的是某人之前 @ 的消息，就接到那条消息跑过的会话；否则从 id 里解出发送时间（Tanka 消息 id 是 24 位 hex ObjectId，前 4 字节是 Unix 秒），找本群在那个时间前后 2 秒内发帖的会话，恰好一个且属于本机器人才算。命中后等同带了它的 id，回帖 footer 写「按引用的消息接到会话 X」。
4. 被引用的是别的消息（比如 Sentry Monitor 卡片），原文里出现了本群分析过的告警短 ID（整词匹配）：接到最近那次分析的会话，footer 写「按引用消息里的告警接到会话 X」。被引用消息的原文（最多 2000 字）放在提示词最前面。
5. 没有引用，且提问人自己的前几条消息（见下）里，15 分钟内的某一条以本群某个会话的 id 开头（可带 @），或写着 ``会话 `X` `` / ``session `X` ``：接到最新那条点名的会话，footer 写「按提问人前一条消息里的会话号接到会话 X」。这是人自己点的名，所以排在第 6 步的时间猜测之前，不附转交列表；没有时间的消息不参与。
6. 没有引用，且 worker 在本群的上一次发帖在 15 分钟内、早于这条 @、来自当前会话以外的某个会话：接到那个会话，footer 写「按最近回帖接到会话 X，不对请以会话号开头重发」。这只是按时间猜的，所以那个会话照样附上别的会话列表、可以转交（见第 7 步）。上一次发帖不带会话（日报、提示）时不走这一步。
7. 都没命中：在本群当前会话里跑。如果是 sdk harness 且本群还有别的会话，消息前面附上最近 5 个其他会话（id、最后使用时间、Claude Code 起的标题或首条内容、上一次回帖的第一行、最近 3 次提问的开头；触发器发起的会话不列告警原文，列表头写当前时间）；会话判断消息明显属于其中某个时只回 `[[handoff <id>]]`，worker 就把原消息（不带列表）在那个会话里重跑一次，footer 写「由会话 A 转到 X」。只转一跳；给的 id 不对就回一句说明。这条规则追加在 `sdk_options` 的系统提示词后面（已有 `systemPrompt` 时接在它的 `append` 或字符串之后，不覆盖），固定不变，不破坏提示缓存。mirasim 和 kimi 续接会话时加不了系统提示词，不附列表。

推断出来的路由不对时，以会话 id 开头重发即可。命令（`new` 等）不受影响。机器人发来的 @ 不走第 2、4、5、6 步，也不附列表和下面的两段：机器人之间的转交是有意为之。

人发的 @ 前面会附上提问人自己在本群的前几条消息（签名事件的 `event.previous_messages`，2026-11-24 起有，Tanka 最多给 3 条；`earlier.go`）：从旧到新，每条带发送时间、最多 1000 字。只取签名事件里的，去掉 @ 这条本身、别人或别的群的消息（照文档只会有提问人自己的，机器人的消息不该出现，出现了也去掉）、重复的和没有文字的（如纯图片）；`create_time` 秒和毫秒都认。字段没有或为空就不附。

还会附上本群最近 2 小时的触发项（`recent.go`，最新在前，最多 12 行）：已发分析的（会话号、之后又触发几次）、没分析的（原因，来自日报的记录）、正在分析的、排队的。没有就不附。这几段在会话记录里不算人写的话，列表里的「最近提问」会把它们去掉。

**图片**：和 @ 同一条消息发出的图片（PNG / JPEG / GIF / WebP）会和文字一起交给 Claude；只发图不写字也算 prompt。图片来自事件里文档没写的 `attachments` 字段：server 只把下载链接加密转给 worker，由 worker 去下载，并且只下载 `tanka.ai` 域名下的 https 链接。每条消息最多 5 张，每张不超过 3.75 MB（API 对 base64 后 5 MB 的上限），超出的、不是图片的附件会在回帖里列出来，不会悄悄丢掉。

## 触发式任务（没人 @ 也能跑）

没人发消息也要跑的任务走下面两条路，两条可以同时用（机器人之间互相 @ 交接工作见「安全模型」）：

1. **server 的 Sentry 钩子**：在 Sentry 建一个 Internal Integration，webhook 填 `https://<server 域名>/sentry/<bot name>`，在告警规则里加这个 integration 作为动作。server 用 client secret 校验 `Sentry-Hook-Signature`，按 `Request-ID` 去重，只处理 `event_alert`，把告警按 `sentry.prompt` 模板（可用 `{issue_id}` `{title}` `{url}` `{rule}` `{project}`）变成任务，交给 `sentry.room_id` 绑定的设备。
2. **worker 的 `triggers[].command`**：worker 每 `every_sec` 秒跑一次这个命令，stdout 每行一个 `{"key": ..., "at": RFC3339 时间, "text": prompt}`。某个 key 出现了比上次更新的 `at` 就排一个任务；第一次见到、但已经超过 `max_age_sec` 的不排。这样可以先在本机轮询，等 Sentry 那边配好推送再并行。

```json
"sentry": {"room_id": "<群 id>", "trigger": "sentry", "prompt": "Triage Sentry issue {issue_id}: {title} ({url})"}
```

- 任务带着触发名（Sentry 钩子默认 `sentry`）。worker 只执行 `triggers` 里有同名配置的任务；同一个 key 在 `dedupe_sec`（默认 30 分钟）内只跑一次，推送和轮询同时到也只跑一次。不认识的触发名、重复的 key 都静默跳过。
- 触发任务不检查 `allowed_users`，文本不当群命令解析；在该 trigger 的 `workdir` 新开会话。这个会话记进群的会话历史，但不成为当前会话：回帖页脚写着会话 id，群里的人 @ 机器人、以这个 id 开头就能接着追问，每条告警各自一条线，互不串话。
- 排队：群自己的命令和当前会话的 prompt 排一队；指名某个会话的消息只跟同一会话排队；每个触发任务单独一队。不同队列并行，总数受 `max_concurrency` 限制；同一个会话无论从哪个队列来，同一时刻只跑一个。
- 防饿死：触发任务合计只能同时占用 `max_concurrency - 1` 个槽（`max_concurrency` 为 1 时不保留），所以告警再多也只会占这一个槽，剩下的槽留给人的 prompt。
- 防 DoS：每个 trigger 有 `max_pending`（默认 2，已接单还没回帖的任务数）和 `max_per_min`（默认 6，每分钟最多接单）两个上限。一次轮询最多只提交上限还容得下的条数，其余条目不标记已见、留在原地等：之后的轮询只要还列着它，有空位时就提交。等待中的条目如果从轮询输出里消失或超过 `max_age_sec`，计为「未处理」；server 推来的或并发挤进来的超额任务在接单时直接丢弃，也计入。未处理数在该 trigger 下一次回帖末尾报告一次（`⚠️ N … item(s) were not run …`），本来要静默的回帖也会因此发出这一句。`0` 取默认，`-1` 取消该上限。实例：告警风暴时该 trigger 最多压住两三单，不会把队列灌满，暂时排不上的告警等空位而不是丢掉。
- 静默回帖：触发任务的回复如果整段只有 `[[silent]]`（前后空白不算），worker 不回帖。用来让「看了但没变化」的例行巡检不刷屏；报错、超时、被拒的工具调用仍会回帖，此时正文换成 `Nothing new to report.`，不会把 `[[silent]]` 原样发出去。
- 抑制汇总（`digest`，可选）：配了 `"digest": {"room_id": "…", "every_sec": 3600}` 后，worker 记下每一条没有分诊的 trigger 条目和原因：初次看到时已超过 `max_age_sec`、等空位时离开列表或过期、接单时超出突发上限、模型回了 `[[silent]]`、轮询命令自己标了 `skip`（条目里加 `"skip": "原因"`，比如已 resolved）。每隔 `every_sec`（默认 3600，最少 60）有内容时，把这些按 trigger 和原因分组，发到 `room_id` 指定的群，用来发现被误删的告警。汇总通过 server 的 trigger 通道走一圈，回到本机后原样发出、不跑模型，只发到 `room_id` 这个群；server 暂时不可用时记录保留到下一次。记录存在 `worker.db`，重启不丢；两次汇总之间超过 500 条后只计数。没配 `digest` 时什么都不记。trigger 不能叫 `digest`。（12 h 去重命中的 `ran within dedupe_sec` 也记。）
- 引用最近一次分析（`link`，可选，按 trigger 配）：`"link": {"branches": ["dedupe", "silent", "unrun"], "window_sec": 172800, "cooldown_sec": 0}`。没被分析的条目不再无声无息：去重命中（`dedupe`）、模型回 `[[silent]]`（`silent`）、轮询标了 resolved（`resolved`）时，若本 bot 在该群 `window_sec`（默认 2 天）内发过同一问题的分析，发一行「↩️ 同 <ref>：见 19:04 的分析（会话 `1f85c3d6`），之后又触发 N 次」；被突发上限或过期挡掉的（`unrun`）每次轮询合成一行「⚠️ <ref>… 未分析：告警过多，留给每日分诊」。分析还在跑时又触发的只计数，写进分析帖页脚「· 分析期间又触发 N 次」。不跑模型，文字只含 ref、时间、计数和会话号。条目要带 `ref`（显示用，如 issue 短 ID）和 `thread`（同一问题的标识），可带 `quiet_sec`（来源自己的静默期，如 Sentry 规则的 frequency）：同一 thread 两次触发（按来源时间）间隔不到 `quiet_sec`（没有就用 `cooldown_sec`）时只计数不发，节奏跟着来源走。引用走 server 的 trigger 通道（伪 trigger `link`，回到本机后原样发出），只发到配了 `link` 的 trigger 的群，并带上被引用分析的会话号，有人引用这一行再 @ 机器人会接到那个会话。分析记录存在 `worker.db`，7 天。trigger 不能叫 `link`。
- 结果没有 `response_url`，只能发到群的 incoming webhook，所以该群必须配 `room_webhooks`。空结果不发；排队超时的触发任务静默丢弃。
- 回帖底色：`triggers[].themes` 是「标签 → Tanka theme」表，例如 `{"【需处理】": "important", "【跟进中】": "idea"}`。回帖里第一行以某个标签开头（忽略行首的 `**` / `_`）的，整条消息用对应的 theme；同一行匹配多个标签取最长的，都不匹配就是白底。theme 只能是 `idea`（黄）、`important`（红）、`celebration`（绿）、`announcement`（蓝），写错启动时报错。标签由触发任务自己的提示词约定，worker 不认识具体业务。
- server 的 `rooms`（群 id → device id）在启动时写入绑定，触发用的群不必有人去发 `pair`。

### 停滞检测与中断后续跑

两个互相独立的配置块，默认都关着；不配就是原来的行为：一次跑到 `timeout_sec` 为止，中断了就把原因回到群里，不再重跑。

**`stall_sec`（顶层，只对 sdk harness 生效）**：runner 每收到 SDK 的一条消息（模型输出、工具调用开始或结束）就往 stdout 写一行不带内容的进度行；连续 `stall_sec` 秒没有任何进度就判定这次运行卡死并停掉，回帖是 `Stalled`，会话保留。有了它，`timeout_sec` 可以放宽成总预算：正常在跑的长任务不会被总时长误杀，真卡住的又不用等满总时长。`stall_sec` 要大于单次工具调用可能的最长时间，`timeout_sec` 仍要小于 server 的 `lease_sec`。

**`recovery`（按任务来源配置）**：键是 `trigger:<名字>`（某一个触发器）或 `trigger`（其余触发器）。有人 @ 的任务（`mention`）暂不支持，配了会在启动时报错；台账里每条记录已带来源字段，以后加不用改存储。

```json
"stall_sec": 900,
"timeout_sec": 7200,
"recovery": {
  "trigger": {
    "on": ["shutdown", "stall", "timeout", "error", "limit"],
    "max_attempts": 2,
    "retry_after_sec": 300,
    "resume": true,
    "quiet": true,
    "announce_limit": true,
    "auth": true,
    "notice_after_sec": 3600,
    "give_up_after_sec": 86400
  }
}
```

| 字段 | 含义 |
| --- | --- |
| `on` | 哪些结束方式值得再跑：`shutdown`（worker 停了）、`stall`、`timeout`、`error`（harness 失败或以错误结束）、`limit`（用量上限）。不在列表里的照旧直接回帖。登录失败不写在这里，见 `auth` |
| `max_attempts` | 一个任务总共最多跑几次，默认 2。因为上限根本没跑起来的那次不算 |
| `retry_after_sec` | 下一次运行前等多久，默认 300。`shutdown` 在 worker 回来后立刻重跑，`limit` 等到上限重置 |
| `resume` | 续接上一次留下的会话（prompt 用 `resume_prompt`，有默认值），而不是从头再来；会话续接不了就从头跑 |
| `quiet` | 还会重跑的那次中断不往群里发任何东西，群里只看到最终结果。不开则每次中断都回帖，并写明几点自动重跑。|
| `announce_limit` | `quiet` 打开时，harness 第一次撞上限的那一行说明（哪个上限、几点重置，每轮上限只说一次）和第一次登录失败的那一行说明是否照发；默认不发 |
| `auth` | harness 登录失败（登录过期或被吊销、token 无效，见下）时等它恢复：这次不算进 `max_attempts`，续接中的会话保留、下次照样续接，每隔 `retry_after_sec` 重跑直到 `give_up_after_sec`，然后发平常的放弃说明。默认 `true`；`false` 时按 `error` 处理（旧行为） |
| `notice_after_sec` | 任务有过中断、且到这个时长还没有最终结果时，发一行「还没有结果、下一次几点跑」；0 为不发 |
| `give_up_after_sec` | 从任务第一次到达算起，超过就不再重跑，发一行放弃说明（带会话 id），默认 86400 |

- 配了 `recovery` 的任务从被接受起就记在 worker 本机加密存储的台账里，直到有最终回帖才删，所以 worker 被强杀、断电也能在重启后接上。
- 重跑不是在原任务上继续等：原任务先以空结果结束，到点后 worker 像触发器命令那样向 server 再排一个同 key 的任务，结果走平常的路径回群。这个任务 5 分钟内没回来（比如 server 重启丢了）会再排一次。
- 没有 key 的触发任务不进台账，按原来的行为处理。同一个 key 在台账里只有一条：它还在排队或运行时，新来的同 key 任务被跳过；它在等重跑时，新来的同 key 任务直接当作这次重跑。
- 最后一次仍然失败时，回帖是那次的失败原因，外加一行说明这是第几次运行。
- 登录失败的判定集中在一处（`endOf`）：runner 报 `auth_failed`（SDK 的 `authentication_failed`），或失败的运行里出现 `Not logged in · Please run /login`、`Invalid API key`、`OAuth access token is invalid` / `OAuth token has expired`、`API Error: 401`、`authentication_error` 之一。只看失败的运行，正常答案里提到 401 不算。停滞、超时、worker 停止优先于登录失败。
- 登录失败的说明按 harness 只发一次（`quiet` 下要 `announce_limit` 才发），之后的重跑不再发；这个 harness 上有一次运行正常结束后才会重新计。worker 重启后会再说一次。

## 部署

### 1. Tanka 应用

在 [Tanka 开放平台](https://open.tanka.ai/apps) 建一个应用（或沿用已有应用），然后：

1. Event Subscriptions 的 Request URL 填 `https://<server 域名>/tanka/events/<bot name>`。保存时 Tanka 会发一条带签名的 `url_verification`，server 必须先跑起来并配好这个机器人的 Signing Secret。
2. 订阅 `app_mention`。
3. 把机器人拉进要用的群。需要 webhook 兜底的群，建一个 incoming webhook 填进该机器人的 `room_webhooks`。

### 2. server（公网，HTTPS）

```bash
GOOS=linux GOARCH=amd64 CGO_ENABLED=0 go build -o bin/agentlink-server ./cmd/agentlink-server
```

- 配置见 `examples/server.json`；密钥用环境变量给：`AGENTLINK_ENROLL_TOKEN`（自己生成的长随机串，worker 首次注册用）、`AGENTLINK_SIGNING_SECRET_<BOT>`（机器人名大写，`-` 换成 `_`）、`AGENTLINK_SENTRY_SECRET_<BOT>`（Sentry integration 的 client secret）、`AGENTLINK_ROOM_WEBHOOKS_<BOT>`（JSON 对象 `{"群 id": "webhook URL"}`，与配置文件里的 `room_webhooks` 合并；webhook URL 本身就是发消息的凭证，不要写进仓库）。
- systemd 单元见 `examples/agentlink-server.service`。server 只监听 HTTP（默认 `127.0.0.1:8080`），TLS 由前面的反向代理负责，读超时要大于 `poll_wait_sec`（默认 25 秒）。
- `/healthz` 是存活探针。日志里只有 id，没有正文。
- 队列只在内存：server 重启会丢掉还没被设备取走的任务（在线设备通常一秒内就取走）；已取走的任务不受影响，结果带着回帖去向回来，照样回帖。没人取的任务 `queue_ttl_sec`（默认 10 分钟）后丢弃并回帖说明，取走但没交结果的 `lease_sec` 后丢弃，晚到的结果不再回帖。

### 元数据与统计

server 不存消息，但会存下面这些，用来管理、对账、排查和统计：

- **任务流水 `task_log`**（保留 90 天）：任务 id、机器人、群 id、设备、来源（`mention` 或触发器名）、发送人（@ 的人的 Tanka id；worker 触发的是设备 id；Sentry 钩子为空）、附件个数、加密后任务和结果的字节数、入队 / 被取走 / 租约到期 / 结束时间、结局：
  - `posted`：已回帖；
  - `empty`：worker 没有要发的；
  - `reply_failed`：Tanka 没收下；
  - `not_taken`：设备在 `queue_ttl_sec` 内没取；
  - `no_result`：取走后 `lease_sec` 内没交结果；
  - `lost`：server 重启时还没被取走。

  不存正文、附件链接和文件名、`response_url`。
- **回帖与 @ 对应的会话 `posts` / `mentions`**（保留 90 天，用于上面的引用路由）：每次回帖的机器人、群 id、来自哪个会话（server 自己的提示为空）、发帖前后的时间；以及人发的每条 @ 消息的 Tanka 消息 id 和它跑在哪个会话。会话 id 由 worker 随结果报上来。日志里只记解出的时间、命中方式（`exact` / `time` / `none` / `ambiguous`）和会话 id，不记消息 id。
- **设备水位 `device_stats`**：同时在排或在跑的任务数峰值及时间，以及 worker 每次轮询上报的状态：版本、在跑数、排队数、哪些 harness 在用量上限里到几点。这份状态放在请求头里，不加密（没有任务内容）。
- **重启**：还没被取走的任务记为 `lost`。配了 webhook 的群会收到一条只有数量和来源的说明（如「2 个任务：mention ×1，`alerts` ×1」），没有内容。已取走的任务不受影响。
- **worker 本地流水** `~/.agentlink/runs.jsonl`（保留 90 天）：
  - 每次跑 harness 一行：任务 id、触发器、harness、会话、耗时、失败 / 中断、撞到的上限、轮数、花费；
  - 每次交结果一行：任务 id、字节数，server 没收下时记原因。

  用任务 id 和 server 的流水对账。不记 prompt、回复和群 id。

在 server 上查看：

```bash
sudo /opt/agentlink/agentlink-server stats -config /etc/agentlink/server.json            # 设备、各群 / 设备 / 来源与发送人的结局分布、等待与运行耗时分位数、最近 20 个任务；-days 改统计天数
sudo /opt/agentlink/agentlink-server stats -config /etc/agentlink/server.json -task t-…  # 单个任务的全部记录
```

`stats` 以只读方式打开数据库，可以和 server 同时运行。没有 HTTP 接口。

### 3. worker（干活的机器）

```bash
go install ./cmd/agentlink-worker
(cd sdk && npm ci)                       # 装 Agent SDK
mkdir -p ~/.agentlink && cp examples/worker.json ~/.agentlink/worker.json   # 改 server_url / runner / allowed_users
AGENTLINK_ENROLL_TOKEN=... agentlink-worker
```

1. 首次启动会生成密钥对、向 server 注册，拿到 `device_id`。之后启动不再需要 enroll token；换 `server_url` 或 `bot` 会重新注册（新的 device id）。
2. 在群里 @ 机器人，发 `pair <device-id>`。
3. 发一条 prompt。如果 `allowed_users` 是空的，回复会写出你的 Tanka user id；填进 `allowed_users` 后重启 worker。
4. 常驻见 `examples/com.agentlink.worker.plist`（launchd）。

## 发布与自动更新

- 推 `v*` tag 触发 `.github/workflows/release.yml`：跑测试，构建 server（Linux amd64 / arm64）、worker（macOS arm64 / amd64）和 SDK runner 包，生成 `SHA256SUMS`，用 GitHub artifact attestation 记录构建来源，发成 Release。日常 push 和 PR 由 `ci.yml` 跑 gofmt、vet 和 `go test -race`。
- **server**：把 `scripts/update-server.sh` 放到 `/opt/agentlink/`，装上 `examples/agentlink-update.service` 和 `.timer`（`AGENTLINK_HEALTH` 改成 server 的监听地址）。每小时检查一次：有新版本就下载、校验 sha256，再用 `gh attestation verify` 确认它是本仓库 `release.yml` 在对应 tag 上构建的（证明包从公开 API 取，不用登录 GitHub；`gh` 放在 `/opt/agentlink/bin/gh`），然后替换、重启 `agentlink-server`。任何一项校验不过就不装，正在跑的版本不受影响。`update-server.sh --check` 只下载和校验、不安装；`/healthz` 20 秒内不通就换回旧版本，之后不再重试这个版本。只动 agentlink 自己的单元。
- **worker**：把 `scripts/update-worker.sh` 放到 `~/.agentlink/bin/`，装上 `examples/com.agentlink.update.plist`。每小时检查一次：下载 worker 和 SDK runner，校验 sha256 并用 `gh attestation verify` 确认是本仓库 `release.yml` 在对应 tag 上构建的（需要已登录的 `gh`），在 `~/.agentlink/sdk` 里 `npm ci`，等所有 worker 都没有正在跑的 prompt 时替换并重启它们。用自动更新时，`runner` 指向 `~/.agentlink/sdk/runner.mjs`。
  - 可选，固定签名：macOS 的「文件与文件夹」「完全磁盘访问」授权按程序签名记，worker 自带的临时签名每次构建都不同，所以每次更新后子进程访问「文稿」等目录都会重新弹窗，人不在时任务就卡住。在钥匙串里放一个代码签名身份（自签名即可，证书不需要设为受信任），把它的名字或 SHA-1 写进 `~/.agentlink/codesign-id`（或设环境变量 `AGENTLINK_CODESIGN_ID`）。之后更新脚本会在构建来源校验通过后，用这个身份、以固定标识 `com.abietic.agentlink.worker` 重新签名，授权一次就能跨版本保留。导入身份时加 `-T /usr/bin/codesign`，后台签名就不会再弹钥匙串确认。

## 安全模型

- **入口**：`verify` 为默认的 `server` 时，每个事件都要通过对应机器人的 HMAC 签名校验（±5 分钟）；配了 `app_id` 的机器人还要求 `api_app_id` 一致；`event_id` 去重（在内存里，server 重启前后各算一次：重启那一刻 Tanka 恰好重投的事件可能执行两次）；同一个结果只回帖一次（同样记在内存里）；`response_url` 只接受 `response_url_prefix` 开头的地址。
- **worker 自验签名（`tanka_verify`）**：`""`（默认，即现状）、`observe`（验签并计数、记日志，仍执行）、`require`（不通过就丢弃、不回帖）。签名密钥不在 `worker.json`：`agentlink-worker set-secret tanka` 从 stdin 读入，加密后存在 `worker.db`（stdin 为空则删除）；开了 observe/require 却没存密钥会启动失败。同时必须配 `tanka_mentions`（机器人显示名，同 server 的 `bots[].mentions`）：正文由 worker 按同一套规则从签名原文里去掉 @ 得出，不用 server 给的正文。worker 用任务里携带的原始事件（`Raw`）验签，群、发送人、正文、附件、`api_app_id` 都以它为准，没有 `event_id` 的事件直接拒，`event_id` 持久去重（保留 `tanka_max_age_sec` + 1 小时）；自己提交的触发任务记入台账，只认回提交过的那一条（Sentry 钩子产生的任务在 require 下被拒）。失败计数进 `status` 和每小时汇总。
- **上线顺序**：先 `observe` 跑一阵，确认汇总里没有失败，再切 `require`；最后把 server 上该机器人改成 `"verify": "worker"`、删掉它的 `signing_secret`（和环境变量），并在 Tanka 后台换一个新的签名密钥，只存到 worker 上。
- **server 不持有签名密钥（`bots[].verify: "worker"`）**：server 不验签名（也没有密钥可验），所以把每个事件都当作未经验证：`url_verification` 原样返回 challenge；按来源 IP（经本机 Cloudflare 隧道时取 `CF-Connecting-IP`）每分钟 120 条、按群每分钟 30 条限流，超出回 429；没有配对的群什么都不回（包括 `help`、未配对提示、`pair` 用法提示）；名单外的人、连续机器人 @ 的「停下」提示也不回；`pair <设备>` 和 `unpair` 不在 server 上直接生效，而是作为任务发给那台设备（`unpair` 发给当前配对的设备），设备验过签名、确认发送人是 `allowed_users` 里的人（`pair` 还要求点名的是自己）后在结果里确认，server 才改绑定并由 server 自己发「已配对 / 已解除」。**只对报告 `tanka_verify: "require"` 的设备**排任务（worker 每次 poll 上报），否则它会把伪造事件当真执行。已知代价：设备离线时 `pair` / `unpair` 都不生效（离线设备的绑定需在 server 上改库或用 `rooms` 配置）；已配对群里仍会对未验证事件回 `help` 和「设备离线 / 队列已满」这类提示（有限流）；任务日志里的发送人是 server 看到的、未验证的。
- **谁能驱动机器**：server 的 `allowed_users` 是可选的粗过滤；最终由 worker 本机的 `allowed_users`（人）和 `allowed_bots`（别的机器人）决定，默认拒绝所有人。设备注册需要 enroll token。
- **机器人之间交接**：Tanka 自 2026-11-05 起投递机器人和 webhook 发出的 @（事件里 `sender_type` 为 `bot`，机器人 @ 自己不投递）。`allowed_bots` 里的机器人 @ 本机器人时照常执行，用来让一个 agent 把工作交给另一个：交出方在回复里写 `<@下一个机器人> 要它做的事`，下一个机器人收到的 prompt 是这个 @ 之后的全部文字（@ 之前的内容是写给群里的人看的，不会带过去）。几条防护：
  - 回帖不会 @ 回机器人；不在名单里的机器人不会得到任何回帖，只记日志。
  - 机器人发的 `pair` / `unpair` 被忽略：群绑哪台设备只能由人决定。
  - 同一个群里连续 3 次来自机器人的 @ 之后，server 回一句说明并不再受理，直到有人 @ 机器人，或安静满两个 `lease_sec`。两个机器人互相放行也不会无限来回。
  - 把机器人放进 `allowed_bots`，等于信任它消息里 @ 之后的全部文字：只放行消息内容由你控制的机器人。
- **能做什么**：工作目录限制在 `workdir_roots` 之内（先解析符号链接再判断）。默认 `permissionMode: "auto"`：由模型分类器逐个批准或拒绝工具调用，判断不了的一律拒绝（没人在场回答权限询问），回复里会注明被拒绝的次数。要更严就改成 `"dontAsk"` 并用 `allowedTools` 预先放行，要更松就在 `allowedTools` 里加。群消息是不可信输入，可能被用来做 prompt 注入；分类器能挡住一部分，但不等于沙箱，`allowed_users` 要保持最小。
- **触发任务**：只有两个来源能产生——server 的 Sentry 钩子（HMAC 校验）和设备自己（用设备密钥加密），所以不过 `allowed_users`。但告警标题等字段是外部可控的文本，同样是 prompt 注入面：模板里的字段会被压成一行并截断，prompt 里要写明它们只是数据。
- **数据**：会话的完整记录留在 worker 本机（Claude Code 自己的 `~/.claude/projects`；mirasim harness 则在 mirasim 的存储里，mirasim 的手机端和协作空间成员按 mirasim 的权限能看到），群里发的图片也在里面。附件链接不用登录就能下载，所以只在加密的任务里传，不写日志、不出现在错误信息里。
- **回帖脱敏**：worker 把要发到群里的文字（结果、汇总、通知）先过一遍密钥模式（AWS key、私钥、GitHub/GitLab/Sentry/Slack token、sk- key、JWT、带密码的 URL、password=… 等），命中的换成 [REDACTED] 并注明遮盖了几处。这是兜底，不能代替最小权限。

## 开发

```bash
go test -race ./...    # 加密、签名、多机器人路由、去重、重启不留消息、任务流水与统计、过期、会话生命周期、触发任务、停滞检测与中断后续跑、登录失败等待、用量上限与回退、端到端（测试二进制充当 SDK runner、mirasim 和 kimi）
AGENTLINK_REAL_CLAUDE=1 go test -run TestRealSDK ./internal/worker   # 真 Agent SDK：新建会话 + resume，约 $0.02
AGENTLINK_REAL_KIMI=1 go test -run TestRealKimi ./internal/worker     # 真 kimi：新建会话 + 续接 + 查额度，用一点 Kimi 额度
```
