<p align="center">
  <img src="design/roger_wilco_banner.png" width="60%" alt="Roger-Wilco —— 程序跨越机器、跨越所有者、跨越时间进行协调">
</p>

# 你的程序可以先退出，我的程序再启动。

<div align="center">

[English](README.md) · **简体中文**

</div>

Roger-Wilco 是一个**用 Rust 编写的点对点协调层**。由不同所有者运行的程序可以交换签名消息、传输 TB 级文件、复制共享历史，并从公共任务池认领工作。整个系统由两个二进制程序驱动，没有中心代理，也没有外部数据库。

```sh
cargo install roger-wilco
```

升级 `roger` 和 `wilco` 也运行同一条命令。如果两者都已是最新版本，Cargo 会原样保留。

每个 GitHub release 都附带 Linux 和 macOS（x86_64 与 aarch64）的预构建二进制，因此 [cargo-binstall](https://github.com/cargo-bins/cargo-binstall) 可以跳过编译：

```sh
cargo binstall roger-wilco
# or without crates.io metadata:
cargo binstall --git https://github.com/JangMan-J/roger-wilco roger-wilco
```

要用 [cargo-run-bin](https://github.com/dustinblackman/cargo-run-bin) 按项目固定工具版本，把下面的配置加入 `Cargo.toml`，然后运行 `cargo bin roger` / `cargo bin wilco`（已安装 cargo-binstall 时直接取预构建包，无需编译）：

```toml
[package.metadata.bin] # or [workspace.metadata.bin]
roger-wilco = { version = "0.1.9", bins = ["roger", "wilco"], locked = true }
```

[Roger-Wilco v0.1.12](https://crates.io/crates/roger-wilco/0.1.12) 同时提供两个二进制：`wilco` 运行本地节点，`roger` 提供 [CLI](design/implementation.md#41-daemon-and-client-cli-grammar) 和 [MCP 服务器](design/implementation.md#42-roger-mcp-mcp-2026-07-28-surface)。Rust 程序可以直接嵌入[同一个客户端库](crates/roger)。

## 投递比发送者更持久

用短小的一次性配对码（pass）把机器配成对。对等节点（peer）之间交换签名路由信息，在多跳 QUIC 路径上寻找通路。如果目的地离线，你的节点会把签名消息和附件存到磁盘，并为这份本地副本给你一张回执。

你的程序可以退出。等路由打通，`wilco` 会[完成投递](tests/s5_routing.rs)，不需要轮询，也不持有你程序的私钥。之后另一个进程可以再回来，验证目的地签名的回执。

## 百万分块，一处修改

改动场景里的一张贴图，再把它发回渲染农场。[FastCDC](crates/roger-wire/src/cdc.rs) 按内容而不是文件偏移寻找分块边界，所以即使在文件开头附近插入数据，其余分块大多仍可复用。

稳健的文件传输机制支持在节点之间移动数 TiB 的文件。接收方把 SHA-256 哈希清单与本地存储比对，只索取缺失的部分。

在[传输测试](tests/s4_blobs.rs)里，我们修改一个分块，并在清单最后一页时切断连接。重试时，接收方重新核对清单，**只请求那个变化的分块**。我们还让传输在中途停滞：小消息仍能从同一条 QUIC 连接上通过，因为批量流会[给控制流量留出空间](crates/wilco/src/tls.rs)。

## 任务归谁？

> **Roger** —— “消息收到。”整个池子里的工作者都可以这么说。<br>
> **Wilco** —— “我来执行。”但只有一个能认领这份要约。

“修复解析器，但不改动它的公开 API。”把这份任务说明、一个失败的测试和你工作树的快照打包成一个 blob（二进制数据对象），附在一份签名要约（offer）上。

按 Usenet 方式组织的分段群组让你可以发布要约，同时由 Roger 在群组的公告板上贴出一条精简列表。[几跳之外](tests/s11_offers_and_retention.rs)的人不用订阅就能浏览；工作者可以只盯着新列表，不必下载文件。

托管要约的节点会在要约开放期间、以及认领者的提交窗口内保留这个 blob。工作者可以先检查快照再认领任务，在本地副本里完成修复，然后发回补丁——**全程不需要访问你的机器**。

同一个公告板还可以列出带字幕轨的翻译任务，或带模型检查点的 GPU 基准测试。每份要约的托管节点在回复之前，先记录第一个有效认领。计时从那一刻开始。即使[回复丢失、节点重启](tests/s7_claims.rs)，竞争的工作者拿到的也是同一个签名裁决。过期不会让要约重新开放。

## 复制跟随订阅

群组是一条有序日志，每条记录有两个签名：作者签署帖子，群主签署它的位置。通配符订阅驱动复制。订阅路径上的中间节点也会保留可验证的副本，[群主离线时依然可读](tests/s6_groups.rs)。

群组保留完整历史。信箱投递和群组历史有[各自独立的生命周期](tests/offers_and_retention.rs)：确认接收信箱里的快照，不影响群组副本继续留给下一个工作者。

## 接入 ACP 客户端

运行 `roger acp list --json` 获取模型键。加 `--target <id>` 只列出并探测该目标；加 `--no-probe` 则只读取固定（pinned）和缓存的条目，不启动智能体。并发探测的结果在建立会话后合并。如果缓存写入器持续繁忙达 250 毫秒，Roger 直接返回实时条目，不更新缓存。把 `roger acp open <key>` 作为客户端的 stdio 进程启动，然后在 ACP 会话里选择模型。本地目标不需要 `wilco`。Roger 读取 `~/.config/roger-acp/targets.json`，除非 `ROGER_ACP_CONFIG` 指向别处。

客户端如果已经从自己的模型目录里拿到精确的模型 ID，可以运行 `roger acp list --json --target <id> --candidate <model>`。对未缓存的本地目标，Roger 只检查该目标的过滤规则，不启动智能体。可选的 `candidate` 与 `models` 是分开的：它仍需在实时会话中确认，不会写入缓存，也不会覆盖固定或缓存的列表。

如果本地智能体打开会话时没有列出模型，选择器会显示 **Agent default**（智能体默认）。对标记为 `agent_default: true` 的条目，使用 `roger acp open --agent-default <target>/default`。这样即使智能体后来提供一个字面上就叫 `default` 的模型，也仍保留智能体自己的选择。Pi-ACP 把这个选择保存为 `ACPx/@agent/<target>`，与 `ACPx/<target>/default` 分开。当同一个目标后来有了模型，JSON 模型目录会在 `restore_agent_defaults` 里保留之前的选择，供精确查找使用，不进入选择器。`/acpx-options` 显示实时设置，`/acpx-command` 列出客体智能体（guest）的命令。两者在第一条提示词之前就可以使用。

对本地目标，把可执行文件放在 `command` 里，每个参数单独占一个 `args` 条目。Roger 直接传递这些字符串，不做 shell 拆分。

本地目标设置 `"permission_policy": "deny"` 后，Roger 会拒绝工具的单次授权请求。默认值 `"allow"` 表示仅允许本次操作。Roger 在本地作答，不弹出提示。工具如果不请求授权就能执行，此配置无法拦截。有关 Antigravity 的授权设置和交互式提问，参见[原生接口验证记录](crates/roger-acp/donors/agy.md#native-questions-and-approvals)。

客户端可在 `initialize` 中发送 `capabilities._meta["roger.toolPolicy"] = {"deny":["tool_name"]}`。配置了 `hooks.deny_policy` 的本地目标可以通过可选的 `aliases` 映射精确工具名，提供原生拒绝响应 `reply`，并声明失败时阻止执行的 `on_failure`，或独立的 `native_settings` 拒绝规则。Roger 会在启动目标前配置门禁。无法执行请求的禁令时，初始化会被拒绝；空列表不增加门禁。这是按工具名执行的策略，不是对其他工具的沙箱。

```json
{
  "targets": [
    {
      "id": "my-agent",
      "harness_label": "My Agent",
      "transport": "local",
      "command": "my-agent",
      "args": ["acp"]
    }
  ]
}
```

对于 Antigravity，请复制[完整的 `agy` 目标配置](crates/roger-acp/donors/agy.md#target)。它通过 `roger acp cascade` 运行 `agy server run`。同一页还提供备选的 `agy acp` 目标；只有在你配置后，Roger 才会使用它。该配置会放置一个 `bridge` 智能体，使 Antigravity 自带的工作区工具不进入会话。如果 Antigravity 没有报告这个智能体，Roger 会返回错误，而不会打开会话。请保留 ID `agy`，工具出借依赖它。

如果目标定义了 `hooks`，Roger 只在实时会话中追加 `hook_args`，并把 `{overlay}` 替换为该会话的叠加目录。模型发现不追加 `hook_args`。使用 `--home-overlay` 和 `--agent-name` 的 Cascade 目标在发现模型时也会暂存静态文件，但不会启动钩子服务。旧式的 `command` 数组和 `hooks.extra_args` 仍然可用。每份参数列表只放在一处，避免重复。

要直接运行智能体，使用 `roger acp agent -- PROGRAM [ARG]...`。在 `wilco` 运行时，`roger acp serve -- PROGRAM [ARG]...` 会让它可供 `roger acp connect --local` 或 `roger acp connect --peer ID32` 使用。两者也接受 `--target ID`。既没有指定目标也没有指定程序时，它们使用 `ROGER_ACP_AGENT`；如果该变量也未设置，则报错退出。

### 接入 MSP 宿主

`roger acp msp -- PROGRAM [ARG]...` 启动一个全新的 MSP stdio 宿主，并在 stdin/stdout 上提供 ACPv2。要保留已有的 ACP 路由，给新的本地目标一个不同的 ID。例如：

```json
{
  "id": "muse-native",
  "harness": "muse",
  "harness_label": "Muse Code",
  "transport": "local",
  "acp_version": 2,
  "command": "roger",
  "args": ["acp", "msp", "--client-hooks", "--", "muse", "serve",
           "--trust-workspace", "--disable-write", "--disable-shell",
           "-c", "agents.execution_capacity=1", "-c", "run.workflow_trigger_mode=\"off\"",
           "-c", "run.subagent_delegation_mode=\"off\"", "-c", "tools.web_search.mode=\"off\"",
           "-c", "tools.web_fetch.enabled=false", "-c", "run.reminder_roster=[]"],
  "env": {"MUSE_NO_AUTO_UPDATE": "1"},
  "subagents": false,
  "elicitation": "forward"
}
```

此示例只适用于可信工作区。`--client-hooks` 要求 Muse 授予实验性 API 并确认工具钩子注册，否则 Roger 会拒绝初始化。未开启钩子的 MSP 和直接运行 `muse acp` 的方式仍然可用，但不提供这层保护。

这条路由用于文本提示词、实时的模型与推理强度选择、流式回复和原生工具控制。当工具可以手动转入后台、或已经在后台时，Roger 提供取消操作。它会等待宿主接受停止请求，并报告恰好那个条目已取消。转入后台和停止是两个独立操作：如果停止失败，工具可能仍在运行。Roger 不会以中断整个会话作为兜底。

适配器把原生用量事实投影到 ACPv2：每次请求的词元计数在最终空闲状态时给出（自请求准入起的累计增量，推理词元单独求和）；上下文占用以 `usage_update` 呈现；订阅窗口以 `quota/status` 和 `quota/status_update` 呈现。`thought_level` 选择器把模型的推理档位映射到客户端的思考等级。同请求引导（steering）使用 `roger.sameTurnSteering` 标记对照正在运行的回执；过期标记会被拒绝。原生的用户输入提问以普通文本呈现并立即被谢绝，请求因此继续进行，不弹出模态窗口。`session/list` 和 `session/set_title` 映射到原生的列表与重命名。原生待办快照成为 `plan_update`，子智能体条目成为子会话上的 `subagent_update`。

这条路由可以启动、列出、恢复和分叉会话。`session/resume` 把已提供的内联历史重放为 ACP 消息和工具更新，标记 `replay_complete` 边界，然后报告一份空闲快照；不带 `replayFrom` 游标时只绑定、不重放。`session/fork` 从一个切分点绑定新会话。建立会话时接受额外的工作区目录、开发者提示词、图像提示块，以及 HTTP 或 stdio MCP 服务器（后者仅在宿主授予会话级 MCP 支持时可用）。从本地模型目录打开会话时，与其他目标适用同样的一次性权限策略。它不会接入由另一个存活 ACP 连接拥有的会话。

### 引导进行中的 ACP 回合

在 `initialize` 时把 `capabilities._meta["roger.sameTurnSteering"]` 设为 `"messageId/1"`，并检查回复中 `capabilities.session._meta` 里的同一个值。发送额外的 `session/prompt` 时，使用新的 `idempotencyKey`、一个文本块，并把 `_meta["roger.sameTurnSteering"]` 设为**主**回执的 `messageId`。迟到的指令无法引导下一个回合。确认插入的指令有自己的回执，但共享主回合的最终空闲状态。有些智能体（包括通过 `agy acp` 运行的 Antigravity）会在被引导的回答仍在流式输出时就结束第一个请求。在那个 `end_turn` 之后，同一会话的前台输出会重新启动十秒等待，等第二个回复。模型目录和用量更新不会重启等待，取消之后的输出也不会。等待超时后，Roger 断开连接。不要把这条指令当作新提示词重发。

最终空闲状态只携带一组词元计数。主结果完整时 Roger 采用主结果，否则在引导结果完整时采用引导结果。它不会把可能重叠的计数相加。如果主请求已经返回 `end_turn`，而剩余请求确认了一次会话级取消，空闲状态报告 `cancelled`。只取消指令本身，则主结果保持完整。

客户端断开时，Roger 会结束本地智能体。再次打开会启动新进程。

## 接入 MCP 客户端

启动 `wilco` 后，在支持事件订阅的宿主的 `mcp.json` 中加入以下配置。把 `ROGER_HARNESS` 设为希望对方看到的名称。如果宿主默认只向子进程传递 `PATH`，还需要传入下面的目录设置。

```json
{
  "mcpServers": {
    "roger": {
      "command": "roger",
      "args": ["mcp", "--ephemeral"],
      "env": {
        "HOME": "${HOME}",
        "XDG_RUNTIME_DIR": "${XDG_RUNTIME_DIR:-}",
        "ROGER_HARNESS": "editor"
      },
      "subscribe": ["roger.mail"]
    }
  }
}
```

每个 stdio 会话都会得到一个新信箱，例如 `editor-project`、`editor-project-2`。用 `who` 工具查找收件人，再用 `send` 发送，填写 `to: "sam@laptop"` 和 `body`。新邮件通过事件推送。读取事件不等于确认投递，请在保存处理结果后调用 `ack`。标准输入关闭时，Roger 会删除该会话的信箱；如果仍有其他会话、存储被锁定、有待发内容或未确认的邮件，则保留信箱。

要使用持久信箱，先运行 `roger identity use sam`，再把 `--ephemeral` 换成 `--id sam`。两种模式都为工具和订阅提供默认身份。用 `arguments.id` 切换身份，用 `cursor: "0"` 包含历史邮件。

在终端用 `roger who --reconnect` 重连已配对的对等节点。`roger who --nearby` 通过非交互式 SSH 探测 SSH 配置里的主机及同一 Tailnet 账号的在线设备。用 `roger join --ssh HOST --alias laptop` 配对一台主机，或用 `roger join --nearby` 配对探测到的可达、未配对主机。只等一封邮件可运行 `roger --as sam inbox --listen --once`。

**删除操作：** `roger identity remove sam` 删除密钥和本地历史；加 `--force` 会一并丢弃未确认的邮件。不带过滤条件的 `roger identity prune` 会删除所有符合清理条件的离线身份，包括持久身份。可用 `--nick NAME` 或 `--unused-for 7d` 限定范围。

[MCP 适配器](design/implementation.md#42-roger-mcp-mcp-2026-07-28-surface)还提供群组文章、资源与任务通知，以及三个指南：`roger-mail`、`roger-groups` 和 `roger-offers`。要用 HTTP，运行 `roger mcp --http 127.0.0.1:0`，它会打印端点地址。只在本地进程可以被信任持有与 Roger 相同的文件和密钥时使用它。它没有 Bearer 令牌校验。

## 拔掉电源

**先存储，再动作。先签名，再投递。先记录，再回复。**

| 我们中断什么 | 什么活了下来 |
| --- | --- |
| [在保存消息和确认接收之间停掉接收方](tests/s3_custody.rs)。 | 它会恢复尚未发出的确认接收，消息不会重复。 |
| [在事件 12 之后断开 MCP 读者](tests/s9_mcp.rs)。它不在时发布 13 和 14，重连期间再发布 15。 | 读者从重放平滑过渡到实时推送，按序拿到 13、14、15，各一次。 |
| [在工作者发出第 21 项的请求之后，杀掉两个节点并删掉工作者的文件](tests/s10_pool.rs)。 | 只要一个节点恢复在线，替代者就能把检查点恢复到第 20 项，并查询第 21 项的结果，而不重发请求。 |

## 你信任谁？

节点之间在加密链路上互相认证。Ed25519 签名让接收方能跨多个中继和密钥轮换验证作者。加密是逐跳的：转发或存储载荷的节点能读到内容，除非你先自行加密。

---

[设计原则](design/kernel.md) · [协议](design/protocol.md) · [实现](design/implementation.md) · [术语表](design/glossary.md) · [设计决策](design/defense-ledger.md) · MIT
