# ACPv2 · 35 methods

One row per distinct method in the [pinned v2 schema](https://github.com/agentclientprotocol/agent-client-protocol/blob/4c9d154b65e8b47947892e825d7b4e1c8ffaad1b/schema/v2/schema.unstable.json).
The middle column identifies where to test. The last column is an observable effect to establish, **not a claim that the trace checker proves it**. Exercise failure and retry paths as well as success. See [how to measure](README.md).

## Rust SDK equivalents

The 35 wire names have 37 forms. Two names each have a request **and** a notification. Record both, count the name once. The Rust types below are in `agent_client_protocol::v2::schema`.

| Wire name | Request → response | Notification |
|---|---|---|
| mcp/message | `MessageMcpRequest` → `MessageMcpResponse` (Agent asks Client) | `MessageMcpNotification` (Client notifies Agent) |
| proxy/successor | `ProxySuccessorRequest` → `ProxySuccessorResponse` (either direction) | `ProxySuccessorNotification` (either direction) |

## Evidence by method

| Method | Applies to | Evidence to look for |
|---|---|---|
| `$/cancel_request` | Either sender, outstanding request | Cancel only the sender's original typed ID. The request still gets one reply. Ignore late cancellation. |
| `auth/login` | Advertised login flow | Use an offered method. After success perform an operation that required authentication. |
| `auth/logout` | Advertised authentication, disposable account | Confirm loss of authenticated access without perturbing another account. |
| `auth/status` | Agent auth.status | Query without changing authentication, including while signed out. |
| `auth/status_update` | Agent auth.status | Replace the connection's authentication snapshot, including on sign-out. |
| `elicitation/complete` | URL elicitation | Match the outstanding elicitation ID. Completion does not end foreground work. |
| `elicitation/create` | Client elicitation.form or .url | Check negotiated mode, scope, acceptance, cancellation, decline and response content against the offered schema. |
| `initialize` | Connection | Negotiate v2 before work. Check repeated negotiation, version mismatch and capability omission versus an empty object. |
| `mcp/message` | Agent: session.mcp.acp | Agent requests, Client notifies. Match server and request identities to the operation and its result or error, including concurrent sessions. |
| `providers/disable` | Agent providers | Disable the selected provider; verify the next listing and behavior of the others. |
| `providers/list` | Agent providers | Read the available providers and current settings without changing them. |
| `providers/set` | Agent providers | Replace the selected configuration and verify the effective provider in subsequent use. |
| `proxy/initialize` | Conductor to proxy | Check initialization of the successor before success, negotiated version and forwarded capabilities. |
| `proxy/successor` | Proxy and conductor | Exercise requests and notifications in both directions. Preserve the wrapped result or error and keep cancellation IDs local to each hop. |
| `quota/status` | Agent quota | Read an account-level snapshot without starting work. |
| `quota/status_update` | Agent quota | Apply a new snapshot to the correct pools and meters independently of session usage. |
| `session/archive` | Agent: session.archive | Close active work, hide from the default list, preserve identity and history. Repeat the archive. |
| `session/cancel` | Foreground work; child requires its own cancel grant | Drop earlier uninserted prompts, settle stopped work and dependent children, preserve independent background work. Target one child without stopping its parent or siblings. |
| `session/close` | Active root session | Stop owned work including descendants, release resources and distinguish closure from deletion. |
| `session/delete` | Agent: session.delete | Verify removal from listings and inability to resume deleted history. |
| `session/fork` | Agent: session.fork; check cursor grant if supplied | Verify the exact history cut, new identity and independent changes. Source history and cursors survive. |
| `session/list` | Agent: session | Check workspace filtering, pagination, stored titles and returned session IDs against actual sessions. |
| `session/new` | Agent: session | Create isolated sessions. Check cwd, configuration, system prompt, directories and selected MCP transports against effective behavior. |
| `session/options` | Agent: session.options | Inspect options without creating, resuming or changing a session or producing session updates. |
| `session/prompt` | Agent: session | Correlate insertion receipt with user echo. Check retries, overlapping submissions, supported content, errors and final state. |
| `session/request_permission` | Agent to Client | Resolve the offered option or cancellation once. Verify what executed, including late replies after withdrawal. |
| `session/resume` | Agent: session | Continue the same session. Compare silent resume with requested history, child replay, delimiters and current state before success. |
| `session/rewind` | Client session.rewind and eligible cursor | Stop affected work, remove later history, report session_rewound before success and invalidate the cursor without restoring files. |
| `session/set_config_option` | Session offers options | Return the full current option list. Check effective changes and preservation after an invalid value. |
| `session/set_title` | Agent: session.title | Store before success. Check listing, updates and later resume, including inactive and unknown sessions. |
| `session/status` | Agent: session.status | Read without attaching or resuming. Check the unknown-session error and identity. |
| `session/unarchive` | Agent: session.archive | Restore visibility of the same session and history. Repeat the operation. |
| `session/update` | Agent: session | Check each update variant, patches, replay order, foreground transitions, child ownership and independent background snapshots through completion. |
| `terminal/cancel` | Terminal advertises cancel | Stop the named process. Check exitStatus and retained output, without cancelling unrelated work. |
| `tool_call/cancel` | Tool call advertises cancel | Distinguish acceptance from the item's final status. Verify sibling progress, racing completion and rejection after settlement. |
