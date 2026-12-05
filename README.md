# AI Builder Node

The native Windows/Linux execution node for the AI Builder Agent Platform. A Node enrolls with one Controller, advertises locally configured Harness executables, and owns multiple independent native conversations. It uses documented ACP v1, Codex App Server and Pi RPC over subprocess stdin/stdout. It never injects into Desktop applications or reads their private databases.

Automatic planning/build/test/review/delivery code is preserved on `archive/auto-build-20261127` and `archive/auto-build-20261127-working`; main is a direct session control plane. Canonical cross-repository contract: `../../integration/agent-platform-contract.md`.

## Run

Requires Go 1.24+ to build. Harness executables and their provider authentication are installed/configured by the owner, separately. Discovery checks executable resolution only: it never installs packages, signs in, or sends a paid model request. An available executable is **not** proof of login/provider readiness. Startup/authentication failures are returned to the session explicitly.

Executable discovery runs asynchronously for each profile and caches its result for one minute. Explicit profiles override matching built-in IDs, while remaining presets are discovered automatically. Set `disableAutoDiscovery:true` for explicit-profile/PATH-only behavior. A slow PATH entry does not hold the session lock or block heartbeats; pending discovery is shown as unavailable with an explicit reason. Prefer absolute executable paths on unattended machines.

Automatic lookup prefers PATH, then checks bounded standard user/system bin directories, Windows npm/Bun/Scoop/WinGet links, `%LOCALAPPDATA%/agy/bin` and at most 32 NVM installation directories at a fixed depth. Linux includes `~/.local/bin`. It never scans the whole disk, starts every installed CLI, reads authentication stores, or treats a workspace-local executable as trusted PATH discovery. A Claude executable alone is not a ready ACP adapter: `claude-agent-acp` must be installed/configured separately. Non-standard installations remain configurable with an absolute executable path.

Create a local config (paths must exist):

```json
{
  "controllerUrl": "http://127.0.0.1:24000",
  "name": "windows-workstation",
  "roots": ["D:/projects"],
  "capacity": 4,
  "harnesses": [
    {"id":"codex","name":"Codex","protocol":"codex-app-server","command":"codex","args":["app-server","--listen","stdio://"]},
    {"id":"antigravity","name":"Antigravity CLI","protocol":"acp","command":"agy","args":["acp"]},
    {"id":"claude","name":"Claude ACP","protocol":"acp","command":"claude-agent-acp","args":[]},
    {"id":"opencode","name":"OpenCode","protocol":"acp","command":"opencode","args":["acp"]},
    {"id":"copilot","name":"Copilot CLI","protocol":"acp","command":"copilot","args":["--acp","--stdio"]},
    {"id":"qwen","name":"Qwen Code","protocol":"acp","command":"qwen","args":["--acp"]},
    {"id":"pi","name":"Pi","protocol":"pi-rpc","command":"pi","args":["--mode","rpc"],"startupTimeoutSeconds":120}
  ]
}
```

The seven profiles above are also used when `harnesses` is omitted. Generic ACP profiles use the same schema. `command` and `args` are trusted **local configuration**; HTTP clients cannot override executable, arguments, environment or protocol. Use an absolute executable path for unattended execution. Windows npm `.cmd` shims are supported through a hidden `cmd.exe` with shell expansion/operators rejected. For unusual arguments use a native executable, or `node.exe` with the explicit JavaScript entrypoint and argument array. Prompt text always travels through the protocol pipe, never through shell arguments.

Each local Harness profile may set `startupTimeoutSeconds`: omitted/zero means 30 seconds; explicit values must be 1..180. The automatic Pi preset uses 120 seconds: measured local startup took about 44 seconds for Pi opening with its existing extensions and selected model. Explicit profiles override presets, so they must include their desired budget. Native catalog refresh uses this startup budget plus 10 seconds, at most 190 seconds; history inspection remains bounded to 25 seconds. Earlier caller cancellation still wins. Changing the operational budget preserves existing native ownership bindings.

Antigravity runs `agy acp` through the public ACP adapter; use the ordinary local OS user whose native AGY CLI is already installed and signed in. AGY owns its cached authentication and native sessions. The platform does not copy credentials, read private stores or introduce a Host bridge, and capabilities/models/commands are advertised only after public negotiation.

```powershell
go build -o node.exe ./cmd/node
$env:AI_BUILDER_NODE_CONFIG = 'C:\Users\you\AppData\Local\AIBuilder\node-config.json'
$env:AI_BUILDER_NODE_STATE = 'C:\Users\you\AppData\Local\AIBuilder\private\node-state.json'
$env:AI_BUILDER_ENROLLMENT_TOKEN = '<one-time token from Controller>'
.\node.exe
```

```sh
go build -o node ./cmd/node
export AI_BUILDER_NODE_CONFIG="$HOME/.config/ai-builder/node-config.json"
export AI_BUILDER_NODE_STATE="$HOME/.local/state/ai-builder/node-state.json"
export AI_BUILDER_ENROLLMENT_TOKEN='<one-time token from Controller>'
./node
```

Create the enrollment token from the dashboard/Admin API. After enrollment the Node persists its own machine ID/token; remove `AI_BUILDER_ENROLLMENT_TOKEN` from the launch environment and reuse the same state path. Never put state/credentials under allowed workspace roots, in a repository or a container image. A corrupt/foreign state file fails explicitly instead of being reset. Restrict state to the same OS user (Unix `0600`, protected Windows ACL). Only one process should own a state file.

`controllerUrl` is the Controller **origin**, without `/api/v1`. HTTPS is required outside loopback by default. A trusted private LAN deployment may explicitly set `"allowInsecureHTTP":true`; this sends credentials and content without transport encryption, so the owner must provide a trusted network boundary. Optional local `pollIntervalMs` defaults to 1000 (50..60000); `heartbeatIntervalMs` defaults to 5000 (100..15000).

## Sessions and recovery

The Node uses outbound HTTP polling, heartbeat and a versioned atomic state file. Events/results are durably queued and retried with stable IDs. Commands are recorded **before execution**, so reconnects do not replay prompts/opens/closes. A crash during a command produces an explicit unknown-outcome failure instead of executing it again. Network errors retain owned Harness processes; process lifetime is independent of the transport request. Re-enrollment after revocation requires an owner-issued new token and deliberately managed new identity/state.

Permanent Controller contract/authorization rejections stop the Node and close its owned Harnesses while preserving pending outbox data. Fix the matching protocol versions or credentials before restarting; `507 STATE_CAPACITY` requires resolving Controller history capacity. Network failures, `408`, `429` and other server errors retry. A successful HTTP response must contain `ok:true` before an outbox entry is removed.

Harness protocol deadlines include bounded, environment-secret-redacted stderr when available, including a CLI that remains alive without responding. A timeout does not prove a login failure: verify the installed CLI's supported ACP flag and that its own `--help`/`--version` work with empty stdin. The Node uses the bounded local startup budget and does not install packages or change authentication automatically.

Each session owns one Harness process and a canonical existing `cwd` within the locally configured roots, checked after resolving symlinks/junctions. Capacity limits independent sessions; one prompt per session is allowed. Sending another during a running turn is rejected. Interrupt, permission choices and close remain separate commands. Closing/shutdown terminates only owned processes (Linux process group; Windows process tree).

Capabilities are runtime facts: ACP negotiates `protocolVersion:1` and `loadSession`; Codex uses its documented thread APIs; Pi uses its documented RPC commands. The machine profile is updated after a successful handshake. No untested mid-turn steering is advertised. ACP client filesystem read/write and terminal capabilities are false; a Harness requiring these client services receives an explicit unsupported-method response. Harnesses can still use their own local tools. Configured roots are a **launch boundary**, not an OS sandbox: run under an account/container whose permissions match the trust you grant each Harness.

Native resume creates a **new platform session** from a recorded native ID; it does not migrate a live process. ACP uses `session/load` only when negotiated, preserving pre-response history replay. Codex uses `thread/resume`; Pi uses `switch_session` and its native `sessionFile` absolute path (not the session UUID). A new Node process has a new instance ID; Controller marks the previous instance's active sessions interrupted. Runtime handles are not assumed to survive a restart. Underlying Harness/provider versions, local authentication, plugins and session persistence remain their owner's responsibility.

## Catalogs, native history and project boundaries

The v2 contract is `../../integration/conversation-platform-v2-contract.md`. New Nodes advertise `harness.capabilities.inspect`; old Nodes do not. A sessionless `inspect` command returns bounded typed catalogs, provider support flags and explicit warnings, durably through the existing command-result outbox. It does not submit a model turn or use an inspection ID as a conversation ID. The Node retains the 256 most recent acknowledged inspection results; an older read-only inspection can be refreshed. Unacknowledged results and all existing mutating-command deduplication records are retained.

- Codex reads every public `model/list` page with `includeHidden:true`, preserving the native hidden marker, plus `skills/list`, `thread/list`, `thread/read` and paginated `thread/items/list`. Its per-model reasoning choices come from `supportedReasoningEfforts` / `defaultReasoningEffort`; the native `reasoning_effort` selection is forwarded to `turn/start.effort`. Model/effort changes apply to the owned thread, never global preferences. Selected skill IDs are opaque catalog references; the Node re-fetches `skills/list` for the session directory and adds the corresponding native `skill` input. Browser-supplied skill paths are not accepted.
- ACP remains protocol v1. Native listing requires `sessionCapabilities.list`, loading requires `loadSession`, and configurable models/thinking/modes come from actual `configOptions`. Ordinary pre-conversation reads use cached or already-owned metadata and never cold-start ACP. An explicit machine-page `forceRefresh` creates a zero-prompt owned session, optionally selects the requested native model, captures its updated options, calls negotiated public `session/close`, and always closes the owned process. A Harness without public close warns that an empty native history entry may remain. Legacy model metadata remains readable, but selection without supported configOptions is not advertised. `/` commands use native text syntax.
- Pi RPC returns its complete configured model list, `get_commands` and known-session messages. A catalog process uses the documented `--no-session` flag for the standard Pi executable and obtains model-specific thinking choices through `get_available_thinking_levels`; `set_thinking_level` is confirmed with `get_state`, without a global persist request. It has no native session enumeration RPC, which is explicitly reported as unsupported. Pi `/skill:name` commands remain text; they are not translated into Codex structured skill references. No private session JSONL/database scanning is used.

New Nodes advertise report-level `sessionConfig:true`; old Nodes do not receive extended native configuration fields. Open/message commands may select up to 16 exact native `configOptions` identities/values. `modelId` remains separate. Options are validated as a group against the selected model, each native response is confirmed, and ACP/Pi partial failures trigger a bounded attempt to restore the prior owned-session settings. Typed `configResult` ACK metadata reports confirmed actual model/settings or explicit `unknown` independently of the turn's success. An unconfirmed configuration closes the owned runtime handle, clears active state and enters error; it cannot continue sending prompts with uncertain settings. Omitting a setting inherits the current native setting; an empty map does not reset native defaults. No universal thinking-level list is invented.

`catalog` responses include `state` (`unloaded`, `ready`, `stale`), the applicable native `modelId`, fetched/attempt timestamps and safe refresh errors. Model-specific options apply only to that model; top-level options must match `catalog.modelId`. Canonical `harnessKey` identifies a confirmed adapter/vendor across machines for model pins; unknown wrappers do not borrow a display-name identity. Memory-only caches are partitioned by Node instance, resolved profile/arguments, canonical directory, project and model, with 128-entry LRU eviction. Node restart honestly returns an unloaded cache. Refresh failure, including timeout, retains last-good metadata. Catalogs have no silent 100-model cutoff: repeated cursors, more than 4096 models or more than 96 KiB of metadata fail explicitly without a partial directory.

An inspection can be cancelled through a separate sessionless `inspect_cancel` command naming the original inspection ID. It runs outside the inspection queue and cancels only that owned operation, including bounded native cleanup. Aborting a browser fetch alone is not native cancellation. Model/setting enumeration does not send a prompt or alter native authentication.

Successful resource apply/rollback marks related cached catalogs stale while preserving their last-good choices. A generation check also prevents an already-running refresh from replacing that invalidation with older ready metadata. Refresh remains explicit; syncing files never restarts or changes an active native conversation.

## Personal resource synchronization

The report advertises `resourceSync:true`; account-owned sessionless `harness_sync` commands use their own worker and independent typed `syncResult` ACKs. User content remains in memory and native files; Node command state/outbox retain only command fingerprints and bounded result metadata. See [RESOURCE_SYNC.md](RESOURCE_SYNC.md) for documented Codex/Pi/Antigravity targets, safe preference merges, hash checks, private backups and explicit rollback. These file operations never submit a provider prompt.

Module journal replay can reconcile a repeated `Handle` call with a completed or pending native replacement. The whole Runtime still uses its existing conservative crash recovery: incomplete commands become unknown outcomes, and a restarted Node has a new instance. An old instance's unfinished cloud operation requires a new preview; the platform does not automatically repeat the write or claim cross-Runtime confirmation. Preserve private recovery receipts/backups for review when an outcome is unknown.

ACP `session/close` releases runtime resources rather than deleting saved native history. An explicit catalog refresh may therefore leave an empty native history entry even after successful public close; the platform does not delete it or edit native private stores. Cached ordinary reads avoid repeatedly creating inspection sessions.

Codex listing requests the public `thread/list` option `useStateDbOnly:true`, verified with Codex 0.153.2. Only metadata already indexed by the Harness is listed; unindexed legacy sessions may be absent. The platform does not request an extra rollout scan/repair or read the private state database itself. A server rejecting indexed-only listing produces an explicit support warning/error; the Node never retries without the flag. A known native ID can still be validated and read through public `thread/read` even when listing is unavailable.

Every native resume must be verified. Codex reads public thread metadata before resuming. ACP can verify an ID via public scoped listing or use a previously recorded Node ownership binding. Pi can reopen only a previously recorded binding; an arbitrary absolute `sessionFile` is not authorization. Bindings include the local Harness profile fingerprint, canonical directory and project identity and survive restart. Changing a profile invalidates its previous ownership lookup.

Shared project commands carry a Controller-supplied `scopeCwd`. Both requested and bound paths are resolved locally; the binding must already be a canonical real path, and v2 project commands must match it exactly. Symlink/junction aliases must be replaced with their real path when binding a project. Native histories for another project/directory are omitted or explicitly rejected. Controller account/project checks and Node launch/history checks complement one another; they are **not an OS filesystem sandbox**. A project editor who can execute a Harness is a trusted remote executor under that machine's local Harness account. Configure OS accounts/containers and native Harness policies for stronger tool/filesystem isolation.

## Private state migration

Node state v2 adds native ownership bindings while retaining machine credentials, pending commands/results, active-session recovery and the durable outbox. A v1 file is fully validated first; a private, byte-identical `node-state.json.v1.<sha256>.bak` is created before atomic v2 replacement. Existing backup contents/permissions are verified before reuse. Unknown versions or corrupt records fail without resetting the source. The v1 backup preserves the pre-upgrade snapshot, not later v2 activity.

An older Node binary must not read v2 state. For rollback, stop the Node and preserve the current private v2 file first, then restore a verified matching v1 backup using that old binary's normal recovery behavior. Never merge/replay newer commands manually. Old ACP/Pi histories without a recorded binding cannot be guessed safely: use supported public metadata discovery or keep reading their already persisted platform history.

## Keep a Node available

Last negotiated capabilities are persisted under a fingerprint of the local Harness profile. A restarted Node can offer a previously supported resume without losing the button; startup still re-negotiates and explicitly rejects unsupported loads. Changing executable/arguments invalidates that cached evidence. Old owned session IDs are marked interrupted after restart. Private state has an exclusive process lock, so two Nodes cannot accidentally share one identity file.

Windows launches owned Harnesses suspended, assigns a non-inheritable Job Object with `KILL_ON_JOB_CLOSE`, then resumes the initial thread through documented Windows APIs. This includes npm `.cmd` descendants and automatically removes them when the Node owner process exits; it does not depend on `taskkill` or WMI. Linux uses a dedicated process group and closes that owned group on shutdown.

Run under the same ordinary user that installed and signed into the Harnesses. Windows owners can use Task Scheduler with a hidden/background action pointing to `node.exe`, a user-owned working directory and the config/state environment; do not default to `SYSTEM`, whose profile/authentication differs. On Linux, `systemd --user` can run the binary with explicit `Environment=AI_BUILDER_NODE_CONFIG=...` and `Environment=AI_BUILDER_NODE_STATE=...`, `Restart=on-failure`, and the appropriate PATH or absolute configured executables. This project does not install services or alter sleep/login policy automatically. The execution computer must remain powered and awake.

## Public protocol references

- ACP v1 [initialization](https://agentclientprotocol.com/protocol/v1/initialization), [new/load](https://agentclientprotocol.com/protocol/v1/session-setup), [prompt/cancel](https://agentclientprotocol.com/protocol/v1/prompt-turn), [permissions/tools](https://agentclientprotocol.com/protocol/v1/tool-calls).
- Antigravity [CLI ACP](https://antigravity.google/docs/cli/acp) and [ACP integration](https://antigravity.google/docs/ide/extensions/acp/): `agy acp`, protocol v1 over stdio; native local authentication remains owned by AGY.
- ACP optional [native session listing](https://agentclientprotocol.com/protocol/v1/session-list), [session configuration/model choices](https://agentclientprotocol.com/protocol/v1/session-config-options) and [native slash commands](https://agentclientprotocol.com/protocol/v1/slash-commands) are negotiated individually.
- [Codex App Server](https://developers.openai.com/codex/app-server/): `codex app-server --listen stdio://`, initialize/initialized, thread start/resume, turn start/interrupt, streamed items and approval requests.
- [Claude ACP adapter](https://github.com/agentclientprotocol/claude-agent-acp): `claude-agent-acp`, package `@agentclientprotocol/claude-agent-acp`, wraps the official Claude Agent SDK. This adapter is a separate ACP project, not a claim of a native Claude CLI ACP flag.
- [OpenCode ACP](https://opencode.ai/docs/cli/acp/): `opencode acp` (ACP v1 stdio).
- [Copilot ACP server](https://docs.github.com/en/copilot/reference/copilot-cli-reference/acp-server): `copilot --acp --stdio` (public preview).
- [Qwen settings](https://qwenlm.github.io/qwen-code-docs/en/users/configuration/settings/): `qwen --acp`.
- [Pi RPC](https://github.com/badlogic/pi-mono/blob/main/packages/coding-agent/docs/rpc.md), [commands](https://github.com/badlogic/pi-mono/blob/main/packages/coding-agent/docs/rpc-commands.md): `pi --mode rpc`; prompt acknowledgement is not completion, so the adapter waits for `agent_settled`. Pi exposes no equivalent universal permission approval API; permissions remain false.

## Validation

```sh
go test ./...
go vet ./...
GOOS=linux GOARCH=amd64 go build ./cmd/node
GOOS=windows GOARCH=amd64 go build ./cmd/node
```

Process-level peers in tests exercise ACP/Codex/Pi protocol plumbing and recovery without installing Harnesses or billing providers. They are explicit test peers, never default discovery fallbacks. CI runs tests/vet on Windows and Linux. Cross-compilation proves build portability only; it does not prove real Harness login, provider quality or OS integration. No claim that every preset has passed a live model roundtrip is made.
