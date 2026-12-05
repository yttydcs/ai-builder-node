# Personal resource synchronization

`ResourceSync` handles public, file-based resource targets separately from native
conversation adapters. The Controller authenticates a personal machine owner,
holds the immutable encrypted cloud resource and enqueues a bounded operation.
The Node receives plaintext only in memory. This module never executes a shell,
loads an authentication file, sends a prompt or changes a live native session.

Targets are selected by the trusted executable basename and protocol, not a
custom profile name. Unknown wrappers and harnesses return explicit unsupported.
Only user scope is supported. Workspace scope needs a separate verified root
selection contract and is not currently advertised.
Profiles using the same native Agent and configuration directory share these
files. A custom profile name does not create a separate configuration scope.
Enrollment and heartbeat report the Node's configured `controllerUrl` unchanged,
so the Controller can expand `{{platform.origin}}` using that reachable origin
before sending resource content to the Node.

| Harness | Target ID | Native file | Incoming resource |
| --- | --- | --- | --- |
| Codex (`codex-app-server`, `codex`) | `codex-user-settings` | `$CODEX_HOME/config.toml` | Text named `config.toml`, safe TOML preference fragment |
| Codex | `codex-user-instructions` | `$CODEX_HOME/AGENTS.md` | Text named `AGENTS.md`, global instructions |
| Codex | `codex-user-skills` | `~/.agents/skills/<name>/SKILL.md` | Single Markdown Skill named `SKILL.md` |
| Codex | `codex-user-mcp` | `$CODEX_HOME/config.toml` | Typed HTTP MCP JSON named `mcp.json` |
| Pi (`pi-rpc`, `pi`) | `pi-user-ui-settings` | `$PI_CODING_AGENT_DIR/settings.json` | JSON named `settings.json`, UI preference fragment |
| Pi | `pi-user-instructions` | `$PI_CODING_AGENT_DIR/AGENTS.md` | Global instructions |
| Pi | `pi-user-skills` | `$PI_CODING_AGENT_DIR/skills/<name>/SKILL.md` | Single Markdown Skill |
| Pi | `pi-user-mcp` | `$PI_CODING_AGENT_DIR/mcp.json` | Typed HTTP MCP JSON named `mcp.json` |
| Antigravity (`acp`, `agy`) | `antigravity-user-ui-settings` | `~/.gemini/antigravity-cli/settings.json` | JSON containing supported UI preferences |
| Antigravity | `antigravity-user-instructions` | `~/.gemini/config/AGENTS.md` | Global instructions |
| Antigravity | `antigravity-user-skills` | `~/.gemini/config/skills/<name>/SKILL.md` | Single Markdown Skill, shared with the App |
| Antigravity | `antigravity-user-mcp` | `~/.gemini/config/mcp_config.json` | Typed HTTP MCP JSON without a bearer environment reference |

`CODEX_HOME` defaults to `~/.codex`; `PI_CODING_AGENT_DIR` defaults to `~/.pi/agent`.
The Pi override expands `~`, `~/` and `~\` using the operating-system home.
Other relative overrides fail explicitly. File names are fixed per target.
Skill names come from validated frontmatter (lowercase hyphenated name, at most
64 characters, and a single-line description). Scripts and other attachments
are not installed. Antigravity CLI-specific skill directories and workspace
skills may take precedence over the shared target; this module does not write
multiple locations to override native discovery precedence.

## HTTP MCP resources

MCP resources use a separate typed target and do not expand the settings
allowlists. The accepted cloud JSON is one server definition:

```json
{
  "name": "shared-memory",
  "transport": "http",
  "url": "https://controller.example/api/v1/mcp/memory",
  "bearerTokenEnvVar": "AIB_MEMORY_MCP_TOKEN"
}
```

Authentication is optional: supply either `bearerTokenEnvVar` or a static
`bearerToken`, never both. Static tokens are supported by all three harnesses;
they must be nonempty UTF-8, at most 4096 bytes, with no surrounding whitespace
or ASCII control characters. Token values are written to the native configuration
but never included in summaries, diffs, warnings or errors.
Names use 1–64 ASCII letters, digits, `_` or
`-`, beginning with a letter or digit. URLs require HTTPS, except loopback HTTP,
and reject credentials, query strings, fragments and environment interpolation.
Unsupported fields, duplicate JSON keys and stdio commands are rejected. The
module never reads or resolves the referenced environment value and never makes
an MCP connection.

The native mapping is Codex `mcp_servers.<name>.url` with
`bearer_token_env_var`; Pi `mcpServers.<name>.url`; and Antigravity
`mcpServers.<name>.serverUrl`.
Static tokens become `Authorization: Bearer <token>` in Codex `http_headers`
or Pi/Antigravity `headers`.
Pi bearer references become an `Authorization` header with the
literal value `Bearer ${AIB_MEMORY_MCP_TOKEN}`. Antigravity's public configuration
contract does not establish environment interpolation for HTTP headers, so a
bearer reference is explicitly unsupported for that target. Existing Antigravity
`url` aliases remain aliases when updated.

The dedicated environment variable must be configured by the machine owner
before starting the native Agent. The reserved `AI_BUILDER_` prefix is rejected
because native subprocesses deliberately do not inherit it. This change does
not relax that filter, copy the Controller token or add subprocess environment
overrides. Authentication availability is not implied by successful file sync.

Merging changes the named HTTP endpoint and explicitly supplied bearer
authentication, preserving other servers, top-level settings and unknown fields
within the same server, including native tool policies. Omitting the bearer
authentication preserves existing native authentication. Changing an endpoint while
implicitly retaining existing authentication is rejected, including when an
incomplete native entry has authentication but no previous endpoint. An explicit
bearer token or reference can replace the existing Codex bearer reference or sole
string `Authorization` header in Codex `http_headers` or Pi/Antigravity `headers`.
Additional headers, native OAuth settings and Codex `env_http_headers` prevent
moving the endpoint even when new bearer authentication is supplied; use a new
server name or reconcile the native configuration. On Codex, switching to a
static token removes `bearer_token_env_var`; switching to an environment reference
removes a sole string `http_headers.Authorization` and its empty header map.
Omitting bearer authentication never clears native authentication.
An existing conflicting
transport, malformed server map or ambiguous authorization header fails with a
request to reconcile it in the native editor. Pi's `-`/`_` name collisions are
also rejected. Parsed JSON preserves integer precision; reformatting and TOML
comment changes follow the existing settings contract.

Preview reports `safeToAutoApply:true` only for an absent or byte-identical
Skill, or an absent/fully equivalent named MCP entry. Existing entries with
unknown fields require an explicit first approval, even though their fields
are preserved. Other targets omit the field. The Controller owns automatic
scheduling, target selection and any prior-apply baseline; the Node still
requires the exact preview, resource and complete-file hash for every write.

Settings synchronize selected preference keys, not an entire native setup.
Cloud fragments containing any unsupported key are rejected as a unit. Native
keys outside the allowlist are preserved, including unknown nested fields and
JSON integer precision. JSON and TOML are parsed and rewritten, so formatting,
comments and table order can change. Existing settings must be valid JSON/TOML;
JSONC and trailing JSON values are explicitly rejected rather than discarded.

- Codex: `model` (bounded string), `hide_agent_reasoning` and
  `show_raw_agent_reasoning` (booleans). Models are saved as native configuration;
  their availability is still decided by the native harness.
- Pi: `theme` (`dark`/`light`), `hideThinkingBlock`, `showHardwareCursor`,
  `collapseChangelog`, `editorPaddingX` (0–3), `autocompleteMaxVisible` (3–20).
- Antigravity: `notifications`, `useTerminalCursor`, `clearScrollbackOnResize`,
  `showTips`, `showFeedbackSurvey`, `hideActiveItems` (booleans), and documented
  `colorScheme` enum values. Permission, execution, billing, credential and
  custom-provider directives are not accepted from cloud fragments.

## File transaction and recovery

Preview reads the exact allowlisted file, computes its SHA-256 (or `absent`),
validates the incoming 64 KiB UTF-8 fragment and predicts the complete merged
file hash (`resultHash`). Only key names, hashes and a redacted summary leave
the Node; existing native values do not. A preview expires after ten minutes.

Apply requires that exact preview, input hash, target and current complete-file
hash. It saves the previous bytes in a private opaque backup, durably journals
the intended before/after hashes, rechecks the target, and uses a synced private
temporary file plus same-directory rename. The success receipt records the
complete `appliedHash`. Replacement of native files by other processes does not
participate in the Node lock: CAS detects changes before commit, while a writer
which races the final check/rename must coordinate through its native editor.
Symlink path components, nonregular targets and files exceeding 64 KiB fail.

Rollback requires the recorded apply/backup and verifies that the current bytes
still match its applied hash. It restores byte-for-byte previous content or
removes a file created from absence, and rejects newer external edits. It never
selects an arbitrary path. Backups stay on this device with owner-only file
permissions and are not uploaded. The private sidecar is
`<AI_BUILDER_NODE_STATE>.resource-sync/`; the existing Node state format is not
changed. Protect and back it up with the matching Node state when needed.

An interrupted durable intent is reconciled when that command is replayed:
matching final bytes confirm the original result; other bytes are preserved and
the operation fails requiring a new preview. Completed operation IDs are
idempotent and conflict on a changed request. Closed receipts/backups expire
after seven days; unreferenced generated private backups/temp files are cleaned
under the receipt lock. Pending ambiguous intents are retained. Receipt count
(2048), manifest size (8 MiB), content bytes (64 KiB) and serialized request size
(512 KiB, allowing JSON escape expansion) are independently bounded.

Native discovery/reload rules still apply. Antigravity re-reads rule/Skill files
on the next turn, but its slash menu may require `/skills reload` or a new native
conversation. No automatic reload command is issued by synchronization.

## Public sources

- [Codex configuration reference](https://developers.openai.com/codex/config-reference/)
- [Codex user instruction loader](https://github.com/openai/codex/blob/main/codex-rs/codex-home/src/instructions/mod.rs)
- [Codex user Skill roots](https://github.com/openai/codex/blob/main/codex-rs/ext/skills/src/host_roots.rs)
- [Pi configuration](https://github.com/earendil-works/pi/blob/main/packages/coding-agent/docs/configuration.md)
- [Pi preference reference](https://github.com/earendil-works/pi/blob/main/packages/coding-agent/docs/settings.md)
- [Pi Skills](https://github.com/earendil-works/pi/blob/main/packages/coding-agent/docs/skills.md)
- [Pi HTTP MCP configuration](https://github.com/earendil-works/pi/blob/main/packages/coding-agent/docs/mcp.md)
- [Antigravity public settings schema](https://antigravity.google/schemas/v1/settings.json)
- [Antigravity customization locations and precedence](https://antigravity.google/docs/customization-discovery?tab=cli)
- [Antigravity CLI Skills](https://antigravity.google/docs/skills)
- [Antigravity CLI HTTP MCP configuration](https://antigravity.google/docs/mcp)

TOML parsing/encoding uses the MIT-licensed
[`github.com/BurntSushi/toml` v1.5.0](https://github.com/BurntSushi/toml/tree/v1.5.0).
No native configuration/authentication was read or changed during development:
focused tests inject an isolated home and assert the resolved apply target is
inside it before every successful test apply.
