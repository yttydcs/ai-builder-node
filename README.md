<div align="center">

# AI Builder Node

**English** · [简体中文](README.zh-CN.md)

**One control plane. Every coding agent. Every machine.**

[![CI](https://img.shields.io/github/actions/workflow/status/yttydcs/ai-builder-node/ci.yml?branch=main&label=CI&logo=githubactions)](https://github.com/yttydcs/ai-builder-node/actions/workflows/ci.yml) [![Release](https://img.shields.io/github/v/release/yttydcs/ai-builder-node?sort=date&logo=github)](https://github.com/yttydcs/ai-builder-node/releases/latest) [![Go 1.26](https://img.shields.io/badge/Go-1.26-00ADD8?logo=go&logoColor=white)](go.mod) [![GHCR](https://img.shields.io/badge/GHCR-node%20%7C%20worker-2496ED?logo=docker&logoColor=white)](https://github.com/yttydcs/ai-builder-node/releases/tag/v0.0.0) [![License: AGPL-3.0](https://img.shields.io/badge/License-AGPL--3.0-blue.svg)](LICENSE)

[**Controller**](https://github.com/yttydcs/ai-builder-controller) · [**Node**](https://github.com/yttydcs/ai-builder-node) · [**Dashboard**](https://github.com/yttydcs/ai-builder-dashboard) · [**Why AI Builder?**](https://github.com/yttydcs/ai-builder-controller#why-ai-builder)

</div>

**The machine-side half of AI Builder.** One Go binary per Windows/Linux machine (or Kubernetes worker) that discovers your installed coding agents and drives them over their **documented stdio protocols** (ACP v1, Codex App Server, Pi RPC). It never scrapes TUIs, injects into desktop apps, or reads private databases. Workspaces and local provider sign-ins stay with the execution environment; when multi-machine Account Pool sync is enabled, the Controller delivers envelope-encrypted credentials only to authorized trusted Nodes.

**中文简介** · Windows／Linux 原生编程 Agent 执行端，支持 Kubernetes Worker 与 `aib` CLI。通过公开协议启动和管理会话，具备持久化 Outbox 与进程树生命周期管理，网络恢复后继续投递结果。

| Component | Responsibility |
| --- | --- |
| **Node** | Device enrollment, Harness subprocesses, durable result delivery, OS process-tree ownership, and `aib` CLI |
| [**Controller**](https://github.com/yttydcs/ai-builder-controller) | Account and project scope, queued commands, persistent session history, data tables, and storage |
| [**Dashboard**](https://github.com/yttydcs/ai-builder-dashboard) | Device enrollment, native catalogs, dockable workspace, and session controls |

## Architecture

```mermaid
flowchart LR
    UI["Dashboard"] <-->|"Session API"| C["Controller"]
    N["Windows or Linux Node<br/>Host or Kubernetes worker"] -->|"Outbound heartbeat and polling"| C
    C -->|"Commands in poll responses"| N
    N -->|"Acknowledgements and event replay"| C
    N <--> D["Private command state and outbox"]
    N <-->|"ACP v1"| A["ACP Harnesses"]
    N <-->|"Codex App Server"| B["Codex"]
    N <-->|"Pi RPC"| P["Pi"]
```

## 60-second quick start

With the Controller running and the first owner account initialized, open **Devices (设备)** in the Dashboard and create a one-time device enrollment token. For a live turn, install and sign in to a supported Harness in the environment that runs the Node. The first build or provider sign-in can take longer. [Controller quick start](https://github.com/yttydcs/ai-builder-controller#60-second-quick-start)

### Docker

The worker image packages Harnesses and generates its Node config. This local example builds a Codex-only Linux/amd64 worker and connects it to the `ai-builder-demo` network created by the Controller Docker example.

```sh
git clone --depth 1 --branch v0.0.0 https://github.com/yttydcs/ai-builder-node.git
cd ai-builder-node
docker build --platform linux/amd64 -f Dockerfile.agent-worker \
  --build-arg INSTALL_CLAUDE=0 --build-arg INSTALL_ANTIGRAVITY=0 \
  --build-arg INSTALL_OPENCODE=0 --build-arg INSTALL_COPILOT=0 \
  --build-arg INSTALL_QWEN=0 --build-arg INSTALL_PI=0 \
  -t ai-builder-worker:local .
```

Paste the one-time token at the hidden prompt. In a second terminal, open `docker exec -it ai-builder-worker sh` and complete Codex sign-in as the worker user. The volumes retain the worker's identity, Harness home, and workspace.

```sh
worker_image=ai-builder-worker:local

docker run --rm -it --name ai-builder-worker --platform linux/amd64 \
  --network ai-builder-demo \
  -e AI_BUILDER_CONTROLLER_URL=http://ai-builder-controller:24000 \
  -e AI_BUILDER_WORKER_NAME=docker-worker \
  -v ai-builder-worker-home:/home/aibworker \
  -v ai-builder-worker-workspace:/workspace \
  --entrypoint /bin/sh "$worker_image" -ec '
    printf "Device enrollment token: " >&2
    stty -echo
    IFS= read -r AI_BUILDER_ENROLLMENT_TOKEN
    stty echo
    printf "\n" >&2
    export AI_BUILDER_ENROLLMENT_TOKEN
    exec /usr/local/bin/ai-builder-worker-entrypoint.sh
  '
```

After enrollment, reuse both volumes. On later starts, omit `--entrypoint /bin/sh` and the arguments after the image to use the default entrypoint and saved identity. The example's bridge uses plain HTTP for local development. Configure the worker with a trusted HTTPS Controller origin on shared networks.

| Published image | Platforms and purpose |
| --- | --- |
| `ghcr.io/yttydcs/ai-builder-node/node:v0.0.0` | Linux/amd64 and Linux/arm64 runtime base. Supply your own Harness installation, config, state, and workspace. |
| `ghcr.io/yttydcs/ai-builder-node/worker:v0.0.0` | Linux/amd64 worker with bundled Harnesses. With package access, pull it and use it as `worker_image` above. |

### From source on Linux

With Go 1.26+, Git, and Python 3, start an ordinary host process. The small config uses the built-in Harness profiles and resolves the workspace to an absolute path. For a Controller on another machine, change `controllerUrl` to its HTTPS origin.

```bash
git clone --depth 1 --branch v0.0.0 https://github.com/yttydcs/ai-builder-node.git
cd ai-builder-node
umask 077
install -d -m 700 "$HOME/.config/ai-builder" "$HOME/.local/state/ai-builder" "$HOME/ai-builder-workspace"
export AI_BUILDER_NODE_CONFIG="$HOME/.config/ai-builder/node-config.json"
export AI_BUILDER_NODE_STATE="$HOME/.local/state/ai-builder/node-state.json"

python3 - "$HOME/ai-builder-workspace" > "$AI_BUILDER_NODE_CONFIG" <<'PY'
import json
import sys
from pathlib import Path

json.dump({
    "controllerUrl": "http://127.0.0.1:24000",
    "name": "linux-workstation",
    "roots": [str(Path(sys.argv[1]).resolve())],
    "capacity": 2
}, sys.stdout)
PY

go build -o ai-builder-node ./cmd/node
read -rsp "Device enrollment token: " AI_BUILDER_ENROLLMENT_TOKEN
printf '\n'
export AI_BUILDER_ENROLLMENT_TOKEN
./ai-builder-node
```

<details>
<summary>Run from source on Windows with PowerShell</summary>

With Go 1.26+ and Git, run from the account that owns your Harness login. Store the config and state in that account's private profile directory.

```powershell
git clone --depth 1 --branch v0.0.0 https://github.com/yttydcs/ai-builder-node.git
Set-Location ai-builder-node
$privateDir = Join-Path $env:LOCALAPPDATA 'AIBuilder'
$workspace = Join-Path $env:USERPROFILE 'ai-builder-workspace'
New-Item -ItemType Directory -Path $privateDir, $workspace -Force | Out-Null
$env:AI_BUILDER_NODE_CONFIG = Join-Path $privateDir 'node-config.json'
$env:AI_BUILDER_NODE_STATE = Join-Path $privateDir 'node-state.json'

$config = @{
  controllerUrl = 'http://127.0.0.1:24000'
  name = 'windows-workstation'
  roots = @($workspace)
  capacity = 2
} | ConvertTo-Json
[IO.File]::WriteAllText($env:AI_BUILDER_NODE_CONFIG, $config)

go build -o ai-builder-node.exe ./cmd/node
$enrollment = Read-Host 'Device enrollment token' -AsSecureString
$env:AI_BUILDER_ENROLLMENT_TOKEN = [System.Net.NetworkCredential]::new('', $enrollment).Password
.\ai-builder-node.exe
```

</details>

Check that the device is online in the Dashboard. Select its workspace and a signed-in Harness, then start a conversation. On later launches, clear `AI_BUILDER_ENROLLMENT_TOKEN` and reuse the same private state file. A downloadable Node binary is available for Windows/amd64, Linux/amd64, and Linux/arm64, with `SHA256SUMS` in the release. [Dashboard](https://github.com/yttydcs/ai-builder-dashboard) · [Node v0.0.0 release](https://github.com/yttydcs/ai-builder-node/releases/tag/v0.0.0)

## Key engineering highlights

### Seven built-in profiles across three protocols

| Public protocol | Built-in Harnesses and launch commands |
| --- | --- |
| ACP v1 over stdio | Antigravity CLI (`agy acp`), Claude (`claude-agent-acp` adapter), OpenCode (`opencode acp`), GitHub Copilot CLI (`copilot --acp --stdio`), Qwen Code (`qwen --acp`) |
| Codex App Server over stdio | Codex (`codex app-server --listen stdio://`) |
| Pi RPC over stdio | Pi (`pi --mode rpc`) |

Configure additional ACP profiles with the local `harnesses` array. Discovery checks executable resolution. The native handshake determines supported models, settings, permissions, history, and resume. Agent integration is limited to documented subprocess and history APIs. [Example config](node-config.example.json) · [ACP v1 specification](https://agentclientprotocol.com/protocol/v1/initialization) · [Codex App Server](https://developers.openai.com/codex/app-server/) · [Pi RPC](https://github.com/earendil-works/pi/blob/main/packages/coding-agent/docs/rpc.md)

- **Outage-tolerant sessions.** Commands are journaled before execution. Results and event batches are persisted in an outbox and retried with stable IDs. Active Harnesses continue during transient Controller outages while their owning Node process remains alive.
- **OS-native process ownership.** Windows creates owned Harnesses suspended and attaches a Job Object with `KILL_ON_JOB_CLOSE` before resuming them, including supported npm `.cmd` shims. Linux uses dedicated process groups for owned-process shutdown.
- **Kubernetes execution.** Worker images run as a non-root user and enroll as Nodes. Configured cluster devices support Controller-driven worker pod reconciliation and optional persistent workspaces, within the configured namespace and Kubernetes permissions.
- **One binary, two entry points.** Invoke `./ai-builder-node aib --help` or install the binary under the name `aib`. The CLI exposes scoped operations for sessions, memory, assets, tables, scripts, and devices according to the active identity.

## Security and operational guarantees

| Area | Contract |
| --- | --- |
| Launch boundary | Executable, arguments, and protocol come from trusted local profiles. Prompts travel over stdio. The Node resolves canonical working directories and verifies configured roots and exact project bindings before launch. |
| Isolation | A project editor runs a trusted Harness under the Node user's authority. Use separate OS accounts or containers and native Harness policies to isolate workloads. |
| Enrollment and transport | Use a one-time enrollment token and keep the resulting machine identity and state private. The Node connects outbound to a Controller origin without `/api/v1`. HTTPS is the default requirement outside loopback. |
| Native history and permissions | Public APIs and recorded profile, directory, and project bindings guard resume. Features such as ACP list/load, Pi enumeration, and permission prompts follow the negotiated adapter support. |
| Delivery and recovery | A transient failure retries with the same IDs. A crash mid-command leaves the outcome explicitly unknown. A process restart creates a new Node instance and interrupts old active platform sessions. Permanent Controller rejections stop the Node and retain queued outbox data. |
| OTA self-update | Binary updates enforce size limits, SHA-256 verification, and a 5-second `--version` self-test in a minimal isolated environment before atomic replacement. Optional offline Ed25519 signature verification runs before download: compile-time `ReleasePublicKeyHex` takes priority over `AI_BUILDER_OTA_PUBLIC_KEY`; `AI_BUILDER_REQUIRE_SIGNED_OTA=true` fails closed if no valid key is configured; heartbeats report `signedSelfUpdate: true` only when a valid verification key is actually active. |
| Subprocess credentials | `state.json` (including `nodeToken`) is restricted to owner-only permissions (`0600` on Unix, owner-only protected DACL on Windows). `nodeToken` and `AI_BUILDER_*` platform variables are never injected into Harness, hosted script, Git, or self-test subprocesses; only scoped `AIB_SESSION_TOKEN` (`asess_*`/`asrun_*`) is injected where required for the `aib` CLI, and secrets are redacted from logs and stderr. |

<details>
<summary>Native catalogs, resource sync, and runtime maintenance</summary>

- **Catalogs.** ACP catalog refresh is explicit, bounded, and cancellable. A zero-prompt refresh may leave an empty native history entry when the Harness lacks public session close. Codex requests indexed-only public listing and can validate a known native ID via public thread read. Pi resume requires a recorded binding. Pi exposes known-session messages through RPC. Catalog errors retain previously confirmed choices as stale.
- **Session options.** Model and native configuration choices are tied to the actual Harness and model. The Node validates option changes as a group and reports confirmed or unknown outcomes. An unconfirmed runtime configuration closes the owned handle. Omitting settings inherits the native session's choices.
- **Resource sync.** Supported user-scope targets use hash-guarded preview, apply, and rollback, with private backups and redacted result metadata. A restarted Node needs a new preview for unresolved former-instance operations. Sync preserves native auth and requires the Harness's normal reload behavior. [Native resource sync](RESOURCE_SYNC.md)
- **Private state.** The v2 Node store uses an exclusive lock and validates data before migration or startup. Version-1 migration creates a verified byte-identical backup. Run unattended under the OS account that owns Harness installation and sign-in. Stop the Node and preserve its current state before restoring an older matching backup and binary.
- **Builds.** CI tests and vets Go on Windows and Linux. Main builds the `dev` channel, `v*` tags build `stable` releases, and amd64 runtime builds use `GOAMD64=v1`. Run `ai-builder-node --version` to inspect build metadata. Protocol fixtures validate transport and recovery independently of live provider sign-in. [Workflow](https://github.com/yttydcs/ai-builder-node/actions/workflows/ci.yml) · [Releases](https://github.com/yttydcs/ai-builder-node/releases)

</details>

## Develop

```sh
go test ./...
go vet ./...
go run ./cmd/node aib --help
```

[Controller API](https://github.com/yttydcs/ai-builder-controller) · [Dashboard workspace](https://github.com/yttydcs/ai-builder-dashboard)

## License

Licensed under the [GNU Affero General Public License v3.0 (AGPL-3.0)](LICENSE).

Commercial dual-licensing is available for organizations that require alternative licensing terms — contact [yttydcs@gmail.com](mailto:yttydcs@gmail.com).
