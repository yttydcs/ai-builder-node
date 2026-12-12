<div align="center">

# AI Builder Node

[English](README.md) · **简体中文**

**一个控制面，统一调度你所有机器上的所有编码 Agent。**

[![CI](https://img.shields.io/github/actions/workflow/status/yttydcs/ai-builder-node/ci.yml?branch=main&label=CI&logo=githubactions)](https://github.com/yttydcs/ai-builder-node/actions/workflows/ci.yml) [![Release](https://img.shields.io/github/v/release/yttydcs/ai-builder-node?sort=date&logo=github)](https://github.com/yttydcs/ai-builder-node/releases/latest) [![Go 1.26](https://img.shields.io/badge/Go-1.26-00ADD8?logo=go&logoColor=white)](go.mod) [![GHCR](https://img.shields.io/badge/GHCR-node%20%7C%20worker-2496ED?logo=docker&logoColor=white)](https://github.com/yttydcs/ai-builder-node/releases/tag/v0.0.0) [![License: AGPL-3.0](https://img.shields.io/badge/License-AGPL--3.0-blue.svg)](LICENSE)

[**Controller**](https://github.com/yttydcs/ai-builder-controller/blob/main/README.zh-CN.md) · [**Node**](https://github.com/yttydcs/ai-builder-node/blob/main/README.zh-CN.md) · [**Dashboard**](https://github.com/yttydcs/ai-builder-dashboard/blob/main/README.zh-CN.md) · [**为什么做 AI Builder？**](https://github.com/yttydcs/ai-builder-controller/blob/main/README.zh-CN.md#为什么做-ai-builder)

</div>

**AI Builder 的跨平台机器执行端（Windows / Linux / Kubernetes Worker + `aib` CLI）。** 每台机器只需运行一个轻量 Go 二进制，自动发现本机已安装的编码 Agent，并通过其**官方公开 stdio 协议**（ACP v1、Codex App Server、Pi RPC）驱动会话。绝不抓屏、绝不注入桌面应用、绝不偷读私有数据库；工作区代码与本地登录态留在执行环境中，启用多机号池同步时由自有 Controller 以信封加密方式仅向已授权的受信 Node 下发凭据。

| 模块 | 核心职责 |
| --- | --- |
| **Node** | 设备注册、Harness 子进程托管、持久化 Outbox 结果投递、进程树生命周期管理与 `aib` CLI |
| [**Controller**](https://github.com/yttydcs/ai-builder-controller/blob/main/README.zh-CN.md) | 账号与项目作用域、命令队列、持久化会话历史、数据表与统一存储 |
| [**Dashboard**](https://github.com/yttydcs/ai-builder-dashboard/blob/main/README.zh-CN.md) | 设备管理、原生模型/技能目录、拖拽停靠工作台与会话控制 |

## 运行架构

```mermaid
flowchart LR
    UI["Dashboard 工作台"] <-->|"Session API"| C["Controller 控制面"]
    N["Windows / Linux Node<br/>宿主机或 Kubernetes Worker"] -->|"主动心跳与轮询"| C
    C -->|"下发待执行命令"| N
    N -->|"ACK 与事件断点续传"| C
    N <--> D["本地持久化命令状态与 Outbox"]
    N <-->|"ACP v1"| A["ACP Harnesses"]
    N <-->|"Codex App Server"| B["Codex"]
    N <-->|"Pi RPC"| P["Pi"]
```

## 60 秒快速启动

先启动 Controller 并初始化首个管理员账号，在 Dashboard 的 **设备（Devices）** 页面生成一次性设备注册令牌（Enrollment Token）。

### Docker（Worker 镜像）

```sh
git clone --depth 1 --branch v0.0.0 https://github.com/yttydcs/ai-builder-node.git
cd ai-builder-node
docker build --platform linux/amd64 -f Dockerfile.agent-worker \
  --build-arg INSTALL_CLAUDE=0 --build-arg INSTALL_ANTIGRAVITY=0 \
  --build-arg INSTALL_OPENCODE=0 --build-arg INSTALL_COPILOT=0 \
  --build-arg INSTALL_QWEN=0 --build-arg INSTALL_PI=0 \
  -t ai-builder-worker:local .
```

连接到 Controller 示例网络并完成注册：

```sh
docker run --rm -it --name ai-builder-worker --platform linux/amd64 \
  --network ai-builder-demo \
  -e AI_BUILDER_CONTROLLER_URL=http://ai-builder-controller:24000 \
  -e AI_BUILDER_WORKER_NAME=docker-worker \
  -v ai-builder-worker-home:/home/aibworker \
  -v ai-builder-worker-state:/var/lib/ai-builder-worker \
  -v ai-builder-worker-workspaces:/workspaces \
  ai-builder-worker:local
```

### 源码启动（Go 1.26+）

在本地创建 `node-config.json`（省略 `harnesses` 时自动启用内置 7 大预设）：

```json
{
  "controllerUrl": "http://127.0.0.1:24000",
  "name": "dev-workstation",
  "roots": ["/path/to/workspaces"],
  "capacity": 4
}
```

Linux / macOS：

```sh
go build -o ai-builder-node ./cmd/node
export AI_BUILDER_NODE_CONFIG="$HOME/.config/ai-builder/node-config.json"
export AI_BUILDER_NODE_STATE="$HOME/.local/state/ai-builder/node-state.json"
export AI_BUILDER_ENROLLMENT_TOKEN="<从 Dashboard 获取的一次性令牌>"
./ai-builder-node
```

Windows PowerShell：

```powershell
go build -o ai-builder-node.exe ./cmd/node
$env:AI_BUILDER_NODE_CONFIG = "$env:LOCALAPPDATA\AIBuilder\node-config.json"
$env:AI_BUILDER_NODE_STATE = "$env:LOCALAPPDATA\AIBuilder\private\node-state.json"
$env:AI_BUILDER_ENROLLMENT_TOKEN = "<从 Dashboard 获取的一次性令牌>"
.\ai-builder-node.exe
```

> 首次注册完成后，Node 会将凭据持久化到 `AI_BUILDER_NODE_STATE`（文件权限限制仅本用户可读），后续启动请移除 `AI_BUILDER_ENROLLMENT_TOKEN`。

## 支持的原生 Harness 与协议

| Harness | 协议 | 默认启动命令 |
| --- | --- | --- |
| **Codex** | Codex App Server | `codex app-server --listen stdio://` |
| **Antigravity CLI** | ACP v1 | `agy acp` |
| **Claude Code** | ACP v1（经 `claude-agent-acp`） | `claude-agent-acp` |
| **OpenCode** | ACP v1 | `opencode acp` |
| **GitHub Copilot CLI** | ACP v1 | `copilot --acp --stdio` |
| **Qwen Code** | ACP v1 | `qwen --acp` |
| **Pi** | Pi RPC | `pi --mode rpc` |

## 核心工程亮点

- **断网续传与幂等命令执行**：命令在执行前先持久化落盘，防止重连重复触发 prompt；事件与结果经持久化 Outbox 至少一次投递，网络波动时本地 Agent 子进程继续运行不中断。
- **操作系统级进程树清理**：Windows 使用 `Job Object (KILL_ON_JOB_CLOSE)` 托管子进程与 `.cmd` 派生树，Linux 使用独立进程组，节点退出时不遗留孤儿进程。
- **路径边界与符号链接校验**：所有会话与项目 `scopeCwd` 均解析真实规范路径并校验位于配置的 `roots` 之下，拒绝 UNC 与设备路径。
- **个人资源与 Skills/MCP 安全同步**：参见 [RESOURCE_SYNC.md](RESOURCE_SYNC.md)，支持哈希校验、备份与显式回滚，Skills/MCP 配置同步从不改写本地 CLI 登录凭据（多机号池凭据同步仅在显式启用账号托管时生效）。
- **OTA 自更新与签名诚实性**：`binary` 模式自更新在替换前强制校验体积、SHA-256 与最小环境 `--version` 自检；支持下载前离线 Ed25519 验签（编译期 `ReleasePublicKeyHex` 优先于 `AI_BUILDER_OTA_PUBLIC_KEY`，`AI_BUILDER_REQUIRE_SIGNED_OTA=true` 在未配有效公钥时 fail-closed），且心跳 `signedSelfUpdate` 仅在实际配置有效公钥时上报 `true`。
- **子进程最小凭据暴露**：`state.json`（含 `nodeToken`）强制仅本用户可读（Unix `0600` / Windows 受保护 DACL）；Harness、托管脚本、Git 与自检子进程剥离 `AI_BUILDER_*` 且绝不注入 `nodeToken`，仅按需注入作用域受限的 `AIB_SESSION_TOKEN` 供 `aib` CLI 调用并对输出做密钥脱敏。
- **内置 `aib` CLI**：同一二进制兼具 `aib` 命令行入口，支持项目记忆、会话与平台资源操作。

## 开发与验证

```sh
go test ./...
go vet ./...
```

## 开源协议

本项目基于 **GNU Affero General Public License v3.0 ([AGPL-3.0](LICENSE))** 开源。

如需商业双授权，请联系 **yttydcs@gmail.com**。
