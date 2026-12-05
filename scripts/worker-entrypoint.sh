#!/bin/sh
set -eu
umask 077
: "${AI_BUILDER_CONTROLLER_URL:?AI_BUILDER_CONTROLLER_URL is required}"
home_dir="${HOME:-/home/node}"
export AI_BUILDER_NODE_CONFIG="${AI_BUILDER_NODE_CONFIG:-$home_dir/.ai-builder/node-config.json}"
export AI_BUILDER_NODE_STATE="${AI_BUILDER_NODE_STATE:-$home_dir/.ai-builder/node-state.json}"
worker_name="${AI_BUILDER_WORKER_NAME:-$(hostname)}"
worker_roots="${AI_BUILDER_ROOTS:-/workspace}"
worker_capacity="${AI_BUILDER_CAPACITY:-1}"
mkdir -p "$(dirname "$AI_BUILDER_NODE_CONFIG")" "$(dirname "$AI_BUILDER_NODE_STATE")"
chmod -R go-rwx "$(dirname "$AI_BUILDER_NODE_CONFIG")" "$(dirname "$AI_BUILDER_NODE_STATE")" 2>/dev/null || true
if [ -d "$home_dir/.ssh" ]; then
  chmod -R go-rwx "$home_dir/.ssh" 2>/dev/null || true
fi
if [ -f "$AI_BUILDER_NODE_STATE" ]; then
  chmod 0600 "$AI_BUILDER_NODE_STATE"
fi
if command -v git >/dev/null 2>&1; then
  git config --global --replace-all safe.directory /workspace 2>/dev/null || true
fi
temporary="$(mktemp "${AI_BUILDER_NODE_CONFIG}.XXXXXX")"
trap 'rm -f "$temporary"' EXIT HUP INT TERM
if command -v jq >/dev/null 2>&1; then
  jq --null-input --arg controller "$AI_BUILDER_CONTROLLER_URL" --arg name "$worker_name" --arg roots "$worker_roots" --arg cap "$worker_capacity" '
    {controllerUrl:$controller,allowInsecureHTTP:($controller|startswith("http://")),name:$name,capacity:($cap|tonumber),
     roots:(if ($roots|startswith("[")) then ($roots|fromjson) else ($roots|split(",")) end),
     disableAutoDiscovery:false,pollIntervalMs:1000,heartbeatIntervalMs:5000,
     harnesses:[]}' > "$temporary"
elif command -v node >/dev/null 2>&1; then
  node - "$AI_BUILDER_CONTROLLER_URL" "$worker_name" "$worker_roots" "$worker_capacity" > "$temporary" <<'JS'
const [controller, name, rootsRaw, capRaw] = process.argv.slice(2);
const roots = rootsRaw.startsWith("[") ? JSON.parse(rootsRaw) : rootsRaw.split(",");
const capacity = Math.max(1, Number.parseInt(capRaw, 10) || 1);
process.stdout.write(JSON.stringify({
  controllerUrl: controller,
  allowInsecureHTTP: controller.startsWith("http://"),
  name,
  capacity,
  roots,
  disableAutoDiscovery: false,
  pollIntervalMs: 1000,
  heartbeatIntervalMs: 5000,
  harnesses: [],
}));
JS
else
  python3 - "$AI_BUILDER_CONTROLLER_URL" "$worker_name" "$worker_roots" "$worker_capacity" > "$temporary" <<'PY'
import json, sys
controller, name, roots_raw, cap_raw = sys.argv[1], sys.argv[2], sys.argv[3], sys.argv[4]
roots = json.loads(roots_raw) if roots_raw.startswith("[") else roots_raw.split(",")
try:
    capacity = max(1, int(cap_raw))
except ValueError:
    capacity = 1
print(json.dumps({
    "controllerUrl": controller,
    "allowInsecureHTTP": controller.startswith("http://"),
    "name": name,
    "capacity": capacity,
    "roots": roots,
    "disableAutoDiscovery": False,
    "pollIntervalMs": 1000,
    "heartbeatIntervalMs": 5000,
    "harnesses": [],
}))
PY
fi
mv -f "$temporary" "$AI_BUILDER_NODE_CONFIG"
trap - EXIT HUP INT TERM
exec /usr/local/bin/ai-builder-node
