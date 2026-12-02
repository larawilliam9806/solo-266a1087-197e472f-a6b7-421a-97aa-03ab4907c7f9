#!/usr/bin/env bash
# 演示请求:
#   1-8  原 JSON 协议: 上传 -> 取缓存 -> 撤回(级联失效) -> 迟到上传被拒 -> 恢复
#   9-11 流式协议: POST /artifacts + application/octet-stream 原始字节,
#                  cache_key/dependencies 走查询参数 -> 原 JSON 接口与 ?raw=1 读回比对
# 用法: ./demo.sh [BASE_URL]   默认 http://127.0.0.1:8000
set -euo pipefail

BASE="${1:-${BASE_URL:-http://127.0.0.1:8000}}"
b64() { printf '%s' "$1" | base64 -w0; }

step() { printf '\n\033[1m== %s ==\033[0m\n' "$*"; }

step "1. 上传共享 SDK 制品 (JSON, 无依赖)"
SDK=$(curl -sS -X POST "$BASE/artifacts" -H 'Content-Type: application/json' \
  -d "{\"cache_key\": \"sdk-linux-x64\", \"content_b64\": \"$(b64 'sdk-v1-binary')\", \"dependencies\": []}")
echo "$SDK"
SDK_ID=$(python3 -c 'import json,sys; print(json.load(sys.stdin)["id"])' <<<"$SDK")

step "2. 上传应用制品, 依赖 SDK ($SDK_ID)"
APP=$(curl -sS -X POST "$BASE/artifacts" -H 'Content-Type: application/json' \
  -d "{\"cache_key\": \"app-linux-x64\", \"content_b64\": \"$(b64 'app-built-with-sdk-v1')\", \"dependencies\": [$SDK_ID]}")
echo "$APP"
APP_ID=$(python3 -c 'import json,sys; print(json.load(sys.stdin)["id"])' <<<"$APP")

step "3. 上传测试制品, 依赖应用 ($APP_ID) —— 间接依赖 SDK"
TEST=$(curl -sS -X POST "$BASE/artifacts" -H 'Content-Type: application/json' \
  -d "{\"cache_key\": \"app-tests\", \"content_b64\": \"$(b64 'test-results')\", \"dependencies\": [$APP_ID]}")
echo "$TEST"

step "4. 按键取缓存 sdk-linux-x64 / app-linux-x64 (命中)"
curl -sS "$BASE/cache/sdk-linux-x64"; echo
curl -sS "$BASE/cache/app-linux-x64"; echo

step "5. 值班员撤回编错的 SDK ($SDK_ID): 直接与间接依赖一并失效"
curl -sS -X POST "$BASE/artifacts/$SDK_ID/revoke"; echo

step "6. 再取缓存: 三个键全部未命中, 流水线重建"
curl -sS "$BASE/cache/sdk-linux-x64"; echo
curl -sS "$BASE/cache/app-linux-x64"; echo
curl -sS "$BASE/cache/app-tests"; echo

step "7. 撤回后迟到的 JSON 上传: 仍引用失效的 SDK ($SDK_ID), 被拒 409 并指出失效编号"
curl -sS -X POST "$BASE/artifacts" -H 'Content-Type: application/json' \
  -d "{\"cache_key\": \"late-upload\", \"content_b64\": \"$(b64 'stale')\", \"dependencies\": [$SDK_ID]}" \
  -w '\nHTTP %{http_code}\n'

step "8. 重新上传修复后的 SDK, 再上传依赖它的应用, 缓存恢复命中"
SDK2=$(curl -sS -X POST "$BASE/artifacts" -H 'Content-Type: application/json' \
  -d "{\"cache_key\": \"sdk-linux-x64\", \"content_b64\": \"$(b64 'sdk-v2-binary')\", \"dependencies\": []}")
echo "$SDK2"
SDK2_ID=$(python3 -c 'import json,sys; print(json.load(sys.stdin)["id"])' <<<"$SDK2")
curl -sS -X POST "$BASE/artifacts" -H 'Content-Type: application/json' \
  -d "{\"cache_key\": \"app-linux-x64\", \"content_b64\": \"$(b64 'app-built-with-sdk-v2')\", \"dependencies\": [$SDK2_ID]}"; echo
curl -sS "$BASE/cache/sdk-linux-x64"; echo
curl -sS "$BASE/cache/app-linux-x64"; echo

# ---------------------------------------------------------------------------
# 9-11. 流式上传大制品: 原始字节 + 查询参数; 原取缓存接口读回相同字节
# ---------------------------------------------------------------------------
step "9. 生成 16MiB 示例大制品, 用 application/octet-stream 流式上传"
STREAM_FILE=$(mktemp /tmp/ci-stream-artifact.XXXXXX.bin)
READBACK_FILE=$(mktemp /tmp/ci-stream-readback.XXXXXX.bin)
trap 'rm -f "$STREAM_FILE" "$READBACK_FILE"' EXIT
python3 - "$STREAM_FILE" <<'PY'
import sys
# 确定性 16MiB 字节流(256KiB 块 x 64), 便于逐字节比对
block = bytes(range(256)) * 1024
with open(sys.argv[1], "wb") as f:
    for _ in range(64):
        f.write(block)
PY
ls -lh "$STREAM_FILE" | awk '{print "本地制品大小:", $5}'

# cache_key 与依赖编号放在查询参数; dependencies 也支持逗号分隔/重复参数
STREAM_RESP=$(curl -sS -X POST \
  "$BASE/artifacts?cache_key=stream-demo-bin&dependencies=${SDK2_ID}" \
  -H 'Content-Type: application/octet-stream' \
  --data-binary "@$STREAM_FILE" -w '\nHTTP_STATUS:%{http_code}')
echo "$STREAM_RESP" | sed '$d'
STREAM_STATUS=$(printf '%s' "$STREAM_RESP" | sed -n 's/^HTTP_STATUS://p')
if [ "$STREAM_STATUS" != "201" ]; then
  echo "流式上传失败, HTTP $STREAM_STATUS" >&2
  exit 1
fi
STREAM_ID=$(printf '%s' "$STREAM_RESP" | sed '$d' \
  | python3 -c 'import json,sys; print(json.load(sys.stdin)["id"])')
echo "流式上传成功, 新制品编号: $STREAM_ID"

step "10. 用原 GET /cache/{key} (JSON + base64) 读回并逐字节校验"
curl -sS "$BASE/cache/stream-demo-bin" \
  | python3 -c '
import base64, hashlib, json, sys
resp = json.load(sys.stdin)
want_id = int(sys.argv[1])
with open(sys.argv[2], "rb") as f:
    want = f.read()
got = base64.b64decode(resp["content_b64"])
assert resp["hit"] is True, resp
assert resp["artifact_id"] == want_id, (resp["artifact_id"], want_id)
assert got == want, "base64 readback bytes mismatch"
print("JSON 接口读回逐字节一致: id=%s %d bytes sha256=%s"
      % (resp["artifact_id"], len(got), hashlib.sha256(got).hexdigest()[:16]))
' "$STREAM_ID" "$STREAM_FILE"

step "11. 用 ?raw=1 流式接口读回原始字节, cmp 逐字节比对"
curl -sS "$BASE/cache/stream-demo-bin?raw=1" -D "$READBACK_FILE.headers" -o "$READBACK_FILE"
grep -i '^X-Artifact-Id:' "$READBACK_FILE.headers" | tr -d '\r'
cmp "$STREAM_FILE" "$READBACK_FILE" && echo "raw 读回与上传字节完全一致 (cmp OK)"

cat <<'EOF'

演示完成。更严格的流式/并发/中断/重启场景请运行:
  python3 stream_selftest.py http://127.0.0.1:8000
(覆盖: 8/96MiB 往返哈希、慢传期间撤回依赖 -> 409 失效编号、
  接收中断清理暂存、kill -9 后重启清扫残留、已提交制品仍可取用)
EOF
