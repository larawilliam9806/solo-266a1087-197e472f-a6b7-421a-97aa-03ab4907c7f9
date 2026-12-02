#!/usr/bin/env bash
# 演示请求: 上传 -> 取缓存 -> 撤回(级联失效) -> 撤回后迟到的上传被拒
# 用法: ./demo.sh [BASE_URL]   默认 http://127.0.0.1:8000
set -euo pipefail

BASE="${1:-${BASE_URL:-http://127.0.0.1:8000}}"
b64() { printf '%s' "$1" | base64 -w0; }

step() { printf '\n\033[1m== %s ==\033[0m\n' "$*"; }

step "1. 上传共享 SDK 制品 (无依赖)"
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

step "7. 撤回后迟到的上传: 仍引用失效的 SDK ($SDK_ID), 被拒 409 并指出失效编号"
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
