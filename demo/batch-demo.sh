#!/usr/bin/env bash
# 取包批次演示：建批 -> 换库 -> 凭批次号取包 -> 挡下架 -> 关批。
#
# 每次运行都上传两个内容唯一的新包来建批，因此可以反复执行。
#
# 用法：
#   ./demo/batch-demo.sh
#   BASE_URL=http://host:port ./demo/batch-demo.sh
set -euo pipefail

BASE_URL="${BASE_URL:-http://127.0.0.1:8000}"

c() { printf '\n\033[1;36m== %s ==\033[0m\n' "$*"; }
req() { # 打印请求再发请求，JSON 自动美化；返回码写进 LAST_CODE
  local method="$1" path="$2"; shift 2 || true
  printf '\n\033[1;33m%s %s%s\033[0m\n' "$method" "$BASE_URL" "$path"
  LAST_CODE=$(curl -sS -o /tmp/batch-demo-body -w '%{http_code}' -X "$method" \
    "$BASE_URL$path" "$@")
  echo "HTTP $LAST_CODE"
  if python3 -m json.tool /tmp/batch-demo-body >/dev/null 2>&1; then
    python3 -m json.tool /tmp/batch-demo-body
  else
    cat /tmp/batch-demo-body; echo
  fi
  return 0
}

status() { curl -sS -o /dev/null -w '%{http_code}' "$@"; }
digest_of() {
  python3 - "$1" <<'PY'
import hashlib, sys
print(hashlib.sha256(sys.argv[1].encode()).hexdigest())
PY
}

RUN_ID="$(date +%s)-$RANDOM"
A_TEXT="libbatch-${RUN_ID}-a payload"
B_TEXT="libbatch-${RUN_ID}-b payload"
A_SHA=$(digest_of "$A_TEXT")
B_SHA=$(digest_of "$B_TEXT")
NAME_A="libbatch-${RUN_ID}-a"
NAME_B="libbatch-${RUN_ID}-b"
# 固定摘要：预置 libalpha:1.0 的内容（仅用于演示“清单外摘要”）
ALPHA_10=$(digest_of 'libalpha-1.0 payload
')

c "0. 健康检查"
req GET /health

c "1. 上传两个内容唯一的新包（演示可反复执行；换库后它们会从现库消失）"
printf 'new %s:0.1 ...\n' "$NAME_A"
A_SHA=$(printf '%s' "$A_TEXT" | curl -sS -X POST "$BASE_URL/v1/artifacts" \
  -H "X-Artifact-Name: $NAME_A" -H 'X-Artifact-Tag: 0.1' \
  --data-binary @- | python3 -c 'import json,sys;print(json.load(sys.stdin)["sha256"])')
printf 'new %s:0.1 sha256=%s\n' "$NAME_A" "$A_SHA"
printf 'new %s:0.2 ...\n' "$NAME_B"
B_SHA=$(printf '%s' "$B_TEXT" | curl -sS -X POST "$BASE_URL/v1/artifacts" \
  -H "X-Artifact-Name: $NAME_B" -H 'X-Artifact-Tag: 0.2' \
  --data-binary @- | python3 -c 'import json,sys;print(json.load(sys.stdin)["sha256"])')
printf 'new %s:0.2 sha256=%s\n' "$NAME_B" "$B_SHA"

c "2. 建批：两个新包（整批在同一现库核对索引与文件）"
req POST /v1/batches -H 'Content-Type: application/json' \
  -d "{\"items\":[
        {\"name\":\"$NAME_A\",\"tag\":\"0.1\",\"sha256\":\"$A_SHA\"},
        {\"name\":\"$NAME_B\",\"tag\":\"0.2\",\"sha256\":\"$B_SHA\"}]}"
BATCH_ID=$(python3 -c 'import json;print(json.load(open("/tmp/batch-demo-body"))["batch_id"])')
echo "批次号：$BATCH_ID"

c "3. 整批拒绝：清单混入一个不存在的包，整批 409，不开放部分下载"
GHOST=$(printf 'ghost-%s' "$RUN_ID" | python3 -c 'import hashlib,sys;print(hashlib.sha256(sys.stdin.buffer.read()).hexdigest())')
req POST /v1/batches -H 'Content-Type: application/json' \
  -d "{\"items\":[
        {\"name\":\"$NAME_A\",\"tag\":\"0.1\",\"sha256\":\"$A_SHA\"},
        {\"name\":\"libghost\",\"tag\":\"9.9\",\"sha256\":\"$GHOST\"}]}"

c "4. 换现库：prepare + commit 冷备快照（新包不在快照里，现库查询会消失）"
req POST /admin/recovery/prepare -H 'Content-Type: application/json' \
  -d '{"snapshot":"snap-2026-11-good"}'
req POST /admin/recovery/commit
echo -n "现库里还能查到 $NAME_A 吗？ -> "; status "$BASE_URL/v1/artifacts/$NAME_A/tags/0.1"; echo "（404=已随换库消失）"

c "5. 换库后仍凭批次号取包：批次保留文件自包含，只能取该批清单内的摘要"
echo -n "batch 内 $NAME_A:0.1 -> "; status "$BASE_URL/v1/batches/$BATCH_ID/blobs/$A_SHA"; echo
echo -n "batch 内 $NAME_B:0.2 -> "; status "$BASE_URL/v1/batches/$BATCH_ID/blobs/$B_SHA"; echo
echo -n "不在该批的固定摘要 libalpha:1.0 -> "; status "$BASE_URL/v1/batches/$BATCH_ID/blobs/$ALPHA_10"; echo

c "6. 取包时挡下架：下架 $NAME_B:0.2 后该批不再提供它"
req POST /admin/takedowns -H 'Content-Type: application/json' \
  -d "{\"sha256\":\"$B_SHA\",\"reason\":\"emergency during build fetch\"}"
echo -n "batch 内 $NAME_B:0.2 -> "; status "$BASE_URL/v1/batches/$BATCH_ID/blobs/$B_SHA"; echo
echo -n "batch 内 $NAME_A:0.1 -> "; status "$BASE_URL/v1/batches/$BATCH_ID/blobs/$A_SHA"; echo

c "7. 关闭批次：之后该批不再受理下载，并释放保留文件（其他批次不受影响）"
req DELETE "/v1/batches/$BATCH_ID"
echo -n "关闭后取包 -> "; status "$BASE_URL/v1/batches/$BATCH_ID/blobs/$A_SHA"; echo

c "演示完成。fail-closed（下架库读不到 -> 批次取包 503）见 README。"
