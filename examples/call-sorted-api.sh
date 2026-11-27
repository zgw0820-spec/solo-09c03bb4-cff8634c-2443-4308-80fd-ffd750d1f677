#!/usr/bin/env bash
# “声明两份 CSV 均按 request_id 原字符串非递减排列”的调用演示。
#
# 用法：
#   ./examples/call-sorted-api.sh            # 健康数据：重复号各自展开全部匹配
#   ./examples/call-sorted-api.sh inversion  # 尾部逆序：响应已开始后中止流
#   BASE_URL=http://your-host:8000 ./examples/call-sorted-api.sh
#
# 声明方式（二选一，效果相同）：
#   请求头   -H 'X-Input-Order: sorted-request-id'
#   查询参数 '?input_order=sorted-request-id'
set -euo pipefail

BASE_URL="${BASE_URL:-http://127.0.0.1:8000}"
DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
MODE="${1:-ok}"

if [[ "${MODE}" == "ok" ]]; then
  # 健康演示：requests 里 dup-1 有两条同号请求行，
  # 各自展开 attempts 中 dup-1 的全部两条尝试（按尝试文件原序），
  # solo-1 无匹配给 null，孤儿 orphan-1 不输出。
  echo "# 有序归并（声明 X-Input-Order: sorted-request-id），健康数据："
  curl -sS -N \
    -H 'X-Input-Order: sorted-request-id' \
    -F "requests=@${DIR}/sorted-requests.csv;type=text/csv" \
    -F "attempts=@${DIR}/sorted-attempts.csv;type=text/csv" \
    "${BASE_URL}/join"
  echo "# 期望结果可直接 diff："
  echo "#   ./examples/call-sorted-api.sh | diff - examples/sorted-expected-output.ndjson"
elif [[ "${MODE}" == "inversion" ]]; then
  # 逆序演示：attempts 末尾两条是 zz-tail -> aaa-tail（原字符串逆序），
  # 且它们的 request_id 在 requests 里根本不存在（不可能再匹配）。
  # 服务端仍会 drain 到文件尾核对顺序，发现逆序后中止已开始的流：
  # 已产出的 NDJSON 照常到达，但连接不会正常结束（curl 退出码非 0）。
  echo "# 尾部逆序演示：前 9 行正常产出，随后连接被服务端中止（curl 非零退出）："
  set +e
  curl -sS -N \
    -H 'X-Input-Order: sorted-request-id' \
    -F "requests=@${DIR}/sorted-requests.csv;type=text/csv" \
    -F "attempts=@${DIR}/sorted-attempts-tail-inversion.csv;type=text/csv" \
    "${BASE_URL}/join"
  rc=$?
  set -e
  echo "# curl 退出码=${rc}（非 0 = 流被中止，未作正常结束）"
else
  echo "未知模式：${MODE}（可选：ok | inversion）" >&2
  exit 2
fi
