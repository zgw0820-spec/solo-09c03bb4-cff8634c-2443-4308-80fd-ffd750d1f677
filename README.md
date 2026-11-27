# 请求日志 × 上游尝试日志 — 低内存左联接 API

网关值班排障用：把**请求日志**和**上游尝试日志**两份带 `request_id` 的 UTF-8 CSV
做左联接，按**请求文件的行序**以 **NDJSON 流**返回。同一个 `request_id` 有 N 条尝试，
就输出 N 条 `请求行 × 尝试行` 记录，尝试按**尝试文件原行序**排列；没有匹配尝试的请求
也输出一行，`attempt` 为 `null`；尝试日志里的孤儿 `request_id` 不输出。

服务提供两条执行路径：

- **默认路径（不声明顺序）**：把尝试日志全量扫一次，写入临时目录里的磁盘 SQLite
  索引后逐行联接。输入不需要有序，断连即停工清理。
- **有序归并路径（声明两份 CSV 都已按 `request_id` 原字符串非递减排列，允许同号）**：
  不建 SQLite 索引、不另存整份日志、不需要作业目录，两份文件各持一个逐行读取器归并，
  同号请求行的后续展开只 `seek` 回读该号对应的尝试段。发现实际逆序即失败，
  响应已开始就中止流，不作正常结束。

```json lines
{"request": {"request_id": "r1", "path": "/a"}, "attempt": {"request_id": "r1", "n": "9"}}
{"request": {"request_id": "r2", "path": "/b"}, "attempt": {"request_id": "r2", "n": "1"}}
{"request": {"request_id": "r2", "path": "/b"}, "attempt": {"request_id": "r2", "n": "2"}}
{"request": {"request_id": "r3", "path": "/c"}, "attempt": null}
```

---

## 1. 用 Docker Compose 启动

```bash
docker compose up --build
# 健康检查： curl http://127.0.0.1:8000/healthz
```

服务监听容器内 `8000`，并映射到宿主机 <http://127.0.0.1:8000>。
镜像以非 root 用户运行，自带 HEALTHCHECK。

本地直接用 Python 跑（Python 3.11+）：

```bash
pip install -r requirements.txt
uvicorn app.main:app --host 0.0.0.0 --port 8000
```

## 2. 可直接调用的 API 示例

仓库自带 `examples/requests.csv`、`examples/attempts.csv`，在服务启动后：

```bash
# 方式一：封装好的脚本
./examples/call-api.sh

# 方式二：原始 curl（-N 逐行输出，立即看到 NDJSON）
curl -N -sS \
  -F "requests=@examples/requests.csv;type=text/csv" \
  -F "attempts=@examples/attempts.csv;type=text/csv" \
  http://127.0.0.1:8000/join

# 期望结果（可直接 diff）
./examples/call-api.sh | diff - examples/expected-output.ndjson
```

Python（requests 流式逐行读取，见 `examples/call_api_python.py`）：

```python
import json, requests
with open("examples/requests.csv","rb") as f1, open("examples/attempts.csv","rb") as f2:
    r = requests.post("http://127.0.0.1:8000/join",
                      files={"requests": ("requests.csv", f1),
                             "attempts": ("attempts.csv", f2)},
                      stream=True)
    resp.raise_for_status()
    for line in r.iter_lines():          # 不等整份结果，逐行处理
        if line:
            print(json.loads(line))
```

浏览器打开 <http://127.0.0.1:8000/demo> 可选择两份 CSV 直接试，
页面上的“停止（断连）”按钮可验证客户端断开后服务立即停工清理。

### 2.1 声明输入有序：跳过 SQLite 索引（有序归并路径）

当两份 CSV 都已按 `request_id` **原字符串**从小到大排列（同号相邻、允许重复），
调用方可以声明这一点，服务端改走有序归并：**不建全量索引、不另存整份日志、
不创建作业目录**，首行结果无需等待整份尝试日志落盘。

声明方式（二选一，同时给时取值必须一致，否则 `400`）：

```bash
# 请求头
curl -N -sS -H 'X-Input-Order: sorted-request-id' \
  -F "requests=@examples/sorted-requests.csv;type=text/csv" \
  -F "attempts=@examples/sorted-attempts.csv;type=text/csv" \
  http://127.0.0.1:8000/join

# 或查询参数
curl -N -sS \
  "http://127.0.0.1:8000/join?input_order=sorted-request-id" \
  -F "requests=@examples/sorted-requests.csv;type=text/csv" \
  -F "attempts=@examples/sorted-attempts.csv;type=text/csv"

# 仓库自带演示脚本：健康数据（可 diff 期望输出）与尾部逆序中止两种模式
./examples/call-sorted-api.sh ok
./examples/call-sorted-api.sh ok | \
  sed -n '/^{/p' | diff - examples/sorted-expected-output.ndjson
./examples/call-sorted-api.sh inversion   # 9 行正常产出后连接被中止，curl 非零退出
```

语义与保证：

- 输出 schema、请求原序、尝试原序、无匹配给 `null`、孤儿尝试不输出，
  与默认路径**逐行一致**（有对拍测试）。
- 同号请求行各自展开该号的全部匹配尝试；第一条同号请求行顺扫该尝试段，
  后续同号请求行只 `seek` 回读 `[该号段起点, 该号段终点)`，读完立即回到段末，
  归并指针只向前。两个读取器任何时刻只保留当前一行，同号尝试再多也不整段入内存。
- 顺序按 `request_id` 原字符串逐行核对（Python 字典序，即 UTF-8 字节序），
  **即使剩余尝试不可能再匹配也照核对**：请求全部处理完后仍 drain 到尝试文件尾。
  发现逆序抛 `CsvOrderError`；若 200 响应头/部分正文已发出，无法再改状态码，
  服务端记录异常并直接中止流，调用方会观察到连接非正常结束（如 curl 退出码 18），
  不会收到正常结束。
- 不声明时完全沿用默认 SQLite 路径，同一份乱序数据照常出数，断连照旧停工清理。

### 接口约定

| 项 | 内容 |
| --- | --- |
| 路径 | `POST /join`（同义：`/api/join`、`/v1/join`） |
| 入参 | `multipart/form-data` 两个文件字段：`requests`、`attempts` |
| 顺序声明（可选） | 请求头 `X-Input-Order: sorted-request-id` 或查询参数 `?input_order=sorted-request-id`：声明两份 CSV 均按 `request_id` 原字符串非递减排列（允许同号），走有序归并、不建索引；给其他值或两处取值冲突 → `400` |
| 兼容 | 常见别名 `request(s)_log/file/csv`、`attempt(s)_log/file/csv`、`upstream_attempts`、`req`/`att` 等；两个字段名都不认识但恰好两个文件时按表单顺序识别；也接受同名字段直接给 CSV 文本、`application/json`（`{"requests":"<CSV>","attempts":"<CSV>"}`）、`x-www-form-urlencoded` |
| 表头 | 两份 CSV 都必须含 `request_id` 列（大小写不敏感兜底；兼容 UTF-8 BOM） |
| 成功响应 | `200`，`Content-Type: application/x-ndjson; charset=utf-8`，附加 `X-Accel-Buffering: no` |
| 记录结构 | `{"request": {列: 值}, "attempt": {列: 值} \| null}`，CSV 值一律按字符串保留 |
| 客户端错误 | 缺文件 / 缺 `request_id` 列 / 空 CSV / 非法顺序声明 → `400`；不支持的 Content-Type → `415`，均为 JSON 错误 |
| 有序路径逆序 | 响应头发出前发现的结构问题仍可 `400`；流开始后才发现的逆序无法改状态码，服务端中止流（非正常结束），不发污染 schema 的错误事件行 |
| 健康检查 | `GET /healthz` → `{"status":"ok"}` |

## 3. 内存、断连、清理是怎么保证的

核心代码在 `app/join_core.py`，HTTP/生命周期在 `app/main.py`。

### 3.1 默认路径：一次性磁盘 SQLite 索引（不声明顺序时）

1. **尝试日志只扫一次，不按请求重扫。**
   第一阶段把 attempts 顺序读一遍，按固定批次（默认 1000 行，
   `CSVJOIN_BATCH_SIZE` 可调）写入临时目录里的 SQLite：

   ```sql
   CREATE TABLE attempt_index (
       request_id TEXT NOT NULL,
       seq        INTEGER NOT NULL,   -- 尝试在原文件中的记录序号
       payload    TEXT NOT NULL,      -- 该行的 JSON 对象
       PRIMARY KEY (request_id, seq)
   ) WITHOUT ROWID;
   ```

   复合主键本身就是 `(request_id, seq)` 聚簇磁盘索引。实测查询计划：
   `SEARCH attempt_index USING PRIMARY KEY (request_id=?)`。
   每个 request 走一次索引查询，**不会为每条请求重扫尝试文件**。

2. **算子内存不随输入 / 匹配行数增长。**
   - Python 侧只有固定大小的插入批次，用完即 `clear()`；
   - SQLite 页缓存用 `PRAGMA cache_size=-8192` 封在约 8 MiB，
     `journal_mode=OFF`、`synchronous=OFF`（一次性可丢弃库）；
   - 取匹配尝试始终 `cursor.fetchone()` 逐行拉，**不用 `fetchall()`**，
     所以某个 `request_id` 命中几百万条也不会攒在内存；
   - NDJSON 一条 pair `yield` 一行，Starlette 逐块发送并带背压，
     算子内不保存整份结果。
   - 上传本身由 `python-multipart`/Starlette 按 1 MiB 阈值 spool 到磁盘。

3. **顺序。** 请求 CSV 逐行驱动；同一 `request_id` 的尝试
   `ORDER BY seq ASC`（主键天然有序），即尝试文件原行序。

### 3.2 有序归并路径（声明 `sorted-request-id` 时）

1. **不建索引、不另存整份日志、不需要作业目录。**
   两个 `_OrderedCsvReader` 各持一份文件的逐行读取器（用 `readline()`
   喂给 `csv.reader`，保证 `TextIOWrapper.tell/seek` 可用），归并指针
   单调向前：跳过更小的孤儿尝试段，命中同号段就逐行展开。

2. **同号请求行只回读该号对应的尝试段。**
   第一条同号请求行顺扫该尝试段时记录段首/段尾两个不透明文件位置；
   之后每条同号请求行 `seek` 回段首、逐行读到段尾，再 `seek` 回段尾
   继续归并。任何时刻两个读取器都只保留当前一行，**同号尝试再多也不
   整段入内存**；也没有把整份 attempts 复制到任何地方。

3. **顺序逐行核对，孤儿/尾部也不豁免。**
   正向扫描时当前 `request_id` 小于此前见过的最大 id 即抛 `CsvOrderError`
   （回读已核对过的同号段时静默，但不重置顺序基线，因此回到段尾后
   段后第一行的逆序仍能被抓到）。请求全部处理完后仍 drain 尝试文件到
   EOF——**即使余下尝试不可能再匹配，也要核对顺序**。

4. **输出同构、断连同策略。**
   与默认路径逐行对拍一致；每 1024 条产出做一次 `is_disconnected` 探针，
   发现断连立即跳出全部循环（探针返回值驱动，不会继续跑完），
   真实 ASGI 取消也会在 `yield` 边界落地。该路径没有作业目录，
   `finally` 里只关闭两个 CSV 包装器（连带关闭上传 spool 文件）。

### 3.3 两条路径共同的生命周期约定

- **客户端断开就停。** 双保险：批次 / 输出探针之间
  `await request.is_disconnected()` 并 `await asyncio.sleep(0)`
  让出事件循环，发现断开立即停止；uvicorn(ASGI) + Starlette 还会在
  连接断开时直接取消流式任务，取消异常在批次 / `yield` 边界落地。
- **无论正常还是异常都清理本次临时文件。** 默认路径每次请求用
  `tempfile.mkdtemp(prefix="csvjoin-")` 建独立作业目录（可用
  `CSVJOIN_TMPDIR` 指定根目录），流式生成器最外层
  `finally: shutil.rmtree(job_dir, ignore_errors=True)`；有序归并路径
  根本不建作业目录。CSV 包装器关闭时连带关闭 `UploadFile.file`，
  其 spool 临时文件也会立即删除。每个作业独立，并发互不干扰。

## 4. 试跑验证结果（交付前对照改动执行）

### 4.1 自动化测试：52/52 通过

```bash
pip install -r requirements-dev.txt
PYTHONPATH=. python3 -m pytest
# 52 passed
```

默认路径覆盖（原有 27 项，全部保持通过）：左联接顺序 / 一对多 /
`attempt=null` / 孤儿尝试不输出 / 空 attempts / 重复请求行 / 空行与中文
UTF-8 / 缺 `request_id` 报错 / 索引阶段断连早停 / `aclose()` 取消清理 /
查询计划走主键 / multipart 多别名字段 / 任意两文件兜底 / JSON /
urlencoded / 400 / 415 / 正常与校验失败后的临时目录清理 /
仓库示例文件端到端。

有序归并路径新增 25 项：同号请求行各自展开（含段回读）/ 无匹配 null /
孤儿尝试不输出 / 不建作业目录与 SQLite / 与默认路径逐行对拍 /
仓库有序示例端到端 / requests 逆序报错 / attempts 中段逆序报错 /
**尾部不可能再匹配的孤儿段逆序仍报错** / 同号允许 / 引号内换行字段的
回读完整性 / 仅表头 attempts / 不可 seek 流报错 / 断连探针早停 /
HTTP 头与查询参数两种声明 / 冲突与非法取值 400 / 流开始后逆序中止
（TestClient 下表现为 `CsvOrderError` 透传、非正常结束）/ 未声明时
乱序输入仍走默认路径完整出数。

默认路径内存恒定性用 `tracemalloc` 做了 2 万 vs 20 万匹配行的对照
（`tests/test_join_core.py::test_memory_does_not_grow_with_match_count`）：

```text
tracemalloc peak: 20k=0.32 MiB   200k=0.26 MiB
```

10 倍匹配行数，峰值分配没有增长（断言增量 < 8 MiB、绝对值 < 30 MiB）。

有序归并路径用 200 vs 2000 条同号请求行（每条都 seek 回读同一个
500 行尝试段，输出量 10 倍）做对照
（`test_sorted_memory_does_not_grow_with_dup_count`）：

```text
sorted tracemalloc peak: 200dups=0.10MiB 2000dups=0.09MiB
```

回读次数与输出行数翻 10 倍，峰值不增长。另做过一次 2 万行同号尝试段 ×
30 条同号请求行（60 万条产出、该段被 seek 回读 30 次）的压力跑：
`tracemalloc` 峰值 0.10 MiB、进程 maxRSS 21.3 MiB、60 万条计数精确一致。

### 4.2 真实 uvicorn + curl 现场：20/20 通过

```bash
PYTHONPATH=/tmp/pylibs python3 scripts/live_verify.py
# 本机沙箱用缩减规模跑：HOT_ROWS=200000 MIX_ROWS=300000 \
#   VERIFY_DIR=/tmp/csvjoin-verify-small PYTHONPATH=/tmp/pylibs \
#   python3 scripts/live_verify.py
```

该脚本会拉起真实 uvicorn，用真实 curl 制造中途断连并采样
`/proc/<pid>/status`；A–E 为默认路径场景，F 为本次新增的有序归并场景。
缩减规模下的实测结果：

```text
[PASS] A examples 顺序与 null
[PASS] A 正常结束无临时目录残留
[PASS] B 出数中断连：已收到数据后停止
[PASS] B 出数中断连：临时目录已清理
[PASS] C 索引阶段确实开始
[PASS] C 断连后停止继续索引
[PASS] C 断连停止被日志记录
[PASS] C 索引中断连：临时目录已清理
[PASS] D 大匹配量输出条数正确
[PASS] D 服务器峰值 RSS < 150MiB
[PASS] D RSS 相对增长 < 60MiB
[PASS] D 正常大作业后临时目录清理
[PASS] E 两个并发作业均得到 6 行
[PASS] E 并发作业后无临时目录残留
[PASS] F 有序归并：输出与期望一致且 curl 正常结束
[PASS] F 有序归并：同号请求行各自展开全部尝试
[PASS] F 有序归并：不建索引临时目录
[PASS] F 尾部逆序：响应已开始后中止（curl 非零退出）
[PASS] F 尾部逆序后无临时目录残留
[PASS] F 未声明时沿用默认索引路径（逆序数据也完整出数）
20/20 passed
```

F 组逆序场景的真实服务端日志实证：

```text
app.join_core.CsvOrderError: attempts CSV 在第 13 条正向数据行出现逆序：
request_id 'aaa-tail' 小于此前见过的 'zz-tail'；声明了 sorted-request-id
就必须按 request_id 原字符串非递减排列（允许同号相邻）
```

真实 curl 侧：前 9 行 NDJSON 正常到达，随后连接被中止，
curl 退出码 18（`CURLE_PARTIAL_FILE`，传输未正常结束）。

### 4.3 演示脚本现场

```bash
./examples/call-sorted-api.sh ok          # 9 行，可与 sorted-expected-output.ndjson diff
./examples/call-sorted-api.sh inversion   # 9 行后中止，脚本打印 curl 退出码=18
```

## 5. 目录结构

```text
app/
  main.py          # FastAPI 路由、入参兼容、顺序声明解析、StreamingResponse、作业目录清理
  join_core.py     # 两条路径：一次性 SQLite 磁盘索引 + 有序归并（不依赖 Web 层）
examples/
  requests.csv / attempts.csv / expected-output.ndjson   # 默认路径示例
  sorted-requests.csv / sorted-attempts.csv              # 有序归并示例（含重复号）
  sorted-attempts-tail-inversion.csv                     # 同一数据的尾部逆序版本
  sorted-expected-output.ndjson                          # 有序归并期望输出
  call-api.sh / call-sorted-api.sh / call_api_python.py
tests/             # pytest 算子级 + HTTP 级用例（52 个）
scripts/
  live_verify.py   # 真实服务器断连 / 清理 / RSS / 有序归并验证（标准库 + curl）
Dockerfile
docker-compose.yml
requirements.txt / requirements-dev.txt
```

## 6. 还有哪些没做 / 已知边界（如实说明）

- **本沙箱没有 Docker / daemon**，因此 `docker compose up --build`
  没能在我这边实际执行；compose 文件未改动（本次需求不涉及部署形态），
  已用等价的本地 uvicorn（Python 3.11 + 锁定版本依赖）跑完上述全部
  关键场景，Dockerfile/compose 仅做静态保留，镜像构建本身未在本机验证。
- **有序归并要求流可随机访问**：multipart 上传由 python-multipart
  spool 到磁盘、JSON/urlencoded 体在内存，二者都可 seek；不可 seek 的
  流会在响应头发出前直接 `400`。
- **顺序按 `request_id` 原字符串比较（Python 字典序）**，不是数值序：
  例如 `r10 < r9`。调用方声明前需自行保证排序口径一致（零填充或定长 id
  可避免歧义）。服务端只核对非递减，不替调用方排序。
- **内存保证针对“行数”维度**：固定批次/单行缓冲、逐行取数、逐行输出。
  若单个 CSV 字段本身大到反常（例如一行里塞几百 MiB），这一行仍需进内存，
  即内存复杂度为 `O(max_row_size)`（默认路径再加 `O(batch_size)`），
  而不是严格 `O(1)`。
- CSV 按标准库 `csv` 解析，支持引号内换行（回读位置按字节 cookie 记录，
  多行字段已专门测试）；重名列以后值覆盖前值，空表头用 `_column_n`
  兜底；尾部缺列补 `null`，超出表头的列忽略。
- 没有加鉴权 / TLS / 多副本编排：服务定位为内网值班工具，
  如需公网暴露请放在网关或反向代理之后并加鉴权。
- 单 uvicorn worker；默认路径下并发作业各自独立目录与 SQLite 文件，
  有序归并路径无共享状态，水平扩展可直接加副本。
- 处理中途（200 响应头已发出后）若出现磁盘满、CSV 非法字节、**输入逆序**
  等错误，无法再改成 HTTP 4xx，当前策略是记录异常并中止流，
  由调用方按“连接是否正常结束 / NDJSON 是否完整”判断失败；
  没有额外发错误事件行，以免污染正常记录 schema。
- 没有做按 `request_id` 过滤 / 时间范围裁剪等额外查询参数，
  严格按两份文件全量左联接实现。
