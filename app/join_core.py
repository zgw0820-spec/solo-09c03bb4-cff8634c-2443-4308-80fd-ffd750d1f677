"""低内存左联接算子（不依赖 Web 框架，便于单测）。

两条执行路径：

A. 默认路径（调用方未声明输入有序）——全量磁盘 SQLite 索引

1. 尝试日志只顺序扫描 **一次**，逐批写入磁盘 SQLite 表
   ``attempt_index``（复合主键 ``(request_id, seq)``，本身就是
   按 request_id 组织、seq 有序的磁盘索引）。不会为每条请求重扫文件。
2. Python 侧只保留固定大小的插入批次（``batch_size``），SQLite 页缓存
   用 ``cache_size`` 封顶，内存不随输入行数增长。
3. 请求文件逐行读取；每个 request_id 走主键索引取尝试，
   用 ``fetchone`` 一次取一行，**不使用 fetchall**，
   因此内存不随某个 request_id 的匹配行数增长。
4. NDJSON 一条 pair 产出一行、立即 yield，不在算子内攒整份结果。

B. 有序归并路径（``sorted_inputs=True``，调用方声明两份 CSV 均按
   ``request_id`` 原字符串非递减排列，允许同号相邻）

1. **不建 SQLite 索引、不另存整份日志、不需要作业目录**：两份文件各持
   一个逐行读取器，归并指针只向前走。
2. 同号请求行各自展开该号的全部尝试（按尝试文件原序）；第一条同号请求行
   顺序扫过该尝试段，后续同号请求行通过 ``seek`` **只回读该号对应的
   尝试段**，读完立即恢复到段末，归并指针继续向前。
3. 两个读取器任何时刻只保留当前一行，同号尝试再多也不整段入内存。
4. 两份文件的非递减顺序逐行核对，**即使余下尝试不可能再匹配也照核对**；
   一旦发现逆序抛 :class:`CsvOrderError`，由上层中止已开始的流。
5. 无匹配请求行同样输出一行 ``attempt=null``。

断连处理：每个插入批次之间、每个请求行 / 每若干条输出之间都会调用
``is_disconnected`` 探针并让出事件循环；真实 ASGI 服务器在连接断开时
还会直接取消正在运行的生成器。两条路径都会进入 finally 关闭连接，
默认路径的临时目录由外层（main.managed_join_body）统一删除。
"""

from __future__ import annotations

import asyncio
import csv
import io
import json
import logging
import os
import sqlite3
from pathlib import Path
from typing import Awaitable, BinaryIO, Callable, AsyncIterator

logger = logging.getLogger("csvjoin")

JOIN_KEY = "request_id"
DEFAULT_BATCH_SIZE = int(os.environ.get("CSVJOIN_BATCH_SIZE", "1000"))
# 每处理多少行打一条进度日志（用于观察“断连后确实停下”）
PROGRESS_EVERY = int(os.environ.get("CSVJOIN_PROGRESS_EVERY", "100000"))
# 出数阶段每隔多少条记录探测一次客户端断连
OUTPUT_PROBE_EVERY = 256

DisconnectCheck = Callable[[], Awaitable[bool]]


class CsvFormatError(Exception):
    """CSV 缺少必要结构（空文件 / 缺 request_id 列 / 编码错误）。"""


class CsvOrderError(Exception):
    """声明了输入按 request_id 非递减排列，实际却出现逆序。

    有序归并路径专用；可能在响应头已发出、流已经开始后才抛出，
    调用方应直接中止流，而不是把它转成正常结束或 4xx。
    """


def normalise_header(name: object) -> str:
    if name is None:
        return ""
    # strip 去掉首尾空白；再去掉可能残留的 UTF-8 BOM
    return str(name).strip().lstrip(chr(0xFEFF))


def find_join_column(header: list[str]) -> int:
    """精确查找 request_id 列；找不到再做大小写不敏感兜底。"""
    for i, col in enumerate(header):
        if col == JOIN_KEY:
            return i
    target = JOIN_KEY.lower()
    for i, col in enumerate(header):
        if col.lower() == target:
            return i
    return -1


def read_header(binary: BinaryIO) -> list[str]:
    """读取并校验表头，读完把二进制流复位到 0，不关闭调用方的流。"""
    binary.seek(0)
    text = io.TextIOWrapper(binary, encoding="utf-8-sig", newline="")
    try:
        reader = csv.reader(text)
        try:
            header = next(reader)
        except StopIteration as exc:
            raise CsvFormatError("CSV 为空，缺少表头行") from exc
        except UnicodeDecodeError as exc:
            raise CsvFormatError(f"CSV 不是合法的 UTF-8 文本: {exc}") from exc
    finally:
        # detach 而不是 close：不能关掉调用方的 UploadFile.file
        try:
            text.detach()
        except Exception:  # pragma: no cover - 防御性
            pass
    binary.seek(0)
    return [normalise_header(h) for h in header]


def row_to_object(header: list[str], row: list[str]) -> dict[str, object]:
    """按表头把一行 CSV 转成 JSON 对象。

    - 缺失的尾部列补 null；
    - 表头里的空列名用 ``_column_<位置>`` 兜底；
    - 多余的列忽略（标准 CSV 不会出现）；
    - 重名列以后出现的为准。
    """
    obj: dict[str, object] = {}
    for i, key in enumerate(header):
        name = key if key else f"_column_{i + 1}"
        obj[name] = row[i] if i < len(row) else None
    return obj


def connect_index(db_path: Path) -> sqlite3.Connection:
    conn = sqlite3.connect(str(db_path))
    # 索引库是一次性的磁盘临时产物：关掉回滚日志 / 同步刷盘，
    # 并用负数 cache_size 把页缓存封顶在 ~8MiB。
    conn.execute("PRAGMA journal_mode=OFF")
    conn.execute("PRAGMA synchronous=OFF")
    conn.execute("PRAGMA temp_store=FILE")
    conn.execute("PRAGMA cache_size=-8192")
    conn.execute("PRAGMA locking_mode=EXCLUSIVE")
    # WITHOUT ROWID + 复合主键 = 数据直接按 (request_id, seq) 聚簇，
    # 同时服务于按 request_id 定位和按原文件行序排序。
    conn.execute(
        """
        CREATE TABLE attempt_index (
            request_id TEXT NOT NULL,
            seq        INTEGER NOT NULL,
            payload    TEXT NOT NULL,
            PRIMARY KEY (request_id, seq)
        ) WITHOUT ROWID
        """
    )
    return conn


async def _client_gone(check: DisconnectCheck | None) -> bool:
    if check is None:
        return False
    try:
        return bool(await check())
    except Exception:
        # 注意：不能捕 BaseException —— CancelledError / GeneratorExit
        # 必须继续向上传播以触发取消与 finally 清理。
        logger.debug("disconnect probe raised", exc_info=True)
        return False


def _dumps(record: dict[str, object]) -> str:
    return json.dumps(record, ensure_ascii=False, separators=(",", ":")) + "\n"


# 有序归并路径：每 drain/输出多少行做一次断连探测
SORTED_PROBE_EVERY = 1024


class _ReadlineIterator:
    """用 ``readline()`` 而非迭代器协议逐行产出文本。

    直接对 TextIOWrapper 用 ``next()`` 会启用文件对象的预读缓冲，
    之后 ``tell()`` 直接抛 ``OSError: telling position disabled by
    next() call``。``readline()`` 不启用该预读，``tell/seek`` 保持可用，
    且 csv 模块自身仍负责引号内换行的记录拼装。
    """

    def __init__(self, text: io.TextIOWrapper) -> None:
        self._text = text

    def __iter__(self) -> "_ReadlineIterator":
        return self

    def __next__(self) -> str:
        line = self._text.readline()
        if line == "":
            raise StopIteration
        return line


class _OrderedCsvReader:
    """逐行读取一份“声明按 request_id 非递减排列”的 CSV。

    只保留当前一行（``row``/``obj``）与两个不透明位置 cookie：
    ``start_position`` 是当前行起点，``end_position`` 是当前行终点
    （EOF 时即文件尾）。底层二进制流必须可 seek —— 同号请求行的后续
    展开只回读该号对应的尝试段，不能整份重扫，更不能把整段攒进内存。

    顺序核对只在**正向扫描**（``check_order=True``）逐行做：当前
    request_id 小于此前正向扫描见过的最大 id（``_last_id``，回读不重置）
    即抛 :class:`CsvOrderError`。回读同号段时 ``check_order=False`` 静默；
    回到段末恢复正向扫描后，段后第一行相对段末 id 的逆序仍会被抓住。
    """

    def __init__(
        self,
        binary: BinaryIO,
        label: str,
    ) -> None:
        if not binary.seekable():
            raise CsvFormatError(
                f"{label} 流不可 seek：声明有序归并路径需要可回读的本地流"
            )
        self.label = label
        # 顺序核对只在正向扫描时做；回读已核对过的同号段时静默
        self.check_order = True
        self._wrapper = io.TextIOWrapper(
            binary, encoding="utf-8-sig", newline=""
        )
        self._csv = csv.reader(_ReadlineIterator(self._wrapper))
        try:
            raw_header = next(self._csv)
        except StopIteration as exc:
            raise CsvFormatError(
                f"{label} CSV 为空，缺少表头行"
            ) from exc
        except UnicodeDecodeError as exc:
            raise CsvFormatError(
                f"{label} CSV 不是合法 UTF-8: {exc}"
            ) from exc

        self.header = [normalise_header(h) for h in raw_header]
        self.rid_idx = find_join_column(self.header)
        if self.rid_idx < 0:
            raise CsvFormatError(f"{label} CSV 缺少 request_id 列")

        # 数据行计数（不含表头、不含纯空行），仅用于错误信息定位
        self.row_seq = 0
        self._last_id: str | None = None
        self.row: list[str] | None = None
        self.obj: dict[str, object] | None = None
        self._start: int | str | None = None
        self._end: int | str | None = self._wrapper.tell()
        self.advance()

    @property
    def current_id(self) -> str:
        """当前行的 request_id（已到 EOF 时取最后一行的 id 无意义，
        调用方应先判断 :attr:`exhausted`）。"""
        assert self.row is not None
        rid = self.row[self.rid_idx] if self.rid_idx < len(self.row) else ""
        return rid if rid is not None else ""

    @property
    def exhausted(self) -> bool:
        return self.row is None

    @property
    def start_position(self) -> int | str:
        assert self._start is not None
        return self._start

    @property
    def end_position(self) -> int | str:
        assert self._end is not None
        return self._end

    def advance(self) -> None:
        """前进到下一条非空数据行；跳过纯空行，逐行核对非递减顺序。"""
        for raw_row in self._csv:
            if not raw_row:  # 与默认路径一致：跳过纯空行
                continue
            self._start = self._end
            self.row_seq += 1
            rid = raw_row[self.rid_idx] if self.rid_idx < len(raw_row) else ""
            rid = rid if rid is not None else ""
            if (
                self.check_order
                and self._last_id is not None
                and rid < self._last_id
            ):
                raise CsvOrderError(
                    f"{self.label} CSV 在第 {self.row_seq} 条正向数据行出现逆序："
                    f"request_id {rid!r} 小于此前见过的 {self._last_id!r}；"
                    "声明了 sorted-request-id 就必须按 request_id 原字符串"
                    "非递减排列（允许同号相邻）"
                )
            self._last_id = rid
            self.row = raw_row
            self.obj = row_to_object(self.header, raw_row)
            self._end = self._wrapper.tell()
            return
        # EOF：行起点与终点都钉在文件尾，保证段末 cookie 仍有效
        self._start = self._end = self._wrapper.tell()
        self.row = None
        self.obj = None

    def seek_to(
        self, position: int | str, check_order: bool = False
    ) -> None:
        """回到此前记录的不透明位置，并重建 csv 读取器。

        回读只用于同号请求行重新展开**该号对应的尝试段**，
        默认 ``check_order=False`` 静默（该段首次正向扫描时已核对过）。
        注意不重置 ``_last_id``：回到段末恢复正向扫描后，
        段后第一行相对段末 id 的逆序仍然会被抓住。
        """
        self._wrapper.seek(position)
        self._csv = csv.reader(_ReadlineIterator(self._wrapper))
        self.check_order = check_order
        self._start = position
        self._end = position
        self.row = None
        self.obj = None
        self.advance()

    def close(self) -> None:
        try:
            self._wrapper.close()  # 连带关闭 UploadFile.file / 测试文件流
        except Exception:  # pragma: no cover - 防御性
            logger.debug("ordered csv wrapper close failed", exc_info=True)


async def sorted_left_join_ndjson(
    requests_binary: BinaryIO,
    attempts_binary: BinaryIO,
    *,
    is_disconnected: DisconnectCheck | None = None,
) -> AsyncIterator[str]:
    """有序归并左联接（调用方声明两份 CSV 均按 request_id 非递减排列）。

    与 :func:`left_join_ndjson` 的默认路径输出完全同构：按请求文件原序逐行
    发 NDJSON，同号请求行各自展开全部匹配尝试（尝试按其文件原序），
    无匹配给 ``null``。区别是不建 SQLite、不存整份日志、不需要作业目录；
    同号请求行的后续展开只 seek 回读该号对应的尝试段。

    任一份文件出现逆序抛 :class:`CsvOrderError`（可能在首批输出之后），
    由上层中止流；生成器关闭时关闭两个 CSV 包装器（连带关闭底层流）。
    """
    req_reader: _OrderedCsvReader | None = None
    att_reader: _OrderedCsvReader | None = None
    try:
        if await _client_gone(is_disconnected):
            logger.info("client already gone before sorted merge")
            return

        req_reader = _OrderedCsvReader(requests_binary, "requests")
        att_reader = _OrderedCsvReader(attempts_binary, "attempts")
        emitted = 0
        probed = 0
        stopped = False

        async def maybe_probe() -> bool:
            """返回 True 表示客户端已断开，调用方必须立即停止整个归并。"""
            nonlocal probed, stopped
            probed += 1
            if probed % SORTED_PROBE_EVERY == 0:
                if await _client_gone(is_disconnected):
                    logger.info(
                        "sorted merge client gone after %d emitted records, "
                        "stopping",
                        emitted,
                    )
                    stopped = True
                    return True
                await asyncio.sleep(0)
            return False

        while not req_reader.exhausted and not stopped:
            rid = req_reader.current_id
            request_obj = req_reader.obj
            assert request_obj is not None

            # 跳过所有更小的孤儿尝试段；每个 advance 都在核对 attempts 顺序，
            # 即使这些尝试后面不可能再匹配，顺序也照核对。
            while not att_reader.exhausted and att_reader.current_id < rid:
                att_reader.advance()

            if att_reader.exhausted or att_reader.current_id != rid:
                # 该请求行没有匹配尝试：仍然输出，attempt=null
                yield _dumps({"request": request_obj, "attempt": None})
                emitted += 1
                req_reader.advance()  # requests 自身的非递减顺序在此核对
                if await maybe_probe():
                    break
                continue

            # 同号尝试段 [segment_start, segment_end)，尝试按文件原序展开。
            segment_start = att_reader.start_position
            first_duplicate = True

            # 同号请求行可能有若干条（允许同号相邻）；第一条顺扫该尝试段，
            # 之后每条只回读 [segment_start, segment_end) 这一段。
            while (
                not stopped
                and not req_reader.exhausted
                and req_reader.current_id == rid
            ):
                request_obj = req_reader.obj
                assert request_obj is not None

                if first_duplicate:
                    # 正向路径：顺着当前指针扫到该号段末尾，逐行核对顺序
                    while (
                        not stopped
                        and not att_reader.exhausted
                        and att_reader.current_id == rid
                    ):
                        yield _dumps(
                            {"request": request_obj, "attempt": att_reader.obj}
                        )
                        emitted += 1
                        att_reader.advance()
                        if await maybe_probe():
                            break
                    segment_end = att_reader.start_position
                    first_duplicate = False
                else:
                    # 回读路径：只回读该号对应的尝试段，读完恢复到段末，
                    # 归并指针继续向前；任何时刻内存里只有当前一行。
                    att_reader.seek_to(segment_start)  # 回读：不重复核对
                    while (
                        not stopped
                        and not att_reader.exhausted
                        and att_reader.current_id == rid
                    ):
                        yield _dumps(
                            {"request": request_obj, "attempt": att_reader.obj}
                        )
                        emitted += 1
                        att_reader.advance()
                        if await maybe_probe():
                            break
                    # 恢复正向扫描并重新启用顺序核对（_last_id 基线保留）
                    att_reader.seek_to(segment_end, check_order=True)

                if stopped:
                    break
                req_reader.advance()  # 这里核对 requests 的非递减顺序

        # 请求全部处理完，仍要把剩余尝试（含不可能再匹配的孤儿段）顺序读完，
        # 以便核对尾部逆序；断连停工时跳过。
        while not stopped and not att_reader.exhausted:
            att_reader.advance()

        if stopped:
            logger.info(
                "sorted merge stopped early: %d NDJSON records emitted", emitted
            )
        else:
            logger.info(
                "sorted merge output complete: %d NDJSON records", emitted
            )

    finally:
        for reader in (att_reader, req_reader):
            if reader is not None:
                reader.close()


async def left_join_ndjson(
    requests_binary: BinaryIO,
    attempts_binary: BinaryIO,
    job_dir: Path | str | None,
    *,
    batch_size: int = DEFAULT_BATCH_SIZE,
    is_disconnected: DisconnectCheck | None = None,
    sorted_inputs: bool = False,
) -> AsyncIterator[str]:
    """执行左联接，逐行 yield NDJSON 字符串（每行以 \\n 结尾）。

    ``sorted_inputs=False``（默认）：走全量 SQLite 磁盘索引路径，
    ``job_dir`` 必填，生成器结束 / 被取消时保证关闭 SQLite 连接和 CSV
    文本包装器（关闭包装器会连带关闭传入的二进制流，例如
    UploadFile.file），临时目录本身由调用方负责删除。

    ``sorted_inputs=True``：调用方声明两份 CSV 都按 request_id 原字符串
    非递减排列（允许同号），改走 :func:`sorted_left_join_ndjson`
    有序归并路径——不建索引、不另存整份日志、不需要 ``job_dir``；
    逆序抛 :class:`CsvOrderError`，语义见该函数文档。
    """
    if sorted_inputs:
        async for line in sorted_left_join_ndjson(
            requests_binary,
            attempts_binary,
            is_disconnected=is_disconnected,
        ):
            yield line
        return

    if job_dir is None:
        raise ValueError("默认（索引）路径必须提供 job_dir")
    job_dir = Path(job_dir)
    db_path = job_dir / "attempts.sqlite3"
    conn: sqlite3.Connection | None = None
    attempts_text: io.TextIOWrapper | None = None
    requests_text: io.TextIOWrapper | None = None

    if batch_size <= 0:
        batch_size = DEFAULT_BATCH_SIZE

    try:
        if await _client_gone(is_disconnected):
            logger.info("client already gone before indexing, job=%s", job_dir.name)
            return

        # ------------------------------------------------------------------
        # 阶段 1：尝试日志全量扫描一次 -> 磁盘 SQLite 索引（固定批次提交）
        # ------------------------------------------------------------------
        conn = connect_index(db_path)
        attempts_text = io.TextIOWrapper(
            attempts_binary, encoding="utf-8-sig", newline=""
        )
        attempts_reader = csv.reader(attempts_text)
        try:
            raw_attempts_header = next(attempts_reader)
        except StopIteration as exc:
            raise CsvFormatError("attempts CSV 为空，缺少表头行") from exc
        except UnicodeDecodeError as exc:
            raise CsvFormatError(f"attempts CSV 不是合法 UTF-8: {exc}") from exc

        attempts_header = [normalise_header(h) for h in raw_attempts_header]
        attempts_rid_idx = find_join_column(attempts_header)
        if attempts_rid_idx < 0:
            raise CsvFormatError("attempts CSV 缺少 request_id 列")

        batch: list[tuple[str, int, str]] = []
        seq = 0
        indexed = 0
        last_progress_mark = 0

        for row in attempts_reader:
            if not row:  # 跳过纯空行（csv.reader 对空行返回 []）
                continue
            seq += 1
            raw_rid = (
                row[attempts_rid_idx]
                if attempts_rid_idx < len(row)
                else ""
            )
            attempt_obj = row_to_object(attempts_header, row)
            batch.append(
                (
                    raw_rid if raw_rid is not None else "",
                    seq,
                    json.dumps(
                        attempt_obj, ensure_ascii=False, separators=(",", ":")
                    ),
                )
            )

            if len(batch) >= batch_size:
                inserted = len(batch)
                conn.executemany(
                    "INSERT INTO attempt_index(request_id, seq, payload)"
                    " VALUES (?, ?, ?)",
                    batch,
                )
                conn.commit()
                indexed += inserted
                batch.clear()

                if (
                    PROGRESS_EVERY
                    and indexed // PROGRESS_EVERY > last_progress_mark
                ):
                    last_progress_mark = indexed // PROGRESS_EVERY
                    logger.info(
                        "job=%s indexed %d attempt rows", job_dir.name, indexed
                    )

                # 断连探针 + 事件循环让出点：真实断连的取消也在这里落地
                if await _client_gone(is_disconnected):
                    logger.info(
                        "job=%s client gone during indexing at row %d, stopping",
                        job_dir.name,
                        indexed,
                    )
                    return
                await asyncio.sleep(0)

        if batch:
            conn.executemany(
                "INSERT INTO attempt_index(request_id, seq, payload)"
                " VALUES (?, ?, ?)",
                batch,
            )
            conn.commit()
            indexed += len(batch)
            batch.clear()

        logger.info(
            "job=%s attempt index ready: %d rows", job_dir.name, indexed
        )

        # ------------------------------------------------------------------
        # 阶段 2：按请求文件行序逐行做左联接，逐 pair 输出
        # ------------------------------------------------------------------
        requests_text = io.TextIOWrapper(
            requests_binary, encoding="utf-8-sig", newline=""
        )
        requests_reader = csv.reader(requests_text)
        try:
            raw_requests_header = next(requests_reader)
        except StopIteration as exc:
            raise CsvFormatError("requests CSV 为空，缺少表头行") from exc
        except UnicodeDecodeError as exc:
            raise CsvFormatError(f"requests CSV 不是合法 UTF-8: {exc}") from exc

        requests_header = [normalise_header(h) for h in raw_requests_header]
        requests_rid_idx = find_join_column(requests_header)
        if requests_rid_idx < 0:
            raise CsvFormatError("requests CSV 缺少 request_id 列")

        emitted = 0
        for row in requests_reader:
            if not row:
                continue

            raw_rid = (
                row[requests_rid_idx]
                if requests_rid_idx < len(row)
                else ""
            )
            request_obj = row_to_object(requests_header, row)
            rid_key = raw_rid if raw_rid is not None else ""

            # 主键 (request_id, seq) 天然给出该 request_id 下按 seq 的顺序，
            # 显式 ORDER BY 让语义不依赖实现细节。
            cursor = conn.execute(
                "SELECT payload FROM attempt_index "
                "WHERE request_id = ? ORDER BY seq ASC",
                (rid_key,),
            )

            payload_row = cursor.fetchone()
            if payload_row is None:
                # 没有匹配尝试：仍然输出请求行，attempt 记为 null
                yield _dumps({"request": request_obj, "attempt": None})
                emitted += 1
                continue

            # 有匹配：每个“请求行 × 尝试行”pair 一行；
            # 始终 fetchone，绝不 fetchall，匹配行数再大也不攒内存。
            while payload_row is not None:
                attempt_obj = json.loads(payload_row[0])
                yield _dumps(
                    {"request": request_obj, "attempt": attempt_obj}
                )
                emitted += 1

                if emitted % OUTPUT_PROBE_EVERY == 0:
                    if await _client_gone(is_disconnected):
                        logger.info(
                            "job=%s client gone during output at line %d, stopping",
                            job_dir.name,
                            emitted,
                        )
                        return
                    # yield 本身已是取消点；这里无需再 sleep

                payload_row = cursor.fetchone()

        logger.info(
            "job=%s output complete: %d NDJSON records",
            job_dir.name,
            emitted,
        )

    finally:
        # 同步清理，保证取消 / 异常路径也执行；临时目录由外层 rmtree。
        if conn is not None:
            try:
                conn.close()
            except Exception:  # pragma: no cover
                logger.debug("sqlite close failed", exc_info=True)
        for wrapper in (attempts_text, requests_text):
            if wrapper is not None:
                try:
                    wrapper.close()  # 连带关闭 UploadFile.file / 测试文件流
                except Exception:  # pragma: no cover
                    logger.debug("csv wrapper close failed", exc_info=True)
