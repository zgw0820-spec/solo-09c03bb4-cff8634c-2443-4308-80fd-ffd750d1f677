from __future__ import annotations

import asyncio
import io
import json
import tracemalloc
from pathlib import Path

import pytest

from app.join_core import (
    CsvFormatError,
    CsvOrderError,
    connect_index,
    left_join_ndjson,
)

REPO_ROOT = Path(__file__).resolve().parent.parent
EXAMPLES = REPO_ROOT / "examples"


def write_csv(path: Path, text: str) -> Path:
    path.write_text(text, encoding="utf-8")
    return path


def run_join(requests_csv: Path, attempts_csv: Path, tmp_path: Path, **kwargs):
    async def _collect():
        lines: list[str] = []
        with requests_csv.open("rb") as rf, attempts_csv.open("rb") as af:
            async for line in left_join_ndjson(rf, af, tmp_path, **kwargs):
                lines.append(line)
        return lines

    return asyncio.run(_collect())


def run_sorted_join(requests_csv: Path, attempts_csv: Path, **kwargs):
    """有序归并路径：不需要作业目录、不建 SQLite。"""
    async def _collect():
        lines: list[str] = []
        with requests_csv.open("rb") as rf, attempts_csv.open("rb") as af:
            async for line in left_join_ndjson(
                rf, af, None, sorted_inputs=True, **kwargs
            ):
                lines.append(line)
        return lines

    return asyncio.run(_collect())


def parse(lines: list[str]):
    return [json.loads(line) for line in lines]


REQUESTS_CSV = """request_id,path,status
r1,/a,200
r2,/b,500
r3,/c,200
"""

# 刻意打乱：r2 的三次尝试在文件中不连续，验证按“尝试原文件行序”输出
ATTEMPTS_CSV = """request_id,attempt_no,upstream
r2,1,u-a
r1,1,u-x
r2,2,u-b
r2,3,u-a
r9,1,ghost
"""


def test_left_join_order_pairs_and_null(tmp_path):
    job = tmp_path / "job"
    job.mkdir()
    req = write_csv(tmp_path / "req.csv", REQUESTS_CSV)
    att = write_csv(tmp_path / "att.csv", ATTEMPTS_CSV)

    records = parse(run_join(req, att, job))

    # 请求文件行序：r1 -> r2 -> r3
    assert [r["request"]["request_id"] for r in records] == [
        "r1",
        "r2",
        "r2",
        "r2",
        "r3",
    ]
    # r2 的尝试严格按尝试文件中的行序 1,2,3
    r2_attempts = [
        r["attempt"]["attempt_no"]
        for r in records
        if r["request"]["request_id"] == "r2"
    ]
    assert r2_attempts == ["1", "2", "3"]

    # 无匹配的 r3 输出一行且 attempt=None
    r3 = [r for r in records if r["request"]["request_id"] == "r3"]
    assert len(r3) == 1
    assert r3[0]["attempt"] is None
    assert r3[0]["request"]["path"] == "/c"

    # 每个 pair 的结构恰好是 request / attempt 两个键
    assert all(set(r.keys()) == {"request", "attempt"} for r in records)
    # 孤儿尝试 r9 不输出（左联接以请求为驱动）
    assert all(r["request"]["request_id"] != "r9" for r in records)
    assert len(records) == 5


def test_shipped_examples(tmp_path):
    job = tmp_path / "job"
    job.mkdir()
    lines = run_join(EXAMPLES / "requests.csv", EXAMPLES / "attempts.csv", job)
    records = parse(lines)
    ids = [r["request"]["request_id"] for r in records]
    assert ids == [
        "req-1001",
        "req-1002",
        "req-1002",
        "req-1002",
        "req-1003",
        "req-1004",
    ]
    req_1002_upstreams = [
        r["attempt"]["upstream"]
        for r in records
        if r["request"]["request_id"] == "req-1002"
    ]
    assert req_1002_upstreams == ["payments-a", "payments-b", "payments-a"]
    assert [r for r in records if r["request"]["request_id"] == "req-1003"][0][
        "attempt"
    ] is None
    # 每行都是合法 NDJSON 且恰好一个换行结尾
    assert all(line.endswith("\n") for line in lines)
    assert all("\n" not in line[:-1] for line in lines)


def test_empty_attempts_header_only(tmp_path):
    job = tmp_path / "job"
    job.mkdir()
    req = write_csv(tmp_path / "req.csv", REQUESTS_CSV)
    att = write_csv(tmp_path / "att.csv", "request_id,attempt_no\n")

    records = parse(run_join(req, att, job))
    assert len(records) == 3
    assert all(r["attempt"] is None for r in records)
    assert [r["request"]["request_id"] for r in records] == ["r1", "r2", "r3"]


def test_duplicate_request_lines_each_emit_pairs(tmp_path):
    job = tmp_path / "job"
    job.mkdir()
    req = write_csv(
        tmp_path / "req.csv",
        "request_id,v\nr1,a\nr1,b\n",
    )
    att = write_csv(tmp_path / "att.csv", "request_id,n\nr1,1\nr1,2\n")
    records = parse(run_join(req, att, job))
    # 两条同号请求行，各自 × 两条尝试 = 4 行，请求行内容保持各自原值
    assert len(records) == 4
    assert [r["request"]["v"] for r in records] == ["a", "a", "b", "b"]
    assert [r["attempt"]["n"] for r in records] == ["1", "2", "1", "2"]


def test_blank_lines_and_utf8(tmp_path):
    job = tmp_path / "job"
    job.mkdir()
    req = write_csv(
        tmp_path / "req.csv",
        "request_id,msg\nr1,你好\n\nr2,世界\n",
    )
    att = write_csv(
        tmp_path / "att.csv",
        "request_id,note\nr1,尝试一\n",
    )
    records = parse(run_join(req, att, job))
    assert [r["request"]["request_id"] for r in records] == ["r1", "r2"]
    assert records[0]["attempt"]["note"] == "尝试一"
    assert records[0]["request"]["msg"] == "你好"
    assert records[1]["attempt"] is None


def test_missing_request_id_column_raises(tmp_path):
    job = tmp_path / "job"
    job.mkdir()
    req = write_csv(tmp_path / "req.csv", "id,x\nr1,1\n")
    att = write_csv(tmp_path / "att.csv", "request_id,n\nr1,1\n")
    with pytest.raises(CsvFormatError):
        run_join(req, att, job)


def test_disconnect_during_indexing_stops_promptly(tmp_path):
    job = tmp_path / "job"
    job.mkdir()
    req = write_csv(tmp_path / "req.csv", REQUESTS_CSV)
    # 2000 条尝试，batch_size=1，探针在第 5 个批次后要求停止
    att_lines = ["request_id,n"] + [f"r{i % 3},{i}" for i in range(2000)]
    att = write_csv(tmp_path / "att.csv", "\n".join(att_lines) + "\n")

    calls = 0

    async def gone():
        nonlocal calls
        calls += 1
        return calls >= 5

    async def scenario():
        out = []
        with req.open("rb") as rf, att.open("rb") as af:
            async for line in left_join_ndjson(
                rf, af, job, batch_size=1, is_disconnected=gone
            ):
                out.append(line)
        return out

    out = asyncio.run(scenario())
    assert out == []  # 还没进入出数阶段
    # 探针调用次数是个很小的常数，而不是 2000（证明早早停下）
    assert calls <= 8


def test_aclose_runs_finalizer_without_error(tmp_path):
    job = tmp_path / "job"
    job.mkdir()
    req = write_csv(tmp_path / "req.csv", REQUESTS_CSV)
    att = write_csv(tmp_path / "att.csv", ATTEMPTS_CSV)

    async def scenario():
        gen = left_join_ndjson(req.open("rb"), att.open("rb"), job)
        first = await gen.__anext__()
        assert json.loads(first)["request"]["request_id"] == "r1"
        # 模拟客户端断连时 ASGI 框架对生成器执行 aclose
        await gen.aclose()

    asyncio.run(scenario())
    # SQLite 连接已关闭：可以删除/打开数据库文件而不挂起
    assert (job / "attempts.sqlite3").exists()


def test_query_plan_uses_primary_key_index(tmp_path):
    db = tmp_path / "plan.sqlite3"
    conn = connect_index(db)
    conn.executemany(
        "INSERT INTO attempt_index VALUES (?,?,?)",
        [("r1", 2, "{}"), ("r1", 1, "{}"), ("r2", 1, "{}")],
    )
    conn.commit()
    plan = "\n".join(
        str(row[-1])
        for row in conn.execute(
            "EXPLAIN QUERY PLAN SELECT payload FROM attempt_index "
            "WHERE request_id=? ORDER BY seq",
            ("r1",),
        )
    )
    print("\nQUERY PLAN:", plan)
    conn.close()
    assert "attempt_index" in plan
    assert "PRIMARY KEY" in plan.upper() or "USING INDEX" in plan.upper()


def _write_scaled_fixture(base: Path, n_attempts: int):
    req = base / f"req_{n_attempts}.csv"
    att = base / f"att_{n_attempts}.csv"
    req.write_text("request_id,p\nshot,/hot\n", encoding="utf-8")
    with att.open("w", encoding="utf-8") as f:
        f.write("request_id,n,payload\n")
        # 全部匹配同一个 request_id：匹配行数 = n_attempts
        for i in range(n_attempts):
            f.write(f"shot,{i},padding-value-{i % 97}\n")
    return req, att


def _count_join_lines(req: Path, att: Path, job: Path) -> int:
    async def _run():
        count = 0
        with req.open("rb") as rf, att.open("rb") as af:
            async for _line in left_join_ndjson(rf, af, job):
                count += 1  # 只计数，绝不保存记录
        return count

    return asyncio.run(_run())


def test_memory_does_not_grow_with_match_count(tmp_path):
    """匹配行数 x10，算子的 Python 峰值分配不应相应增长。"""
    results = {}
    for n in (20_000, 200_000):
        req, att = _write_scaled_fixture(tmp_path, n)
        job = tmp_path / f"job_{n}"
        job.mkdir()

        tracemalloc.start()
        try:
            count = _count_join_lines(req, att, job)
            _, peak = tracemalloc.get_traced_memory()
        finally:
            tracemalloc.stop()

        assert count == n
        results[n] = peak

    small_peak_mb = results[20_000] / 1024 / 1024
    large_peak_mb = results[200_000] / 1024 / 1024
    # 打印出来便于在验证报告中引用实测数字
    print(f"\ntracemalloc peak: 20k={small_peak_mb:.2f}MiB "
          f"200k={large_peak_mb:.2f}MiB")
    # 10 倍匹配行数，峰值增长小于 8MiB（批次 + 单行 + 缓冲的量级）
    assert large_peak_mb < small_peak_mb + 8.0
    assert large_peak_mb < 30.0


# ---------------------------------------------------------------------------
# 有序归并路径（sorted_inputs=True）：不建索引、不另存整份日志、同号段回读
# ---------------------------------------------------------------------------

SORTED_REQUESTS = """request_id,path,status
a,/a-1,200
a,/a-2,201
b,/b,500
d,/d,200
"""

SORTED_ATTEMPTS = """request_id,attempt_no,upstream
a,1,u-a1
a,2,u-a2
c,1,u-ghost
d,1,u-d1
"""


def test_sorted_happy_path_dup_requests_and_null(tmp_path):
    req = write_csv(tmp_path / "req.csv", SORTED_REQUESTS)
    att = write_csv(tmp_path / "att.csv", SORTED_ATTEMPTS)

    records = parse(run_sorted_join(req, att))

    # 请求原序：a(第一行) x2 尝试, a(第二行) x2 尝试, b null, d x1
    pairs = [
        (
            r["request"]["path"],
            None if r["attempt"] is None else r["attempt"]["attempt_no"],
        )
        for r in records
    ]
    assert pairs == [
        ("/a-1", "1"),
        ("/a-1", "2"),
        ("/a-2", "1"),  # 同号请求行回读同一尝试段
        ("/a-2", "2"),
        ("/b", None),   # 无匹配仍给 null
        ("/d", "1"),
    ]
    # 孤儿尝试 c 不输出（左联接以请求为驱动）
    assert all(
        r["request"]["request_id"] != "c" for r in records
    )
    assert all(set(r.keys()) == {"request", "attempt"} for r in records)


def test_sorted_path_creates_no_job_dir_or_sqlite(tmp_path):
    job = tmp_path / "job"
    job.mkdir()
    req = write_csv(tmp_path / "req.csv", SORTED_REQUESTS)
    att = write_csv(tmp_path / "att.csv", SORTED_ATTEMPTS)

    records = parse(
        run_sorted_join(req, att, is_disconnected=None)
    )
    assert len(records) == 6
    # 有序路径不建任何 SQLite / 临时文件
    assert list(job.iterdir()) == []


def test_sorted_output_matches_default_path(tmp_path):
    """同样输入下，两条路径的 NDJSON 记录必须逐行一致。"""
    req = write_csv(tmp_path / "req.csv", SORTED_REQUESTS)
    att = write_csv(tmp_path / "att.csv", SORTED_ATTEMPTS)
    job = tmp_path / "job"
    job.mkdir()

    default_records = parse(run_join(req, att, job))
    sorted_records = parse(run_sorted_join(req, att))
    assert sorted_records == default_records


def test_sorted_shipped_examples(tmp_path):
    # 仓库示例本身不是按 request_id 排的，这里用专门的有序示例
    req = tmp_path / "req.csv"
    att = tmp_path / "att.csv"
    req.write_bytes((EXAMPLES / "sorted-requests.csv").read_bytes())
    att.write_bytes((EXAMPLES / "sorted-attempts.csv").read_bytes())

    lines = run_sorted_join(req, att)
    expected = (EXAMPLES / "sorted-expected-output.ndjson").read_text()
    assert "".join(lines) == expected


def test_sorted_request_inversion_raises(tmp_path):
    # b 在 a 前面：requests 自身逆序
    req = write_csv(
        tmp_path / "req.csv",
        "request_id,v\nb,1\na,2\n",
    )
    att = write_csv(tmp_path / "att.csv", "request_id,n\na,1\n")
    with pytest.raises(CsvOrderError, match="requests"):
        run_sorted_join(req, att)


def test_sorted_attempt_inversion_raises(tmp_path):
    # z -> y 逆序，且 requests 只有 a，这两条尝试都不可能再匹配：
    # 仍然必须 drain 到文件尾核对顺序并报失败
    req = write_csv(tmp_path / "req.csv", "request_id,v\na,1\n")
    att = write_csv(
        tmp_path / "att.csv",
        "request_id,n\na,1\nz,2\ny,3\n",
    )
    with pytest.raises(CsvOrderError, match="attempts"):
        run_sorted_join(req, att)


def test_sorted_tail_inversion_after_all_requests(tmp_path):
    """仓库逆序示例：尾部 zz-tail -> aaa-tail，均无请求可匹配。"""
    req = tmp_path / "req.csv"
    att = tmp_path / "att.csv"
    req.write_bytes(
        (EXAMPLES / "sorted-requests.csv").read_bytes()
    )
    att.write_bytes(
        (EXAMPLES / "sorted-attempts-tail-inversion.csv").read_bytes()
    )
    with pytest.raises(CsvOrderError):
        run_sorted_join(req, att)


def test_sorted_equal_ids_are_allowed(tmp_path):
    req = write_csv(
        tmp_path / "req.csv",
        "request_id,v\nk,1\nk,2\nk,3\n",
    )
    att = write_csv(
        tmp_path / "att.csv",
        "request_id,n\nk,1\nk,2\n",
    )
    records = parse(run_sorted_join(req, att))
    # 3 条同号请求行，各自展开 2 条尝试 = 6 行，尝试均按原序 1,2
    assert len(records) == 6
    assert [r["request"]["v"] for r in records] == [
        "1", "1", "2", "2", "3", "3"
    ]
    assert [r["attempt"]["n"] for r in records] == [
        "1", "2", "1", "2", "1", "2"
    ]


def test_sorted_quoted_newline_and_reread(tmp_path):
    # 引号内换行的多行字段；同号请求行回读时必须还原完整记录
    req = write_csv(
        tmp_path / "req.csv",
        'request_id,note\nk,"line1\nline2"\nk,second\n',
    )
    att = write_csv(
        tmp_path / "att.csv",
        'request_id,n\nk,"x1\nx2"\nk,y\n',
    )
    records = parse(run_sorted_join(req, att))
    assert len(records) == 4
    assert records[0]["request"]["note"] == "line1\nline2"
    assert records[0]["attempt"]["n"] == "x1\nx2"
    # 回读后多行字段仍然完整，且顺序不变
    assert records[2]["request"]["note"] == "second"
    assert records[2]["attempt"]["n"] == "x1\nx2"
    assert records[3]["attempt"]["n"] == "y"


def test_sorted_header_only_attempts(tmp_path):
    req = write_csv(tmp_path / "req.csv", SORTED_REQUESTS)
    att = write_csv(tmp_path / "att.csv", "request_id,n\n")
    records = parse(run_sorted_join(req, att))
    assert [r["request"]["request_id"] for r in records] == [
        "a", "a", "b", "d"
    ]
    assert all(r["attempt"] is None for r in records)


def test_sorted_non_seekable_stream_raises_format_error(tmp_path):
    from app.join_core import sorted_left_join_ndjson

    class NonSeekable(io.RawIOBase):
        def __init__(self, data: bytes) -> None:
            self._buf = io.BytesIO(data)

        def readable(self) -> bool:
            return True

        def seekable(self) -> bool:
            return False

        def readinto(self, b):  # pragma: no cover - 走到 seekable 即报错
            return self._buf.readinto(b)

    async def _run():
        async for _ in sorted_left_join_ndjson(
            NonSeekable(b"request_id,v\na,1\n"),
            io.BytesIO(b"request_id,n\na,1\n"),
        ):
            pass

    with pytest.raises(CsvFormatError, match="seek"):
        asyncio.run(_run())


def test_sorted_disconnect_probe_stops(tmp_path):
    # id 零填充，保证字符串字典序与数值序一致
    req = write_csv(
        tmp_path / "req.csv",
        "request_id,v\n"
        + "".join(f"k{i:05d},x\n" for i in range(5000)),
    )
    att = write_csv(
        tmp_path / "att.csv",
        "request_id,n\n"
        + "".join(f"k{i:05d},{i}\n" for i in range(5000)),
    )
    calls = 0

    async def gone():
        nonlocal calls
        calls += 1
        return calls >= 3

    out = []

    async def _run():
        with req.open("rb") as rf, att.open("rb") as af:
            async for line in left_join_ndjson(
                rf,
                af,
                None,
                sorted_inputs=True,
                is_disconnected=gone,
            ):
                out.append(line)

    asyncio.run(_run())
    # 探针第 3 次即要求停止，输出必然远少于 5000 行
    assert len(out) < 5000
    assert calls <= 6


def test_sorted_memory_does_not_grow_with_dup_count(tmp_path):
    """同号请求行 x10（每次都只回读该号尝试段），峰值内存不应相应增长。"""
    results = {}
    for n_req in (200, 2000):
        req = tmp_path / f"req_{n_req}.csv"
        att = tmp_path / f"att_{n_req}.csv"
        # 全部请求同号 k，每次都触发该号尝试段的 seek 回读
        req.write_text(
            "request_id,p\n" + "".join("k,/x\n" for _ in range(n_req)),
            encoding="utf-8",
        )
        att.write_text(
            "request_id,n,p\n"
            + "".join(f"k,{i},pad-{i % 53}\n" for i in range(500)),
            encoding="utf-8",
        )

        tracemalloc.start()
        try:
            count = 0
            async def _run():
                nonlocal count
                with req.open("rb") as rf, att.open("rb") as af:
                    async for _line in left_join_ndjson(
                        rf, af, None, sorted_inputs=True
                    ):
                        count += 1

            asyncio.run(_run())
            _, peak = tracemalloc.get_traced_memory()
        finally:
            tracemalloc.stop()

        assert count == n_req * 500
        results[n_req] = peak

    small_mb = results[200] / 1024 / 1024
    large_mb = results[2000] / 1024 / 1024
    print(
        f"\nsorted tracemalloc peak: 200dups={small_mb:.2f}MiB "
        f"2000dups={large_mb:.2f}MiB"
    )
    # 10 倍同号请求行（=10 倍回读次数与输出行数），峰值增量小于 8MiB
    assert large_mb < small_mb + 8.0
    assert large_mb < 30.0
