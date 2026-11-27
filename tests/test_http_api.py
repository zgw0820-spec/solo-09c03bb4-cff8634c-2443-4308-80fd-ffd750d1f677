from __future__ import annotations

import json
from pathlib import Path

import pytest
from fastapi.testclient import TestClient

from app import main
from app.join_core import CsvOrderError
from app.main import app

EXAMPLES = Path(__file__).resolve().parent.parent / "examples"

REQ_CSV = (
    "request_id,path\n"
    "r1,/a\n"
    "r2,/b\n"
    "r3,/c\n"
).encode()
ATT_CSV = (
    "request_id,n\n"
    "r2,1\n"
    "r1,9\n"
    "r2,2\n"
).encode()


@pytest.fixture()
def client():
    with TestClient(app) as c:
        yield c


def _files(req_name="requests", att_name="attempts", other_names=None):
    names = other_names or (req_name, att_name)
    return {
        names[0]: ("requests.csv", REQ_CSV, "text/csv"),
        names[1]: ("attempts.csv", ATT_CSV, "text/csv"),
    }


def test_health(client):
    resp = client.get("/healthz")
    assert resp.status_code == 200
    assert resp.json()["status"] == "ok"


@pytest.mark.parametrize("path", ["/join", "/api/join", "/v1/join"])
def test_multipart_happy_path_all_paths(client, path):
    resp = client.post(path, files=_files())
    assert resp.status_code == 200, resp.text
    assert resp.headers["content-type"].startswith("application/x-ndjson")
    rows = [json.loads(line) for line in resp.text.splitlines() if line]
    assert [r["request"]["request_id"] for r in rows] == [
        "r1",
        "r2",
        "r2",
        "r3",
    ]
    assert [
        r["attempt"]["n"] for r in rows if r["attempt"] is not None
    ] == ["9", "1", "2"]
    assert rows[-1]["attempt"] is None


def test_alias_field_names(client):
    resp = client.post(
        "/join", files=_files(other_names=("request_log", "attempt_log"))
    )
    assert resp.status_code == 200, resp.text
    assert len(resp.text.splitlines()) == 4


def test_suffixed_alias_field_names(client):
    resp = client.post(
        "/join", files=_files(other_names=("req_csv", "upstream_attempts_csv"))
    )
    assert resp.status_code == 200, resp.text
    assert len(resp.text.splitlines()) == 4


def test_demo_page_and_cors(client):
    page = client.get("/demo")
    assert page.status_code == 200
    assert "text/html" in page.headers["content-type"]
    cors = client.get("/healthz", headers={"origin": "http://example"})
    assert cors.headers.get("access-control-allow-origin") == "*"


def test_fallback_arbitrary_two_files(client):
    resp = client.post("/join", files=_files(other_names=("aaa", "bbb")))
    assert resp.status_code == 200, resp.text
    assert len(resp.text.splitlines()) == 4


def test_json_body(client):
    resp = client.post(
        "/join",
        json={
            "requests": REQ_CSV.decode(),
            "attempts": ATT_CSV.decode(),
        },
    )
    assert resp.status_code == 200, resp.text
    rows = [json.loads(line) for line in resp.text.splitlines() if line]
    assert len(rows) == 4
    assert rows[0]["attempt"]["n"] == "9"


def test_urlencoded_csv_text(client):
    resp = client.post(
        "/join",
        data={
            "requests": REQ_CSV.decode(),
            "attempts": ATT_CSV.decode(),
        },
    )
    assert resp.status_code == 200, resp.text
    assert len(resp.text.splitlines()) == 4


def test_missing_file_returns_400(client):
    resp = client.post(
        "/join",
        files={"requests": ("r.csv", REQ_CSV, "text/csv")},
    )
    assert resp.status_code == 400


def test_unknown_single_file_returns_400(client):
    resp = client.post(
        "/join",
        files={"weird": ("r.csv", REQ_CSV, "text/csv")},
    )
    assert resp.status_code == 400


def test_missing_request_id_column_returns_400(client):
    bad_req = b"id,path\nr1,/a\n"
    resp = client.post(
        "/join",
        files={
            "requests": ("r.csv", bad_req, "text/csv"),
            "attempts": ("a.csv", ATT_CSV, "text/csv"),
        },
    )
    assert resp.status_code == 400
    assert "request_id" in resp.text


def test_unsupported_content_type_415(client):
    resp = client.post("/join", content="hello", headers={"content-type": "text/plain"})
    assert resp.status_code == 415


def test_temp_dir_cleaned_after_normal_response(client, tmp_path, monkeypatch):
    monkeypatch.setattr(main, "TMP_ROOT", str(tmp_path))
    resp = client.post("/join", files=_files())
    assert resp.status_code == 200
    leftovers = list(tmp_path.glob("csvjoin-*"))
    assert leftovers == []


def test_temp_dir_cleaned_after_validation_error(client, tmp_path, monkeypatch):
    monkeypatch.setattr(main, "TMP_ROOT", str(tmp_path))
    bad_req = b"id,path\nr1,/a\n"
    resp = client.post(
        "/join",
        files={
            "requests": ("r.csv", bad_req, "text/csv"),
            "attempts": ("a.csv", ATT_CSV, "text/csv"),
        },
    )
    assert resp.status_code == 400
    # 校验失败发生在建目录之前；根目录下不应有任何 csvjoin-*
    assert list(tmp_path.glob("csvjoin-*")) == []


def test_real_example_files_end_to_end(client):
    with (EXAMPLES / "requests.csv").open("rb") as rf, (
        EXAMPLES / "attempts.csv"
    ).open("rb") as af:
        resp = client.post(
            "/join",
            files={
                "requests": ("requests.csv", rf, "text/csv"),
                "attempts": ("attempts.csv", af, "text/csv"),
            },
        )
    assert resp.status_code == 200, resp.text
    rows = [json.loads(line) for line in resp.text.splitlines() if line]
    assert [r["request"]["request_id"] for r in rows] == [
        "req-1001",
        "req-1002",
        "req-1002",
        "req-1002",
        "req-1003",
        "req-1004",
    ]


# ---------------------------------------------------------------------------
# 有序归并声明（X-Input-Order / ?input_order=sorted-request-id）
# ---------------------------------------------------------------------------

SORTED_REQ = (
    "request_id,path\n"
    "a,/a1\n"
    "a,/a2\n"
    "b,/b\n"
    "d,/d\n"
).encode()
SORTED_ATT = (
    "request_id,n\n"
    "a,1\n"
    "a,2\n"
    "c,9\n"   # 孤儿尝试，requests 里没有 c
    "d,3\n"
).encode()


def _sorted_files():
    return {
        "requests": ("requests.csv", SORTED_REQ, "text/csv"),
        "attempts": ("attempts.csv", SORTED_ATT, "text/csv"),
    }


def test_sorted_header_declaration_happy_path(client):
    resp = client.post(
        "/join",
        headers={"X-Input-Order": "sorted-request-id"},
        files=_sorted_files(),
    )
    assert resp.status_code == 200, resp.text
    rows = [json.loads(line) for line in resp.text.splitlines() if line]
    # 两条同号请求行各自展开两条尝试，b 无匹配给 null
    assert [(r["request"]["path"], r["attempt"] and r["attempt"]["n"])
            for r in rows] == [
        ("/a1", "1"),
        ("/a1", "2"),
        ("/a2", "1"),
        ("/a2", "2"),
        ("/b", None),
        ("/d", "3"),
    ]


def test_sorted_query_declaration_happy_path(client):
    resp = client.post(
        "/join?input_order=sorted-request-id", files=_sorted_files()
    )
    assert resp.status_code == 200
    assert len(resp.text.splitlines()) == 6


def test_sorted_header_and_query_consistent(client):
    resp = client.post(
        "/join?input_order=sorted-request-id",
        headers={"X-Input-Order": "sorted-request-id"},
        files=_sorted_files(),
    )
    assert resp.status_code == 200
    assert len(resp.text.splitlines()) == 6


def test_sorted_json_body_declaration(client):
    resp = client.post(
        "/join?input_order=sorted-request-id",
        json={
            "requests": SORTED_REQ.decode(),
            "attempts": SORTED_ATT.decode(),
        },
    )
    assert resp.status_code == 200
    assert len(resp.text.splitlines()) == 6


def test_sorted_invalid_declaration_value_returns_400(client):
    resp = client.post(
        "/join?input_order=sorted", files=_sorted_files()
    )
    assert resp.status_code == 400
    assert "sorted-request-id" in resp.text


def test_sorted_conflicting_declarations_return_400(client):
    resp = client.post(
        "/join?input_order=sorted-request-id",
        headers={"X-Input-Order": "other"},
        files=_sorted_files(),
    )
    assert resp.status_code == 400


def test_sorted_path_creates_no_temp_job_dir(client, tmp_path, monkeypatch):
    monkeypatch.setattr(main, "TMP_ROOT", str(tmp_path))
    resp = client.post(
        "/join",
        headers={"X-Input-Order": "sorted-request-id"},
        files=_sorted_files(),
    )
    assert resp.status_code == 200
    # 有序归并不建作业目录：TMP_ROOT 下不应出现任何 csvjoin-*
    assert list(tmp_path.glob("csvjoin-*")) == []


def test_sorted_unsorted_actual_input_aborts_started_stream(client):
    # attempts 尾部 z -> a 逆序，且这两个 id 在 requests 中都不存在，
    # 属于“即使余下尝试不会匹配也要核对顺序”的情形。
    bad_att = (
        "request_id,n\n"
        "a,1\n"
        "z,2\n"
        "a,3\n"
    ).encode()
    partial_ids = []
    with pytest.raises(CsvOrderError):
        with client.stream(
            "POST",
            "/join",
            headers={"X-Input-Order": "sorted-request-id"},
            files={
                "requests": ("requests.csv", SORTED_REQ, "text/csv"),
                "attempts": ("attempts.csv", bad_att, "text/csv"),
            },
        ) as resp:
            # 200 响应头已经发出
            assert resp.status_code == 200
            for line in resp.iter_lines():
                if line:
                    partial_ids.append(
                        json.loads(line)["request"]["request_id"]
                    )
    # 已产出部分正文（a、b），但流被中止、没有正常结束
    assert partial_ids  # 非空：响应确实已经开始


def test_sorted_request_inversion_aborts_started_stream(client):
    bad_req = b"request_id,path\nb,/b\na,/a\n"
    with pytest.raises(CsvOrderError):
        with client.stream(
            "POST",
            "/join",
            headers={"X-Input-Order": "sorted-request-id"},
            files={
                "requests": ("requests.csv", bad_req, "text/csv"),
                "attempts": ("attempts.csv", SORTED_ATT, "text/csv"),
            },
        ) as resp:
            assert resp.status_code == 200
            for _ in resp.iter_lines():
                pass


def test_sorted_shipped_example_files_end_to_end(client):
    with (EXAMPLES / "sorted-requests.csv").open("rb") as rf, (
        EXAMPLES / "sorted-attempts.csv"
    ).open("rb") as af:
        resp = client.post(
            "/join",
            headers={"X-Input-Order": "sorted-request-id"},
            files={
                "requests": ("requests.csv", rf, "text/csv"),
                "attempts": ("attempts.csv", af, "text/csv"),
            },
        )
    assert resp.status_code == 200, resp.text
    assert resp.text == (EXAMPLES / "sorted-expected-output.ndjson").read_text()


def test_sorted_shipped_tail_inversion_example_aborts(client):
    with (EXAMPLES / "sorted-requests.csv").open("rb") as rf, (
        EXAMPLES / "sorted-attempts-tail-inversion.csv"
    ).open("rb") as af:
        with pytest.raises(CsvOrderError):
            with client.stream(
                "POST",
                "/join",
                headers={"X-Input-Order": "sorted-request-id"},
                files={
                    "requests": ("requests.csv", rf, "text/csv"),
                    "attempts": ("attempts.csv", af, "text/csv"),
                },
            ) as resp:
                assert resp.status_code == 200
                collected = 0
                for _ in resp.iter_lines():
                    collected += 1
    # 9 条正常记录在中止前已发出
    assert collected == 9


def test_unsorted_default_path_still_indexes_unsorted_input(client, tmp_path,
                                                            monkeypatch):
    monkeypatch.setattr(main, "TMP_ROOT", str(tmp_path))
    # 不声明有序：即便输入乱序，默认 SQLite 路径照常出数并清理目录
    bad_att = b"request_id,n\nz,2\na,1\n"
    resp = client.post(
        "/join",
        files={
            "requests": ("requests.csv", SORTED_REQ, "text/csv"),
            "attempts": ("attempts.csv", bad_att, "text/csv"),
        },
    )
    assert resp.status_code == 200
    rows = [json.loads(line) for line in resp.text.splitlines() if line]
    # 4 条请求行（a x2、b、d）；a 匹配 1 条尝试 -> 2+1+1 = 4 行
    assert len(rows) == 4
    assert list(tmp_path.glob("csvjoin-*")) == []
