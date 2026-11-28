#!/usr/bin/env python3
"""Đưa file SQL vào Flink SQL Gateway (REST), tách statement, in kết quả / job id.

Dùng một session cho mọi file (catalog/bảng TEMPORARY tạo ở file trước còn ở file sau).
Biến `${NAME}` trong SQL được thay từ môi trường; `deploy/.env` được nạp nếu có
(biến đã đặt sẵn trong shell thắng). Thiếu biến thì dừng, không đoán giá trị.

    python3 scripts/run_sql.py jobs/sql/00_catalog.sql jobs/sql/10_ingest.sql
    python3 scripts/run_sql.py jobs/sql/00_catalog.sql jobs/sql/20_detect.sql
    python3 scripts/run_sql.py -e "SELECT COUNT(*) FROM fluss.fraud.transactions /*+ OPTIONS('scan.startup.mode'='earliest','scan.bounded.mode'='latest-offset') */"

Thứ tự ưu tiên của biến: môi trường shell > deploy/.env > jobs/sql/params.env (mặc định tham số luật).
Dòng `--@include <đường dẫn tương đối file hiện tại>` được thay bằng nội dung file đó trước khi tách statement.
"""

from __future__ import annotations

import argparse
import json
import os
import re
import sys
import time
import urllib.error
import urllib.request
from pathlib import Path
from typing import Dict, Iterator, List, Optional, Tuple

# Cổng host của SQL Gateway (GATEWAY_PORT trong deploy/.env); đổi bằng --url hoặc SQL_GATEWAY_URL.
DEFAULT_GATEWAY_URL = "http://localhost:18083"
# Thời gian chờ tối đa cho kết quả của một statement (giây). Query streaming không kết thúc
# sẽ bị cắt ở mốc này; INSERT trả job id ngay nên không bị ảnh hưởng.
DEFAULT_TIMEOUT_S = 120.0
POLL_INTERVAL_S = 0.5
HTTP_TIMEOUT_S = 60.0
_REPO_ROOT = Path(__file__).resolve().parents[1]
_ENV_FILE = _REPO_ROOT / "deploy" / ".env"
# Mặc định của các tham số luật (ngưỡng, kích thước cửa sổ, TTL); nơi duy nhất khai báo giá trị mặc định.
_PARAMS_FILE = _REPO_ROOT / "jobs" / "sql" / "params.env"
_INCLUDE = re.compile(r"^[ \t]*--@include[ \t]+(\S+)[ \t]*$", re.MULTILINE)
_VAR = re.compile(r"\$\{([A-Za-z_][A-Za-z0-9_]*)\}")
# Tên biến mang bí mật: giá trị của chúng bị che khỏi lỗi Gateway (lỗi có thể in lại nguyên câu SQL đã thay biến).
_SECRET_NAME = re.compile(r"PASSWORD|KEY|SECRET", re.IGNORECASE)
# Giá trị ngắn hơn mốc này không che: che chuỗi 1-3 ký tự sẽ làm hỏng thông báo lỗi mà không bảo vệ được gì.
_MIN_SECRET_LEN = 4


def split_statements(sql: str) -> List[str]:
    """Tách theo `;` ngoài chuỗi '...', "...", comment `--` và `/* */`.

    `EXECUTE STATEMENT SET BEGIN ... END;` là một statement duy nhất dù chứa nhiều `;`.
    """
    parts: List[str] = []
    buf: List[str] = []
    i, n = 0, len(sql)
    in_set_block = False
    while i < n:
        c = sql[i]
        if c in ("'", '"', "`"):
            j = i + 1
            while j < n:
                if sql[j] == c:
                    if j + 1 < n and sql[j + 1] == c:  # '' là dấu nháy thoát
                        j += 2
                        continue
                    break
                j += 1
            buf.append(sql[i : j + 1])
            i = j + 1
        elif sql.startswith("--", i):
            j = sql.find("\n", i)
            i = n if j == -1 else j  # bỏ comment, giữ xuống dòng
        elif sql.startswith("/*", i) and not sql.startswith("/*+", i):
            j = sql.find("*/", i + 2)
            i = n if j == -1 else j + 2
        elif c == ";":
            text = "".join(buf).strip()
            upper = " ".join(text.upper().split())
            if upper.startswith("EXECUTE STATEMENT SET") and not upper.endswith(" END"):
                in_set_block = True
            if in_set_block and not upper.endswith(" END"):
                buf.append(c)
            else:
                in_set_block = False
                if text:
                    parts.append(text)
                buf = []
            i += 1
        else:
            buf.append(c)
            i += 1
    tail = "".join(buf).strip()
    if tail:
        parts.append(tail)
    return parts


def substitute(sql: str, env: Dict[str, str]) -> str:
    def repl(m: "re.Match[str]") -> str:
        name = m.group(1)
        if name not in env:
            raise SystemExit("thiếu biến môi trường %s (đặt trong shell hoặc deploy/.env)" % name)
        return env[name]

    return _VAR.sub(repl, sql)


def load_env_file(path: Path) -> Dict[str, str]:
    out: Dict[str, str] = {}
    if not path.is_file():
        return out
    for line in path.read_text(encoding="utf-8").splitlines():
        line = line.strip()
        if not line or line.startswith("#") or "=" not in line:
            continue
        key, _, value = line.partition("=")
        out[key.strip()] = value.strip().strip("'\"")
    return out


def build_env(environ: Optional[Dict[str, str]] = None) -> Dict[str, str]:
    """params.env (mặc định) < deploy/.env < môi trường: biến đặt sẵn trong shell thắng."""
    env = dict(load_env_file(_PARAMS_FILE))
    env.update(load_env_file(_ENV_FILE))
    env.update(os.environ if environ is None else environ)
    return env


def read_sql(path: Path, _seen: Tuple[Path, ...] = ()) -> str:
    """Đọc file SQL, mở rộng `--@include` (đệ quy, chặn vòng lặp)."""
    path = path.resolve()
    if path in _seen:
        raise SystemExit("--@include vòng lặp tại %s" % path)

    def repl(m: "re.Match[str]") -> str:
        return read_sql(path.parent / m.group(1), _seen + (path,))

    return _INCLUDE.sub(repl, path.read_text(encoding="utf-8"))


class Gateway:
    def __init__(self, base_url: str) -> None:
        self.base = base_url.rstrip("/")

    def _call(self, method: str, path: str, body: Optional[dict] = None) -> dict:
        data = None if body is None else json.dumps(body).encode("utf-8")
        req = urllib.request.Request(
            self.base + path,
            data=data,
            method=method,
            headers={"Content-Type": "application/json"},
        )
        try:
            with urllib.request.urlopen(req, timeout=HTTP_TIMEOUT_S) as resp:
                return json.loads(resp.read().decode("utf-8") or "{}")
        except urllib.error.HTTPError as e:
            raise RuntimeError("%s %s -> HTTP %d: %s" % (method, path, e.code, e.read().decode("utf-8", "replace")))

    def open_session(self) -> str:
        return self._call("POST", "/v1/sessions", {})["sessionHandle"]

    def close_session(self, sid: str) -> None:
        try:
            self._call("DELETE", "/v1/sessions/" + sid)
        except RuntimeError:
            pass

    def execute(self, sid: str, statement: str) -> str:
        return self._call("POST", "/v1/sessions/%s/statements" % sid, {"statement": statement})["operationHandle"]

    def rows(self, sid: str, oid: str, timeout_s: float) -> Iterator[List[object]]:
        """Poll kết quả tới EOS hoặc hết `timeout_s`; mỗi phần tử là danh sách field của một dòng."""
        deadline = time.monotonic() + timeout_s
        uri = "/v1/sessions/%s/operations/%s/result/0" % (sid, oid)
        while time.monotonic() < deadline:
            page = self._call("GET", uri)
            kind = page.get("resultType")
            if kind == "PAYLOAD":
                for row in page.get("results", {}).get("data", []):
                    yield [row.get("kind")] + list(row.get("fields", []))
            if kind == "EOS":
                return
            nxt = page.get("nextResultUri")
            if nxt:
                uri = nxt[nxt.index("/v1/") :] if "/v1/" in nxt else nxt
            if kind == "NOT_READY":
                time.sleep(POLL_INTERVAL_S)
        print("-- hết thời gian chờ (%.0fs), dừng đọc kết quả" % timeout_s)


def redact_secrets(text: str, env: Dict[str, str]) -> str:
    """Thay giá trị của biến PASSWORD/KEY/SECRET trong `env` bằng `***` (giá trị dài trước để không che dở)."""
    values = {v for k, v in env.items() if _SECRET_NAME.search(k) and len(v) >= _MIN_SECRET_LEN}
    for v in sorted(values, key=len, reverse=True):
        text = text.replace(v, "***")
    return text


def _summarize_error(text: str, env: Optional[Dict[str, str]] = None) -> str:
    """Gateway trả cả stack trace dạng một dòng; giữ dòng đầu và mọi `Caused by:` để thấy nguyên nhân gốc.

    Che bí mật TRƯỚC khi cắt: lỗi Gateway có thể in lại câu SQL đã thay biến (vd. mật khẩu postgres-cdc).
    """
    text = text.replace("\\n", "\n").replace("\\t", "\t")
    if env:
        text = redact_secrets(text, env)
    causes = [ln.strip() for ln in text.splitlines() if "Caused by:" in ln]
    head = text[:300].replace("\n", " ")
    return head + ("\n   " + "\n   ".join(causes) if causes else "")


def main(argv: Optional[List[str]] = None) -> int:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("files", nargs="*", help="file .sql, chạy theo thứ tự trong một session")
    ap.add_argument("-e", "--execute", action="append", default=[], help="chạy thêm SQL trực tiếp")
    ap.add_argument("--url", default=os.environ.get("SQL_GATEWAY_URL", DEFAULT_GATEWAY_URL))
    ap.add_argument("--timeout", type=float, default=DEFAULT_TIMEOUT_S, help="giây chờ kết quả mỗi statement")
    args = ap.parse_args(argv)

    env = build_env()
    sources = [read_sql(Path(f)) for f in args.files] + list(args.execute)
    if not sources:
        ap.error("cần ít nhất một file hoặc -e")
    # Tách trước, thay biến sau: bản in ra console là bản chưa thay, không lộ credential.
    statements = [s for src in sources for s in split_statements(src)]

    gw = Gateway(args.url)
    sid = gw.open_session()
    rc = 0
    try:
        for stmt in statements:
            print(">> " + " ".join(stmt.split())[:90])
            try:
                oid = gw.execute(sid, substitute(stmt, env))
                for row in gw.rows(sid, oid, args.timeout):
                    print("   " + " | ".join(str(x) for x in row))
            except RuntimeError as e:
                print("!! " + _summarize_error(str(e), env))
                rc = 1
                break
    finally:
        gw.close_session(sid)
    return rc


if __name__ == "__main__":
    sys.exit(main())
