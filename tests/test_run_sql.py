"""Test bộ tách statement của scripts/run_sql.py (logic thuần, không gọi gateway)."""

from __future__ import annotations

import sys
from pathlib import Path

REPO_ROOT = Path(__file__).resolve().parents[1]
if str(REPO_ROOT) not in sys.path:
    sys.path.insert(0, str(REPO_ROOT))

from scripts.run_sql import split_statements  # noqa: E402


def test_split_keeps_semicolons_in_strings_comments_and_statement_set():
    sql = """
    -- comment; with semicolon
    CREATE TABLE t (a STRING) WITH ('k' = 'x;y');
    SELECT * FROM t /*+ OPTIONS('a'='b') */;
    EXECUTE STATEMENT SET
    BEGIN
    INSERT INTO a SELECT * FROM t;
    INSERT INTO b SELECT * FROM t;
    END;
    SELECT 1
    """
    out = split_statements(sql)
    assert len(out) == 4
    assert "'x;y'" in out[0]
    assert "/*+ OPTIONS" in out[1]
    assert out[2].startswith("EXECUTE STATEMENT SET") and out[2].endswith("END")
    assert out[2].count("INSERT INTO") == 2
    assert out[3] == "SELECT 1"


def test_read_sql_expands_includes_and_build_env_precedence(tmp_path):
    from scripts.run_sql import build_env, read_sql

    (tmp_path / "rules").mkdir()
    (tmp_path / "rules" / "r.sql").write_text("SELECT ${BURST_MIN_COUNT};\n")
    main = tmp_path / "main.sql"
    main.write_text("--@include rules/r.sql\nSELECT 2;\n")
    text = read_sql(main)
    assert "SELECT ${BURST_MIN_COUNT};" in text and "SELECT 2;" in text and "@include" not in text

    # biến môi trường truyền vào thắng file mặc định; không phụ thuộc deploy/.env hay giá trị mặc định cụ thể
    assert build_env({"BURST_MIN_COUNT": "9"})["BURST_MIN_COUNT"] == "9"
    assert "BURST_MIN_COUNT" in build_env({})


def test_gateway_error_never_echoes_secret_values():
    """Lỗi Gateway có thể in lại câu SQL đã thay biến: mật khẩu/khoá không được hiện ra."""
    from scripts.run_sql import _summarize_error

    env = {"POSTGRES_PASSWORD": "s3cr3t-pw", "LITELLM_MASTER_KEY": "sk-abc123", "POSTGRES_USER": "fraud"}
    err = (
        "POST /v1/sessions/x/statements -> HTTP 500: {\"errors\":[\"Could not execute CREATE TABLE ... "
        "'password' = 's3cr3t-pw' ... Caused by: bad auth for sk-abc123\"]}"
    )
    out = _summarize_error(err, env)
    assert "s3cr3t-pw" not in out and "sk-abc123" not in out
    assert "***" in out and "Could not execute" in out
