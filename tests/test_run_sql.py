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
