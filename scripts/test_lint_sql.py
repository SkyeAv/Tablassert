"""Exercise the SQLite lint gate without installing the package or building Rust."""

import tempfile
import unittest
from pathlib import Path

from lint_sql import lint_paths, python_queries  # deptry: ignore[DEP001]


class SqlLintTest(unittest.TestCase):
    def test_extracts_literals_and_templates(self) -> None:
        source = """
TABLE_SQL: str = 'SELECT * FROM "{table}" ORDER BY rowid'
conn.execute("SELECT 1")
lib.sql(db, None, "SELECT 2")
lib.sql(db, table=None, query="SELECT 3")
conn.execute(user_input)
notes = "SELECT this is not executed"
"""
        assert list(python_queries(source)) == [(2, 'SELECT * FROM "{table}" ORDER BY rowid'), (3, "SELECT 1"), (4, "SELECT 2"), (5, "SELECT 3")]

    def test_flags_join_and_parse_regressions(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            python = root / "source.py"
            python.write_text('conn.execute("SELECT a.x FROM a JOIN b ORDER BY a.x")\n', encoding="utf-8")
            sql = root / "source.sql"
            sql.write_text("\nSELECT a.x FROM a LEFT JOIN b ON a.id = b.id;\n", encoding="utf-8")
            invalid = root / "invalid.sql"
            invalid.write_text("SELEC a.x FROM a;\n", encoding="utf-8")
            findings = list(lint_paths([python, sql, invalid]))
            assert len(findings) == 3
            assert findings[0].startswith(f"{python}:1: AM08:")
            assert findings[1].startswith(f"{sql}:2: ST11:")
            assert findings[2].startswith(f"{invalid}:1: PRS:")

    def test_treats_jinja_delimiters_as_sql_text(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / "source.sql"
            path.write_text("SELECT * FROM genes WHERE gene_a = '{{brca1}}' OR gene_a = '{%literal%}' ORDER BY gene_a;\n", encoding="utf-8")
            assert not list(lint_paths([path]))

    def test_accepts_intentional_cross_join_and_table_scan(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / "source.sql"
            path.write_text('SELECT * FROM "genes" ORDER BY rowid;\nSELECT a.x, b.y FROM a CROSS JOIN b;\n', encoding="utf-8")
            assert not list(lint_paths([path]))
