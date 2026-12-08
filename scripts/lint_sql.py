"""Check SQLite query syntax and expensive query shapes in versioned source files."""

from __future__ import annotations

import ast
import subprocess
from collections.abc import Iterator
from pathlib import Path

from sqlfluff.core import Linter  # deptry: ignore[DEP004]
from sqlfluff.core.config import FluffConfig  # deptry: ignore[DEP004]


def python_queries(source: str) -> Iterator[tuple[int, str]]:
    """Find SQL literals at execution sites and in explicitly named SQL templates."""
    for node in ast.walk(ast.parse(source)):
        value: ast.expr | None = None
        if isinstance(node, (ast.Assign, ast.AnnAssign)):
            targets = node.targets if isinstance(node, ast.Assign) else [node.target]
            if any(isinstance(target, ast.Name) and target.id.endswith("_SQL") for target in targets):
                value = node.value
        elif isinstance(node, ast.Call):
            name = node.func.attr if isinstance(node.func, ast.Attribute) else node.func.id if isinstance(node.func, ast.Name) else ""
            if name in {"execute", "executemany", "executescript"} and node.args:
                value = node.args[0]
            elif name == "sql":
                value = next((kw.value for kw in node.keywords if kw.arg == "query"), node.args[2] if len(node.args) >= 3 else None)
        if isinstance(value, ast.Constant) and isinstance(value.value, str):
            yield value.lineno, value.value


def lint_paths(paths: list[Path]) -> Iterator[str]:
    # Raw templating keeps Jinja delimiters inside SQLite string literals intact.
    config = FluffConfig(overrides={"dialect": "sqlite", "templater": "raw", "rules": "AM08,ST11"})
    # AM08 catches supported unconditioned JOIN forms, but is not a general
    # cross-product detector. ST11 finds joins whose table is otherwise unused.
    linter = Linter(config=config)
    for path in paths:
        source = path.read_text(encoding="utf-8")
        queries = python_queries(source) if path.suffix == ".py" else [(1, source)]
        for line, query in queries:
            for violation in linter.lint_string(query, fname=str(path)).get_violations():
                # Python literals may contain escaped newlines, so report their
                # source location rather than treating query offsets as file offsets.
                location = line if path.suffix == ".py" else violation.line_no
                yield f"{path}:{location}: {violation.rule_code()}: {violation.description}"


def main() -> int:
    files = subprocess.check_output(["git", "ls-files", "--cached", "--others", "--exclude-standard", "-z"], text=True).split("\0")
    paths = sorted({Path(name) for name in files if name.endswith((".py", ".sql")) and Path(name).is_file()})
    findings = list(lint_paths(paths))
    for finding in findings:
        print(finding)
    return int(bool(findings))


if __name__ == "__main__":
    raise SystemExit(main())
