"""The client routes SQL by its first keyword only; the native parser owns the grammar."""

from __future__ import annotations

import re
from pathlib import Path

import pytest
from repark_dotnet._native_sql import STATEMENT_KEYWORDS, is_statement

_LEXER = Path(__file__).resolve().parents[2] / "src/RePark/Sql/Statements/SqlStatementLexer.cs"


def test_client_keywords_match_the_native_parser() -> None:
    source = _LEXER.read_text(encoding="utf-8")
    block = re.search(r"StatementKeywords = new\(StringComparer\.Ordinal\)\s*\{(?P<body>.*?)\};", source, re.S)
    assert block is not None
    assert set(re.findall(r'"([A-Z]+)"', block["body"])) == set(STATEMENT_KEYWORDS)


@pytest.mark.parametrize(
    ("text", "statement"),
    [
        ("SELECT 1", False),
        ("  -- note\n with t AS (SELECT 1) SELECT * FROM t", False),
        ("/* a */ /* b */ VALUES (1)", False),
        ("show tables", True),
        ("\r\n\tDesc t", True),
        ("-- only a comment", False),
        ("/* unterminated", True),
        ("INSERTED", False),
    ],
)
def test_routes_by_first_keyword(text: str, statement: bool) -> None:
    assert is_statement(text) is statement
