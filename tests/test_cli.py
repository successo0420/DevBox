import argparse
import sys
from types import SimpleNamespace

import pytest

from src import cli


def test_token_creation_refuses_redirected_output(monkeypatch, capsys):
    monkeypatch.setattr(
        cli,
        "sys",
        SimpleNamespace(
            stdout=SimpleNamespace(isatty=lambda: False),
            stderr=sys.stderr,
        ),
    )
    monkeypatch.setattr(
        cli,
        "SessionLocal",
        lambda: pytest.fail("database must not be accessed for redirected output"),
    )

    result = cli._create_token(argparse.Namespace(name="phone", scopes="read"))

    captured = capsys.readouterr()
    assert result == 2
    assert "interactive terminal" in captured.err
    assert captured.out == ""
