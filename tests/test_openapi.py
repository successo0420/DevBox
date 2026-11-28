import json
import sys

from src import openapi


def test_openapi_command_writes_the_generated_document(tmp_path, monkeypatch, capsys):
    output = tmp_path / "openapi.json"
    monkeypatch.setattr(openapi, "OPENAPI_PATH", output)
    monkeypatch.setattr(sys, "argv", ["src.openapi"])

    assert openapi.main() == 0
    assert json.loads(output.read_text(encoding="utf-8")) == openapi.app.openapi()
    assert list(tmp_path.iterdir()) == [output]
    assert "Wrote " in capsys.readouterr().out


def test_openapi_check_fails_for_a_stale_contract(tmp_path, monkeypatch, capsys):
    output = tmp_path / "openapi.json"
    output.write_text("{}\n", encoding="utf-8")
    monkeypatch.setattr(openapi, "OPENAPI_PATH", output)
    monkeypatch.setattr(sys, "argv", ["src.openapi", "--check"])

    assert openapi.main() == 1
    assert "openapi.json is stale" in capsys.readouterr().err
