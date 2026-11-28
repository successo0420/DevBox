import argparse
import json
import os
import sys
from pathlib import Path
from tempfile import NamedTemporaryFile

from src.main import app

OPENAPI_PATH = Path(__file__).resolve().parent.parent / "openapi.json"


def main() -> int:
    parser = argparse.ArgumentParser(description="Generate/check the OpenAPI contract")
    parser.add_argument("--check", action="store_true")
    args = parser.parse_args()
    document = json.dumps(app.openapi(), indent=2, ensure_ascii=False) + "\n"
    if args.check:
        if not OPENAPI_PATH.exists() or OPENAPI_PATH.read_text(encoding="utf-8") != document:
            print("openapi.json is stale; run `uv run python -m src.openapi`", file=sys.stderr)
            return 1
        print("openapi.json is current")
        return 0
    temporary_path = None
    try:
        with NamedTemporaryFile(
            mode="w",
            encoding="utf-8",
            dir=OPENAPI_PATH.parent,
            delete=False,
        ) as temporary_file:
            temporary_path = Path(temporary_file.name)
            temporary_file.write(document)
        os.replace(temporary_path, OPENAPI_PATH)
    except OSError:
        if temporary_path is not None:
            temporary_path.unlink(missing_ok=True)
        raise
    print(f"Wrote {OPENAPI_PATH}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
