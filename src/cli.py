import argparse
import json
import sys
from datetime import datetime, timezone

from sqlalchemy.exc import IntegrityError

from src.auth.tokens import VALID_SCOPES, create_api_token
from src.database.database import SessionLocal
from src.database.models.entities import ApiToken


def _write_json(value: object) -> None:
    sys.stdout.write(json.dumps(value) + "\n")


def _create_token(args: argparse.Namespace) -> int:
    if not sys.stdout.isatty():
        print(
            "Token creation requires an interactive terminal; "
            "refusing to emit a secret to redirected output.",
            file=sys.stderr,
        )
        return 2
    scopes = [scope.strip() for scope in args.scopes.split(",") if scope.strip()]
    try:
        with SessionLocal() as db:
            token, raw_token = create_api_token(db, args.name, scopes)
    except ValueError:
        print("Invalid credential name or scopes", file=sys.stderr)
        return 2
    except IntegrityError:
        print("A credential with that name already exists", file=sys.stderr)
        return 2
    _write_json({"name": token.name, "scopes": token.scopes, "token": raw_token})
    return 0


def _revoke_token(args: argparse.Namespace) -> int:
    with SessionLocal() as db:
        record = db.query(ApiToken).filter(ApiToken.name == args.name).one_or_none()
        if record is None:
            print("Credential entry was not found", file=sys.stderr)
            return 1
        if record.revoked_at is None:
            record.revoked_at = datetime.now(timezone.utc)
            db.commit()
        _write_json({"name": record.name, "revoked": True})
    return 0


def _list_tokens(args: argparse.Namespace) -> int:
    with SessionLocal() as db:
        records = db.query(ApiToken).order_by(ApiToken.name).all()
        _write_json(
            [
                {
                    "name": record.name,
                    "scopes": record.scopes,
                    "created_at": record.created_at.isoformat(),
                    "revoked_at": (
                        record.revoked_at.isoformat() if record.revoked_at else None
                    ),
                }
                for record in records
            ]
        )
    return 0


def main() -> int:
    parser = argparse.ArgumentParser(prog="devbox")
    commands = parser.add_subparsers(dest="command", required=True)
    tokens = commands.add_parser("tokens")
    actions = tokens.add_subparsers(dest="action", required=True)

    create = actions.add_parser("create")
    create.add_argument("--name", required=True)
    create.add_argument("--scopes", required=True)
    create.set_defaults(handler=_create_token)

    revoke = actions.add_parser("revoke")
    revoke.add_argument("--name", required=True)
    revoke.set_defaults(handler=_revoke_token)

    list_command = actions.add_parser("list")
    list_command.set_defaults(handler=_list_tokens)

    args = parser.parse_args()
    parsed_scopes = {
        scope.strip() for scope in args.scopes.split(",") if scope.strip()
    } if args.action == "create" else set()
    unknown_scopes = parsed_scopes - VALID_SCOPES
    if unknown_scopes:
        parser.error(f"unknown scopes: {', '.join(sorted(unknown_scopes))}")
    return args.handler(args)


if __name__ == "__main__":
    raise SystemExit(main())
