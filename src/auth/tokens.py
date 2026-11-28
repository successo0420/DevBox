import hashlib
import secrets

from sqlalchemy.orm import Session

from src.database.models.entities import ApiToken

VALID_SCOPES = frozenset({"read", "act", "deploy"})


def hash_token(token: str) -> str:
    return hashlib.sha256(token.encode("utf-8")).hexdigest()


def create_api_token(
    db: Session,
    name: str,
    scopes: list[str],
) -> tuple[ApiToken, str]:
    name = name.strip()
    if not name or len(name) > 128:
        raise ValueError("Token name must contain 1 to 128 characters")
    if not scopes or len(set(scopes)) != len(scopes) or not set(scopes) <= VALID_SCOPES:
        raise ValueError("Scopes must be a non-empty subset of read, act, deploy")
    raw_token = secrets.token_urlsafe(32)
    record = ApiToken(name=name, token_hash=hash_token(raw_token), scopes=sorted(scopes))
    db.add(record)
    db.commit()
    db.refresh(record)
    return record, raw_token
