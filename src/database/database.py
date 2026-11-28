from functools import lru_cache
from typing import Generator

from sqlalchemy import create_engine
from sqlalchemy.orm import DeclarativeBase, sessionmaker

from src.config import get_settings

@lru_cache(maxsize=1)
def get_engine():
    database_url = get_settings().database_url
    if not database_url:
        raise RuntimeError("DATABASE_URL must be configured")
    return create_engine(database_url, pool_pre_ping=True, pool_size=5, max_overflow=10)


def SessionLocal():
    return sessionmaker(autocommit=False, autoflush=False, bind=get_engine())()


class Base(DeclarativeBase):
    pass


def get_db() -> Generator:
    """FastAPI dependency that yields a database session per request."""
    db = SessionLocal()
    try:
        yield db
    finally:
        db.close()
