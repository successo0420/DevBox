import os
from typing import Generator

from dotenv import load_dotenv
from sqlalchemy import create_engine
from sqlalchemy.orm import DeclarativeBase, sessionmaker

load_dotenv()

# Default points to Node 2's Tailscale IP and your general_storage database
DATABASE_URL = os.getenv(
    "DATABASE_URL",
)

# pool_pre_ping=True automatically recovers connections if the Tailscale tunnel blips
engine = create_engine(
    DATABASE_URL, pool_pre_ping=True, pool_size=5, max_overflow=10, echo=False
)

SessionLocal = sessionmaker(autocommit=False, autoflush=False, bind=engine)


class Base(DeclarativeBase):
    pass


def get_db() -> Generator:
    """FastAPI dependency that yields a database session per request."""
    db = SessionLocal()
    try:
        yield db
    finally:
        db.close()
