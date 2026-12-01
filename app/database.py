from sqlalchemy import create_engine, text
from sqlalchemy.orm import declarative_base, sessionmaker

from app.config import DATABASE_URL

connect_args = {"check_same_thread": False} if DATABASE_URL.startswith("sqlite") else {}

engine = create_engine(DATABASE_URL, connect_args=connect_args, pool_pre_ping=True)
SessionLocal = sessionmaker(autocommit=False, autoflush=False, bind=engine)
Base = declarative_base()


def get_db():
    db = SessionLocal()
    try:
        yield db
    finally:
        db.close()


def init_db():
    from app import models  # noqa: F401

    Base.metadata.create_all(bind=engine)
    if DATABASE_URL.startswith("sqlite"):
        with engine.begin() as conn:
            migrations = [
                ("social_post_records", "reposts_count", "INTEGER"),
                ("social_daily_snapshots", "total_reposts", "INTEGER DEFAULT 0"),
                ("social_daily_snapshots", "daily_gain", "INTEGER DEFAULT 0"),
                ("contract_daily_snapshots", "failed_tx_count", "INTEGER DEFAULT 0"),
            ]
            for table, col, col_type in migrations:
                cols = {r[1] for r in conn.execute(text(f"PRAGMA table_info({table})")).fetchall()}
                if col not in cols:
                    conn.execute(text(f"ALTER TABLE {table} ADD COLUMN {col} {col_type}"))
