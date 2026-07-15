"""Phase 5 数据库层：SQLAlchemy 引擎 + session 工厂。

用 psycopg 3 驱动（sqlalchemy 2.0 + postgresql+psycopg://）。
消费端是短事务（先查/写 notes，再 commit Kafka offset），故 expire_on_commit=False。
"""
from sqlalchemy import create_engine
from sqlalchemy.orm import sessionmaker

from common.config import pg_dsn

engine = create_engine(pg_dsn(), pool_pre_ping=True, future=True, pool_size=5, max_overflow=10)
SessionLocal = sessionmaker(bind=engine, expire_on_commit=False, future=True)
