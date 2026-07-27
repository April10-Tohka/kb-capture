"""rag schema 的行模型(纯 dataclass, 不绑定 ORM; 实际查询见 repository.py 的原始 SQL)。"""
from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime
from typing import Optional
from uuid import UUID


# url_state.status 取值(见 schema.sql 注释)
STATUS_PENDING = "pending"
STATUS_FETCHING = "fetching"
STATUS_EXTRACTING = "extracting"
STATUS_EMBEDDING = "embedding"
STATUS_SUCCESS = "success"
STATUS_FETCH_FAILED = "fetch_failed"
STATUS_EXTRACT_FAILED = "extract_failed"
STATUS_EMBED_FAILED = "embed_failed"
STATUS_LOW_QUALITY = "low_quality"
STATUS_DELETED = "deleted"


@dataclass
class UrlState:
    url: str
    content_hash: Optional[str]
    status: str
    title: Optional[str]
    published_time: Optional[datetime]
    lang: Optional[str]
    raw_html_path: Optional[str]
    chunk_count: int
    last_crawl_time: Optional[datetime]
    last_checked_time: Optional[datetime]
    error_message: Optional[str]
    created_at: Optional[datetime] = None
    updated_at: Optional[datetime] = None


@dataclass
class ChunkRegistry:
    point_id: UUID
    url: str
    chunk_index: int
    section_path: Optional[str]
    token_count: Optional[int]
    created_at: Optional[datetime] = None


@dataclass
class ProcessingFailure:
    id: Optional[int]
    url: Optional[str]
    stage: Optional[str]           # fetch / extract / chunk / embed / upsert
    error_type: Optional[str]
    error_message: Optional[str]
    kafka_topic: Optional[str]
    kafka_offset: Optional[int]
    retry_count: int = 0
    created_at: Optional[datetime] = None
