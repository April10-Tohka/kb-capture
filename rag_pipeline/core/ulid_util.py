"""ULID 生成(纯标准库实现, 无第三方依赖)。

ULID = 26 字符 Crockford Base32, 时间前缀可排序, 文件系统安全。
不依赖 URL/标题(见 docs/temp.md §1/§2): article_id 是 Article 的身份, 与 URL identity/Snapshot identity 分离。

格式: 10 字符时间戳(ms, 48 bit) + 16 字符随机(80 bit) = 26 字符。
"""
from __future__ import annotations

import os
import time

# Crockford Base32 字母表(无 I/L/O/U, 避免与 1/0 混淆)
_CROCKFORD = "0123456789ABCDEFGHJKMNPQRSTVWXYZ"


def _encode_int(value: int, length: int) -> str:
    """把非负整数编码为 Crockford Base32, 左填充到 length 字符。"""
    if value < 0:
        raise ValueError("value must be non-negative")
    chars = ["0"] * length
    for i in range(length - 1, -1, -1):
        chars[i] = _CROCKFORD[value & 0x1F]
        value >>= 5
    return "".join(chars)


def new_article_id() -> str:
    """生成 26 字符 ULID 字符串(大写 Crockford Base32, 时间前缀可排序)。"""
    timestamp_ms = int(time.time() * 1000)
    randomness = os.urandom(10)
    ts_part = _encode_int(timestamp_ms, 10)       # 48 bit → 10 chars
    rand_int = int.from_bytes(randomness, "big")
    rand_part = _encode_int(rand_int, 16)          # 80 bit → 16 chars
    return ts_part + rand_part


def is_valid_ulid(s: str) -> bool:
    """校验是否为合法 ULID(26 字符, 全在 Crockford Base32 字母表内)。"""
    if len(s) != 26:
        return False
    return all(c in _CROCKFORD for c in s.upper())
