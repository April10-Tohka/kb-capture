"""文本切分器（langchain_text_splitters）。

替代原 f_rag.py 手写的 `#~######` 正则切片：
- 先按 Markdown 标题层级切（保留层级元数据）；
- 再对超长块用 RecursiveCharacterTextSplitter 递归切（中文友好的分隔符）。

offline 分块统一走这里；online 若需重切也可复用。
"""
from langchain_text_splitters import MarkdownHeaderTextSplitter, RecursiveCharacterTextSplitter

# 切分依据的标题层级（越深越好，但太深会碎，取 h1~h4）
_HEADERS = [("#", "h1"), ("##", "h2"), ("###", "h3"), ("####", "h4")]

# 中文友好的递归分隔符：段落 > 换行 > 句号/感叹/疑问 > 分号 > 逗号 > 空格
_SEPARATORS = ["\n\n", "\n", "。", "！", "？", ".", "；", "，", " ", ""]


def markdown_header_splitter() -> MarkdownHeaderTextSplitter:
    """按 Markdown 标题切分的切分器（标题进 metadata，不进正文）。"""
    return MarkdownHeaderTextSplitter(headers_to_split_on=_HEADERS)


def recursive_splitter(chunk_size: int = 800, chunk_overlap: int = 80) -> RecursiveCharacterTextSplitter:
    """超长正文递归切分器。"""
    return RecursiveCharacterTextSplitter(
        chunk_size=chunk_size,
        chunk_overlap=chunk_overlap,
        separators=_SEPARATORS,
        keep_separator=True,
    )
