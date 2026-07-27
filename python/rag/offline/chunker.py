"""节点 6 — 分块（LangChain langchain_text_splitters，替代原 f_rag 正则切片）。

从一篇笔记（notes 表原料）构造分块列表，每个分块含：
  chunk_index / chunk_type / heading / content / embed_text
chunk_type 三类（与原 f_rag 对齐，保证 online 检索语义不变）：
  - summary : 笔记级 ai_summary（被当作一个摘要分块）
  - section : markdown 正文按标题层级切，超长再递归切
  - qa      : qa_jsonb 拆出的问答对

embed_text 是送进向量化的文本（标题/摘要会前置，增强检索上下文）。
"""
from rag.common.text_splitters import markdown_header_splitter, recursive_splitter
from rag.offline.config import DEFAULT_CHUNK_SIZE, DEFAULT_CHUNK_OVERLAP


def _heading_from_metadata(meta: dict) -> str:
    """把 MarkdownHeaderTextSplitter 的层级元数据拼成单层标题文本。"""
    for key in ("h1", "h2", "h3", "h4"):
        if meta.get(key):
            return meta[key].strip()
    return ""


def _split_markdown(md: str, chunk_size: int, chunk_overlap: int):
    """按标题层级切分 markdown，超长块再递归切，返回 [(heading, body), ...]。

    无标题时退化为整篇一个分块。标题会进入分块正文（heading 额外存一份元数据）。
    """
    if not md or not md.strip():
        return []

    header_splitter = markdown_header_splitter()
    recursive = recursive_splitter(chunk_size, chunk_overlap)

    sections, cur_heading, cur_body = [], "", []
    for line in md.splitlines():
        stripped = line.strip()
        # 简单检测标题行（与 MarkdownHeaderTextSplitter 口径一致）
        if stripped.startswith("#") and 1 <= stripped.count("#", 0, stripped.find(" ")) <= 4:
            if cur_heading or cur_body:
                sections.append((cur_heading, "\n".join(cur_body).strip()))
            cur_heading = stripped.lstrip("#").strip()
            cur_body = []
        else:
            cur_body.append(line)
    if cur_heading or cur_body:
        sections.append((cur_heading, "\n".join(cur_body).strip()))

    # 用 langchain 正式切（保证标题进 metadata + 超长递归），与上面手检互补
    try:
        lang_splits = header_splitter.split_text(md)
        sections = []
        for s in lang_splits:
            heading = _heading_from_metadata(s.metadata)
            body = s.page_content.strip()
            if not body:
                continue
            if len(body) > chunk_size:
                for sub in recursive.split_text(body):
                    sections.append((heading, sub))
            else:
                sections.append((heading, body))
    except Exception as e:
        # 切分器异常时退回上面的手检结果，保证不丢块
        print(f"⚠️ langchain 切分异常，退回基础切分: {e}")

    return sections


def build_chunks(
    note: dict,
    chunk_size: int = DEFAULT_CHUNK_SIZE,
    chunk_overlap: int = DEFAULT_CHUNK_OVERLAP,
) -> list:
    """从笔记原料构造分块列表（不含向量，向量由 embedder 阶段补）。"""
    chunks = []
    idx = 0
    title = note.get("title", "") or ""

    # 1) 摘要分块
    ai_summary = (note.get("ai_summary") or "").strip()
    if ai_summary:
        chunks.append({
            "chunk_index": idx,
            "chunk_type": "summary",
            "heading": "摘要",
            "content": ai_summary,
            "embed_text": f"{title}\n摘要: {ai_summary}",
        })
        idx += 1

    # 2) 正文分块（按标题切，超长递归）
    for heading, body in _split_markdown(note.get("markdown", "") or "", chunk_size, chunk_overlap):
        text = (heading + "\n" + body).strip() if heading else body.strip()
        if len(text) < 20:  # 跳过过短碎片（如只有标题无内容）
            continue
        chunks.append({
            "chunk_index": idx,
            "chunk_type": "section",
            "heading": heading,
            "content": text,
            "embed_text": f"{title}\n{text}",
        })
        idx += 1

    # 3) 问答分块（qa_jsonb 拆出）
    for qa in note.get("qa", []) or []:
        q = (qa.get("q") or "").strip()
        a = (qa.get("a") or "").strip()
        if not (q or a):
            continue
        text = f"问：{q}\n答：{a}"
        chunks.append({
            "chunk_index": idx,
            "chunk_type": "qa",
            "heading": "问答",
            "content": text,
            "embed_text": text,
        })
        idx += 1

    return chunks
