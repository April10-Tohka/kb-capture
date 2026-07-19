"""共享 embedding 封装（Phase 7 文档向量化 + Phase 8 查询向量化共用）。

与 worker/stages/f_rag.py 的 _embed 逻辑一致，但独立成模块，避免检索服务导入
f_rag（f_rag 依赖完整笔记流水线，检索场景只需 embedding）。
"""
from common.config import GEMINI_API_KEY, EMBEDDING_MODEL, EMBEDDING_DIM, GEMINI_TIMEOUT

_client = None


def _gemini():
    global _client
    if _client is None:
        if not GEMINI_API_KEY:
            raise RuntimeError("GEMINI_API_KEY 未配置，无法生成 embedding。")
        from google import genai
        from google.genai import types

        _client = genai.Client(
            api_key=GEMINI_API_KEY, http_options=types.HttpOptions(timeout=GEMINI_TIMEOUT)
        )
    return _client


def embed(texts: list, task_type: str = "RETRIEVAL_DOCUMENT") -> list:
    """批量 embedding，返回 [vector(float list), ...]。

    task_type: RETRIEVAL_DOCUMENT(入库) | RETRIEVAL_QUERY(查询)。
    两者用不同 task_type 能让 Gemini 在向量空间里把"查询"和"文档"对齐，
    比两边都用 DOCUMENT 召回质量更高。
    """
    if not texts:
        return []
    client = _gemini()
    from google.genai import types

    resp = client.models.embed_content(
        model=EMBEDDING_MODEL,
        contents=texts,
        config=types.EmbedContentConfig(
            task_type=task_type,
            output_dimensionality=EMBEDDING_DIM,
        ),
    )
    return [e.values for e in resp.embeddings]
