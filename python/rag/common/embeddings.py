"""稠密向量封装（LangChain GoogleGenerativeAIEmbeddings）。

离线入库用 RETRIEVAL_DOCUMENT，在线查询用 RETRIEVAL_QUERY，两者向量空间对齐
（召回质量关键）。offline 与 online 都从本模块取，避免各写一套裸 google-genai。

注意：与原 f_rag._embed / rag.embed 逻辑一致，但改用 LangChain 公共类。
"""
from common.config import GEMINI_API_KEY, EMBEDDING_MODEL, EMBEDDING_DIM

_BASE = dict(
    model=EMBEDDING_MODEL,
    google_api_key=GEMINI_API_KEY,
    output_dimensionality=EMBEDDING_DIM,
)


def doc_embedder():
    """入库用稠密向量（RETRIEVAL_DOCUMENT）。"""
    from langchain_google_genai import GoogleGenerativeAIEmbeddings

    if not GEMINI_API_KEY:
        raise RuntimeError("GEMINI_API_KEY 未配置，无法生成 embedding。")
    return GoogleGenerativeAIEmbeddings(task_type="retrieval_document", **_BASE)


def query_embedder():
    """查询用稠密向量（RETRIEVAL_QUERY），与入库向量空间对齐。"""
    from langchain_google_genai import GoogleGenerativeAIEmbeddings

    if not GEMINI_API_KEY:
        raise RuntimeError("GEMINI_API_KEY 未配置，无法生成 embedding。")
    return GoogleGenerativeAIEmbeddings(task_type="retrieval_query", **_BASE)


def embed_documents(texts: list) -> list:
    """批量文档向量化，返回 [vector(float list), ...]。空列表直接返 []。"""
    if not texts:
        return []
    return doc_embedder().embed_documents(texts)
