"""Phase 8 检索 HTTP 服务（FastAPI）。

对外暴露检索能力，供 CLI、前端或 Go 侧调用：
  POST /retrieve  {query, top_k?, chunk_types?}  -> {hits:[...]}
  POST /ask       {query, top_k?}                -> {answer, citations:[...]}
  GET  /health                                    -> {ok:true}

运行：python api/server.py  （监听 RAG_API_PORT，默认 8000）
       或生产用：uvicorn api.server:app --host 0.0.0.0 --port 8000
"""
import sys
from pathlib import Path

# 让脚本在任意 cwd 都能 import common / rag / worker
sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from fastapi import FastAPI
from pydantic import BaseModel

from common.config import RAG_API_PORT
from rag.retrieve import ask, retrieve

app = FastAPI(title="kb-capture RAG 检索服务", version="0.1")


class Query(BaseModel):
    query: str
    top_k: int = 5
    chunk_types: list | None = None


@app.post("/retrieve")
def api_retrieve(q: Query):
    return {"hits": retrieve(q.query, q.top_k, q.chunk_types)}


@app.post("/ask")
def api_ask(q: Query):
    return ask(q.query, q.top_k)


@app.get("/health")
def health():
    return {"ok": True}


if __name__ == "__main__":
    import uvicorn

    uvicorn.run(app, host="0.0.0.0", port=RAG_API_PORT)
