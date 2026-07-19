"""Stage D — 推飞书知识库（主存储的派生输出）。

移植自 main.py 的 save_to_lark_wiki 及其依赖（_strip_frontmatter /
_convert_markdown_to_blocks / _create_wiki_doc / _insert_descendants），
官方三步流程：建节点(docx) → convert 转块 → 创建嵌套块写入。

注意点（相对 main.py 的修正）：
- 你的飞书 App 是国际版（Go relay 连 open.larksuite.com），故 API client 显式
  .domain(lark.LARK_DOMAIN)，否则默认走中国版 open.feishu.cn 会拿不到 token。
- lark client 懒加载：未配 APP_ID/SECRET 时调用才报错，不阻塞模块导入。
- 未配 LARK_WIKI_SPACE_ID → push_to_feishu 返回 None（调用方跳过，不报错）。

幂等：本阶段在 notes 落库之后运行；process.py 重投时若 notes 已存在会幂等跳过，
故不会重复建飞书文档。feishu_url 与 sync_feishu_status 由调用方写回 notes。
"""
import datetime

import lark_oapi as lark
from lark_oapi.api.docx.v1 import (
    ConvertDocumentRequest,
    ConvertDocumentRequestBody,
    CreateDocumentBlockDescendantRequest,
    CreateDocumentBlockDescendantRequestBody,
)
from lark_oapi.api.wiki.v2 import CreateSpaceNodeRequest
from lark_oapi.api.wiki.v2.model.node import Node

from common.config import (
    LARK_APP_ID,
    LARK_APP_SECRET,
    LARK_WIKI_SPACE_ID,
    LARK_WIKI_PARENT_NODE_TOKEN,
    FEISHU_TIMEOUT_MS,
)

_lark_client = None


def _get_client():
    """懒加载飞书 OpenAPI client（避免无凭据时导入即崩）。"""
    global _lark_client
    if _lark_client is None:
        if not (LARK_APP_ID and LARK_APP_SECRET):
            raise RuntimeError("LARK_APP_ID / LARK_APP_SECRET 未配置，无法推飞书知识库。")
        # 国际版 domain 必须与 Go relay(open.larksuite.com) 一致
        _lark_client = (
            lark.Client.builder()
            .app_id(LARK_APP_ID)
            .app_secret(LARK_APP_SECRET)
            .domain(lark.LARK_DOMAIN)
            .timeout(FEISHU_TIMEOUT_MS)
            .build()
        )
    return _lark_client


def _strip_frontmatter(md: str) -> str:
    """去掉 Obsidian 的 YAML frontmatter（飞书文档没有对应物）。"""
    if md.startswith("---"):
        parts = md.split("---", 2)
        if len(parts) >= 3:
            return parts[2].lstrip("\n")
    return md


def _convert_markdown_to_blocks(markdown: str):
    """调用官方 convert 接口，把 Markdown 转成飞书 docx 块。

    返回 (blocks, first_level_block_ids)：
      - blocks: 全部块（含顶层与嵌套子块），作为 descendant 接口的 descendants
      - first_level_block_ids: 顶层块 id 列表，作为 descendant 接口的 children_id
    """
    client = _get_client()
    req = (
        ConvertDocumentRequest.builder()
        .request_body(
            ConvertDocumentRequestBody.builder()
            .content_type("markdown")
            .content(markdown)
            .build()
        )
        .build()
    )
    resp = client.docx.v1.document.convert(req)
    if not resp.success():
        raise RuntimeError(f"Markdown 转换失败: code={resp.code}, msg={resp.msg}")

    blocks = resp.data.blocks or []
    first_level_ids = resp.data.first_level_block_ids or []

    # ⚠️ 官方要求：插入前必须去掉表格块的只读字段 merge_info，否则会报错
    for b in blocks:
        table = getattr(b, "table", None)
        prop = getattr(table, "property", None) if table else None
        if prop is not None and getattr(prop, "merge_info", None) is not None:
            prop.merge_info = None

    return blocks, first_level_ids


def _create_wiki_doc(title: str):
    """在飞书知识库创建一篇 docx 文档，返回 (document_id, url)。"""
    client = _get_client()
    node_builder = (
        Node.builder()
        .obj_type("docx")  # 文档类型（必填）：docx / sheet / mindnote / bitable ...
        .node_type("origin")  # 节点类型（必填）：origin=实体节点；shortcut=快捷方式
        .title(title)
    )
    # 父节点为空则挂到知识库根目录；填了才设置，避免传空串触发字段校验
    if LARK_WIKI_PARENT_NODE_TOKEN:
        node_builder = node_builder.parent_node_token(LARK_WIKI_PARENT_NODE_TOKEN)

    req = (
        CreateSpaceNodeRequest.builder()
        .space_id(LARK_WIKI_SPACE_ID)
        .request_body(node_builder.build())
        .build()
    )
    resp = client.wiki.v2.space_node.create(req)
    if not resp.success():
        raise RuntimeError(f"创建知识库节点失败: code={resp.code}, msg={resp.msg}")
    data = resp.data
    node = getattr(data, "node", None) or data
    # ⚠️ 关键：写块接口要的是底层 docx 文档的 document_id，即 obj_token（形如 doxxx...）；
    #   node_token 是知识库节点 token（形如 N/Txxx...），命名空间不同，不能用来写块。
    doc_id = getattr(node, "obj_token", None) or getattr(node, "node_token", None)
    url = getattr(node, "url", "")
    if not doc_id:
        raise RuntimeError("未能获取文档 document_id（obj_token）")
    return doc_id, url


def _insert_descendants(document_id: str, blocks: list, first_level_ids: list):
    """用「创建嵌套块」接口把 convert 产出的块树写入文档根节点。

    document_id 与 block_id 均为文档根（= obj_token）；children_id 为顶层块 id，
    descendants 为对应子树的全部块。单次最多 1000 个块，按顶层块贪心分批。
    """
    client = _get_client()
    if not first_level_ids:
        return

    id2block = {b.block_id: b for b in blocks}

    def subtree(root_id: str) -> list:
        """收集某个顶层块及其所有后代块对象（先序）。"""
        out, stack = [], [root_id]
        while stack:
            cur = stack.pop()
            b = id2block.get(cur)
            if b is None:
                continue
            out.append(b)
            for ch in reversed(b.children or []):
                stack.append(ch)
        return out

    MAX_PER_CALL = 1000
    index = 0
    batch_ids, batch_desc = [], []

    def flush():
        nonlocal index, batch_ids, batch_desc
        if not batch_ids:
            return
        req = (
            CreateDocumentBlockDescendantRequest.builder()
            .document_id(document_id)
            .block_id(document_id)  # 文档根：block_id == document_id
            .document_revision_id(-1)
            .request_body(
                CreateDocumentBlockDescendantRequestBody.builder()
                .children_id(batch_ids)
                .index(index)
                .descendants(batch_desc)
                .build()
            )
            .build()
        )
        resp = client.docx.v1.document_block_descendant.create(req)
        if not resp.success():
            raise RuntimeError(f"写入文档块失败: code={resp.code}, msg={resp.msg}")
        index += len(batch_ids)
        batch_ids, batch_desc = [], []

    for tid in first_level_ids:
        st = subtree(tid)
        if batch_ids and len(batch_desc) + len(st) > MAX_PER_CALL:
            flush()
        batch_ids.append(tid)
        batch_desc.extend(st)
    flush()


def push_to_feishu(title: str, markdown: str) -> str | None:
    """把笔记 Markdown 推到飞书知识库，返回文档 URL；未配置则返 None。"""
    if not LARK_WIKI_SPACE_ID or LARK_WIKI_SPACE_ID.startswith("在此填写"):
        print("⚠️ 未配置 LARK_WIKI_SPACE_ID，跳过飞书知识库写入。")
        return None

    safe_title = (title or "").strip() or \
        f"未命名笔记_{datetime.datetime.now().strftime('%Y%m%d%H%M%S')}"
    # 1) 建节点（同时创建 docx 文档），拿到 document_id(obj_token)
    doc_id, url = _create_wiki_doc(safe_title)
    # 2) 官方 convert 接口把 Markdown 转成块（剥离 frontmatter，服务端处理富文本）
    blocks, first_level_ids = _convert_markdown_to_blocks(_strip_frontmatter(markdown))
    # 3) 把块树写入文档根
    _insert_descendants(doc_id, blocks, first_level_ids)
    print(f"✅ 飞书知识库文档已创建: {url or doc_id}")
    return url or doc_id
