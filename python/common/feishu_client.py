"""飞书发消息助手（Phase 8 命令路由回应用）。

复用 Phase 6 d_push_feishu 的 client 构造方式（含国际版 .domain(lark.LARK_DOMAIN) 修正），
封装 send_text(chat_id, text) 向某个会话回发文本。

设计：Go 仍独占飞书 WS 收事件；Python 只"发"，不"收"。命令消息由 Go 转发到
Kafka(feishu.commands)，Python 消费后调本模块把答案发回同一 chat_id。
"""
import json

import lark_oapi as lark
from lark_oapi.api.im.v1 import CreateMessageRequest, CreateMessageRequestBody

from common.config import LARK_APP_ID, LARK_APP_SECRET, FEISHU_TIMEOUT_MS

_lark_client = None


def get_lark_client():
    """懒加载飞书 OpenAPI client（与 d_push_feishu 一致，国际版 domain）。"""
    global _lark_client
    if _lark_client is None:
        if not (LARK_APP_ID and LARK_APP_SECRET):
            raise RuntimeError("LARK_APP_ID / LARK_APP_SECRET 未配置，无法发飞书消息。")
        _lark_client = (
            lark.Client.builder()
            .app_id(LARK_APP_ID)
            .app_secret(LARK_APP_SECRET)
            .domain(lark.LARK_DOMAIN)
            .timeout(FEISHU_TIMEOUT_MS)
            .build()
        )
    return _lark_client


def send_text(chat_id: str, text: str) -> str | None:
    """向 chat_id 发送一条文本消息（receive_id_type=chat_id，对群聊/单聊通用）。

    返回消息 id；失败抛异常由调用方兜底（不影响已完成的检索）。
    """
    client = get_lark_client()
    content = json.dumps({"text": text}, ensure_ascii=False)
    req = (
        CreateMessageRequest.builder()
        .receive_id_type("chat_id")
        .request_body(
            CreateMessageRequestBody.builder()
            .receive_id(chat_id)
            .msg_type("text")
            .content(content)
            .build()
        )
        .build()
    )
    resp = client.im.v1.message.create(req)
    if not resp.success():
        raise RuntimeError(f"飞书发消息失败: code={resp.code}, msg={resp.msg}")
    data = resp.data
    msg_id = getattr(data, "message_id", None) or getattr(data, "id", None)
    return msg_id
