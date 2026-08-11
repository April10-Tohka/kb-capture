"""AI 知识整理(见 docs/temp.md §7 / §8 / §16)。

把 Extractor 产出的"清洗后 Markdown 正文 + 元信息"转换为结构化的 KnowledgeArticle:
  - title           标题(保留/校正)
  - summary         一段话摘要(这篇文章讲什么)
  - category        受控词表(唯一一个, 见 CATEGORIES)
  - tags            技术/领域关键词(3~8)
  - concepts        文章具体讲解的技术概念(比 tags 更具体)
  - knowledge_notes AI 知识整理长文(重组结构, 严禁伪装为作者原文)

设计要点:
  - KnowledgeArticle 用标准库 dataclass(与 db/models.py 约定一致), 不引入 pydantic,
    保证模块在纯 stdlib 环境下即可 import(便于单测, 见 tests/test_article.py)。
  - Gemini 调用经 langchain_google_genai, 懒导入, 且 _call_llm 可被子类覆写(测试注入)。
  - 结构化输出用 JSON schema 字典(ARTICLE_RESPONSE_SCHEMA)约束字段与 category 枚举。
"""
from __future__ import annotations

from dataclasses import dataclass
from typing import Optional

# —— Category 受控词表(见 docs/temp.md §8) ——
CATEGORIES: tuple[str, ...] = (
    "database",
    "distributed-system",
    "programming-language",
    "operating-system",
    "network",
    "system-design",
    "kubernetes",
    "cloud-native",
    "devops",
    "ai",
    "machine-learning",
    "security",
    "frontend",
    "backend",
    "software-engineering",
    "other",  # 兜底: AI 无法判断时
)
_CATEGORY_SET = frozenset(CATEGORIES)


def normalize_category(cat: Optional[str]) -> str:
    """category 必须是受控词表之一; 否则回退 other。"""
    if cat and cat in _CATEGORY_SET:
        return cat
    return "other"


def _clean_kv_list(items: Optional[list]) -> list[str]:
    """去空白、去空、去重(保序), 过滤非字符串。"""
    out: list[str] = []
    seen: set[str] = set()
    for it in items or []:
        if not isinstance(it, str):
            continue
        s = it.strip()
        if s and s not in seen:
            seen.add(s)
            out.append(s)
    return out


@dataclass
class KnowledgeArticle:
    title: str
    summary: str
    category: str
    tags: list[str]
    concepts: list[str]
    knowledge_notes: str

    @classmethod
    def from_dict(cls, d: dict) -> "KnowledgeArticle":
        """从 LLM 返回的原始 dict 构造并做受控校验/归一化。"""
        return cls(
            title=(d.get("title") or "").strip(),
            summary=(d.get("summary") or "").strip(),
            category=normalize_category(d.get("category")),
            tags=_clean_kv_list(d.get("tags")),
            concepts=_clean_kv_list(d.get("concepts")),
            knowledge_notes=(d.get("knowledge_notes") or "").strip(),
        )

    def ai_block(self, model: str) -> dict:
        """导出 metadata.json 的 ai 段(见 docs/temp.md §11)。"""
        return {
            "summary": self.summary,
            "category": self.category,
            "tags": self.tags,
            "concepts": self.concepts,
            "model": model,
        }


@dataclass
class ArticleInput:
    """Article Generator 的输入(来自 rag.article.ready 消息体)。

    content 必须是清洗后的 Markdown 正文; title/author/published_at/language 可能缺失。
    """

    url: str
    content: str
    title: Optional[str] = None
    author: Optional[str] = None
    published_at: Optional[str] = None
    language: Optional[str] = None


# —— Gemini 结构化输出 schema(传 langchain with_structured_output) ——
ARTICLE_RESPONSE_SCHEMA: dict = {
    "type": "object",
    "properties": {
        "title": {
            "type": "string",
            "description": "文章标题。保留原标题；若缺失或不佳，据内容补全。",
        },
        "summary": {
            "type": "string",
            "description": "一段话摘要，说明这篇文章讲什么。",
        },
        "category": {
            "type": "string",
            "enum": list(CATEGORIES),
            "description": "从受控词表中选唯一最贴合的类别；无法判断填 other。",
        },
        "tags": {
            "type": "array",
            "items": {"type": "string"},
            "description": "技术/领域关键词 3~8 个，kebab-case 规范小写。",
        },
        "concepts": {
            "type": "array",
            "items": {"type": "string"},
            "description": "文章具体讲解/分析的技术概念，比 tags 更具体。",
        },
        "knowledge_notes": {
            "type": "string",
            "description": (
                "AI 知识整理长文(Markdown)。让未来的你在 1~3 分钟内重新理解文章；"
                "可重组结构、提炼原理/机制/结论，但严禁把 AI 自身知识伪装成原作者内容；"
                "使用与文章正文相同的语言。"
            ),
        },
    },
    "required": ["title", "summary", "category", "tags", "concepts", "knowledge_notes"],
}


def build_article_prompt(article: ArticleInput) -> str:
    """构造发给 Gemini 的提示词(纯文本, schema 由 with_structured_output 注入)。"""
    meta = "\n".join([
        f"- 标题(title): {article.title or '(未知)'}",
        f"- 作者(author): {article.author or '(未知)'}",
        f"- 发布时间(published_at): {article.published_at or '(未知)'}",
        f"- 来源 URL: {article.url}",
        f"- 语言(language): {article.language or '(据正文自动判断)'}",
    ])
    cat_list = "\n".join(f"  - {c}" for c in CATEGORIES)
    return f"""你是一位资深技术 librarian，负责把收藏的技术文章整理成一份个人学习笔记。

# 文章元信息
{meta}

# 文章正文（清洗后的 Markdown）
{article.content}

# 你的任务
基于【文章正文】生成结构化知识整理，输出以下字段：

1. title：文章标题。保留原标题；若缺失或不佳，据内容补全。
2. summary：一段话摘要，说明"这篇文章讲什么"。
3. category：从下方受控词表选【唯一一个】最贴合的类别；无法判断填 other：
{cat_list}
4. tags：文章涉及的技术/领域关键词，3~8 个，规范小写 kebab-case（如 kafka, exactly-once），不要无意义标签（如"技术文章"）。
5. concepts：文章真正讲解/分析的技术概念（比 tags 更具体），如 idempotent-producer, transaction-coordinator。
6. knowledge_notes：AI 知识整理长文（Markdown）。目标：让未来的你在 1~3 分钟内重新理解这篇文章。
   - 可重组结构、加章节标题、提炼原理/机制/结论/关键代码作用；
   - 【严禁把 AI 自己知道的知识伪装成原作者写的内容】——这是"你对文章的理解"，不是原文；
   - 章节不必全有，按文章类型灵活组织（观点文可重"核心观点/论证"，源码分析可重"原理/执行流程/关键代码"）。

# 输出要求
- knowledge_notes 使用与【文章正文】相同的语言。
- 仅基于正文内容整理，不编造原文没有的关键数据/结论。
"""


class ArticleGenerator:
    """调用 Gemini 将 ArticleInput → KnowledgeArticle（结构化输出）。

    用法：
        gen = ArticleGenerator(api_key, model="gemini-2.5-flash")
        article = gen.generate(ArticleInput(url=..., content=...))
    """

    def __init__(self, api_key: str, model: str = "gemini-2.5-flash"):
        if not api_key:
            raise ValueError("GEMINI_API_KEY 未配置")
        self._api_key = api_key
        self._model = model

    @property
    def model(self) -> str:
        return self._model

    def generate(self, article: ArticleInput) -> KnowledgeArticle:
        prompt = build_article_prompt(article)
        raw = self._call_llm(prompt)
        # title 兜底: 模型偶发返回空标题时回退输入标题
        if not (raw.get("title") or "").strip() and article.title:
            raw["title"] = article.title
        return KnowledgeArticle.from_dict(raw)

    def _call_llm(self, prompt: str) -> dict:
        """真正调用 Gemini（结构化输出）。懒导入避免无 Gemini 依赖时无法 import 本模块。

        子类可覆写此方法注入 mock，免真实网络调用（见 tests/test_article.py）。
        """
        from langchain_google_genai import ChatGoogleGenerativeAI

        llm = ChatGoogleGenerativeAI(
            model=self._model,
            google_api_key=self._api_key,
            temperature=0.2,
        )
        structured = llm.with_structured_output(ARTICLE_RESPONSE_SCHEMA)
        result = structured.invoke(prompt)
        if isinstance(result, dict):
            return result
        # 个别实现返回 pydantic/对象时兜底
        if hasattr(result, "model_dump"):
            return result.model_dump()
        return dict(result)
