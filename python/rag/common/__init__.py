"""RAG 公共 LangChain 工具（offline 与 online 共用，避免各写一套裸 google-genai）。

只放三样被反复使用的「公共原语」：
- embeddings : GoogleGenerativeAIEmbeddings（稠密，doc/query 两路 task_type）
- llm        : ChatGoogleGenerativeAI（Gemini 笔记生成）
- text_splitters : langchain_text_splitters（分块）

offline 直接 import 本包；online 后续可迁移到本包（契约对齐点）。
"""
