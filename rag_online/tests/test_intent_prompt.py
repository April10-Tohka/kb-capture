import unittest

from rag_online.intent import prompt


class TestIntentPrompt(unittest.TestCase):
    def test_build_intent_prompt_contains_question(self):
        p = prompt.build_intent_prompt("K8s 怎么排障?")
        self.assertIn("K8s 怎么排障?", p)

    def test_system_prompt_non_empty(self):
        self.assertTrue(len(prompt.SYSTEM_PROMPT) > 100)

    def test_system_prompt_mentions_intent_types(self):
        s = prompt.SYSTEM_PROMPT
        for intent in ("retrieval_qa", "chitchat", "clarification_needed", "out_of_scope"):
            self.assertIn(intent, s)

    def test_system_prompt_mentions_filters_fields(self):
        # prompt 应列出已知 payload 字段, 防止模型编造
        s = prompt.SYSTEM_PROMPT
        self.assertIn("lang", s)
        self.assertIn("published_after", s)


if __name__ == "__main__":
    unittest.main()
