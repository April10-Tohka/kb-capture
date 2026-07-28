import unittest

from rag_online.generation import prompt


class TestGenerationPrompt(unittest.TestCase):
    def test_build_user_prompt_contains_question_and_context(self):
        p = prompt.build_user_prompt("K8s 怎么排障?", "[1] 来源:《X》(u1)\n正文")
        self.assertIn("K8s 怎么排障?", p)
        self.assertIn("[1] 来源:《X》(u1)", p)

    def test_system_prompt_non_empty(self):
        self.assertTrue(len(prompt.SYSTEM_PROMPT) > 50)

    def test_system_prompt_mentions_citation_rules(self):
        s = prompt.SYSTEM_PROMPT
        self.assertIn("[编号]", s)
        self.assertIn("不要编造", s)


if __name__ == "__main__":
    unittest.main()
