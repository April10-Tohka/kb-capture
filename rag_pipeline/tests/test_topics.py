import unittest

from rag_pipeline.kafka_io import topics


class TestTopics(unittest.TestCase):
    def test_constants(self):
        self.assertEqual(topics.RAG_URL_INGEST, "rag.url.ingest")
        self.assertEqual(topics.RAG_CONTENT_FETCHED, "rag.content.fetched")
        self.assertEqual(topics.RAG_ARTICLE_READY, "rag.article.ready")
        self.assertEqual(topics.RAG_ARTICLE_FAILED, "rag.article.failed")
        self.assertEqual(topics.RAG_CHUNK_READY, "rag.chunk.ready")
        self.assertEqual(topics.RAG_URL_COMPLETED, "rag.url.completed")

    def test_failed_topic_mapping(self):
        self.assertEqual(topics.FAILED_TOPIC_OF[topics.RAG_URL_INGEST], topics.RAG_FETCH_FAILED)
        self.assertEqual(topics.FAILED_TOPIC_OF[topics.RAG_CONTENT_FETCHED], topics.RAG_EXTRACT_FAILED)
        self.assertEqual(topics.FAILED_TOPIC_OF[topics.RAG_ARTICLE_READY], topics.RAG_ARTICLE_FAILED)
        self.assertEqual(topics.FAILED_TOPIC_OF[topics.RAG_CHUNK_READY], topics.RAG_EMBED_FAILED)

    def test_origin_topic_roundtrip(self):
        for origin, failed in topics.FAILED_TOPIC_OF.items():
            self.assertEqual(topics.ORIGIN_TOPIC_OF[failed], origin)

    def test_all_failed_topics(self):
        self.assertEqual(set(topics.ALL_FAILED_TOPICS),
                         {topics.RAG_FETCH_FAILED, topics.RAG_EXTRACT_FAILED,
                          topics.RAG_ARTICLE_FAILED, topics.RAG_EMBED_FAILED})


if __name__ == "__main__":
    unittest.main()
