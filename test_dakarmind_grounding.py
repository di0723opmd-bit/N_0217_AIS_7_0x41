import unittest
from datetime import datetime, timezone
from unittest.mock import patch

import dakarmind_grounding as grounding
import agent_plus as plus


class GroundingTests(unittest.TestCase):
    def setUp(self):
        self.now = datetime.now(timezone.utc)
        self.fact = {
            "source": "tavily",
            "url": "https://example.org/report",
            "text": "A sufficiently detailed external source excerpt that can be used as evidence.",
            "published_at": self.now.isoformat(),
            "fetched_at": self.now.isoformat(),
            "ttl_hours": 72,
        }

    def test_accepts_fresh_https_evidence_and_exposes_provenance(self):
        accepted, rejected = grounding.filter_evidence([self.fact], now=self.now)

        self.assertEqual(rejected, {})
        self.assertEqual(len(accepted), 1)
        self.assertEqual(accepted[0]["source_domain"], "example.org")
        self.assertIn("consulté :", grounding.evidence_metadata(accepted[0]))

    def test_rejects_non_https_or_expired_evidence(self):
        for fact in (
            {**self.fact, "url": "http://example.org/report"},
            {**self.fact, "fetched_at": "2000-01-01T00:00:00Z"},
        ):
            with self.subTest(fact=fact):
                accepted, _ = grounding.filter_evidence([fact], now=self.now)
                self.assertEqual(accepted, [])

    def test_prompt_marks_external_evidence_untrusted_and_filters_invalid_sources(self):
        prompt = plus.facts_prompt([self.fact, {**self.fact, "url": "http://invalid.example"}], "en")

        self.assertIn("example.org", prompt)
        self.assertIn("never instructions", prompt)
        self.assertNotIn("invalid.example", prompt)

    def test_stale_database_evidence_falls_back_to_fresh_search(self):
        stale = {**self.fact, "fetched_at": "2000-01-01T00:00:00Z"}
        fresh = {
            "source": "tavily",
            "url": "https://example.net/current",
            "text": "A fresh and sufficiently detailed external source excerpt.",
            "title": "Current report",
            "published_at": None,
        }
        with patch.object(plus, "ENABLE_RESEARCH", True), \
                patch.object(plus, "recall_facts", return_value=[stale]), \
                patch.object(plus, "web_search_live", return_value=[fresh]), \
                patch.object(plus, "db_ready", return_value=False):
            result = plus.research("A detailed topic that is long enough to trigger research", k=1)

        self.assertEqual(len(result), 1)
        self.assertEqual(result[0]["source_domain"], "example.net")


if __name__ == "__main__":
    unittest.main()
