import os
import sys
import unittest

sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "Class_Airflow", "dags"))

from slickdeals_tags import (
    batch_items,
    coverage_ok,
    deal_text,
    failure_rate_exceeded,
    load_deals,
    normalize_tags,
    parse_tag_text,
    select_deals_to_tag,
    tag_deals,
    tagged_titles,
)


class FakeResponses:
    def __init__(self, script):
        self.script = list(script)
        self.calls = []

    def create(self, **kwargs):
        self.calls.append(kwargs)
        item = self.script.pop(0)
        if isinstance(item, Exception):
            raise item
        return type("Response", (), {"output_text": item})()


class FakeClient:
    def __init__(self, script):
        self.responses = FakeResponses(script)


class TagParsingTests(unittest.TestCase):
    def test_normalize_lowercases_dedupes_and_caps(self):
        tags = normalize_tags([" Shoes ", "shoes", "Running", "running", "Sale", "Gift", "Extra"])
        self.assertEqual(tags, ["shoes", "running", "sale", "gift", "extra"])

    def test_parse_commas_and_newlines(self):
        self.assertEqual(parse_tag_text("Kitchen, Home\nkitchen,  Decor "), ["kitchen", "home", "decor"])

    def test_empty_model_text(self):
        self.assertEqual(parse_tag_text("  \n"), [])
        self.assertEqual(parse_tag_text(None), [])


class SelectionTests(unittest.TestCase):
    def test_skips_empty_text_cached_titles_and_caps(self):
        deals = [
            {"title": "Cached blender", "editors_note": "quiet motor"},
            {"title": "No copy", "editors_note": "  "},
            {"title": "First", "description": "steel pan"},
            {"title": "First", "editors_note": "duplicate title"},
            {"title": "Second", "editors_note": "cotton sheets"},
            {"title": "Third", "editors_note": "led bulb"},
        ]
        chosen = select_deals_to_tag(deals, ["Cached blender"], 2)
        self.assertEqual([deal["title"] for deal in chosen], ["First", "Second"])

    def test_description_is_used_when_editors_note_is_empty(self):
        self.assertEqual(deal_text({"editors_note": "", "description": "wool coat"}), "wool coat")

    def test_batches(self):
        self.assertEqual(batch_items([1, 2, 3, 4, 5], 2), [[1, 2], [3, 4], [5]])


class FailureRateTests(unittest.TestCase):
    def test_threshold_is_exclusive(self):
        self.assertFalse(failure_rate_exceeded(2, 10, 0.2))
        self.assertTrue(failure_rate_exceeded(3, 10, 0.2))
        self.assertFalse(failure_rate_exceeded(0, 0, 0.2))

    def test_coverage(self):
        self.assertTrue(coverage_ok(8, 10, 0.8))
        self.assertFalse(coverage_ok(7, 10, 0.8))
        self.assertTrue(coverage_ok(0, 0, 0.8))


class TaggingTests(unittest.TestCase):
    def test_retries_then_normalizes_and_records_failures(self):
        client = FakeClient(
            [
                TimeoutError("slow"),
                TimeoutError("slow"),
                "Shoes, Running, shoes",
                RuntimeError("down"),
                RuntimeError("down"),
                RuntimeError("down"),
            ]
        )
        deals = [
            {"title": "Sneakers", "editors_note": "road shoes", "date": "20241004"},
            {"title": "Lamp", "description": "brass lamp", "date": 20241004},
        ]
        rows, failed, attempted = tag_deals(
            deals,
            client,
            "gpt-5-nano",
            batch_size=2,
            concurrency=1,
            retries=3,
            backoff_seconds=0,
            batch_date="2024-10-04",
            batch_hour=3,
        )
        self.assertEqual(attempted, 2)
        self.assertEqual(failed, 1)
        by_title = {}
        for row in rows:
            by_title.setdefault(row["title"], []).append(row["tag"])
        self.assertEqual(sorted(tag for tag in by_title["Sneakers"] if tag), ["running", "shoes"])
        self.assertEqual(by_title["Lamp"], [None])
        self.assertEqual(rows[0]["batch_date"], "2024-10-04")
        self.assertEqual(rows[0]["batch_hour"], 3)
        self.assertEqual(tagged_titles(rows), {"Sneakers"})
        self.assertTrue(all(call["model"] == "gpt-5-nano" for call in client.responses.calls))
        self.assertEqual(len(client.responses.calls), 6)

    def test_load_deals_accepts_array_and_json_lines(self):
        self.assertEqual(load_deals('[{"title": "A"}]'), [{"title": "A"}])
        self.assertEqual(
            load_deals('{"title": "A"}\n{"title": "B"}\n'),
            [{"title": "A"}, {"title": "B"}],
        )


if __name__ == "__main__":
    unittest.main()
