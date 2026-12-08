import unittest
from datetime import datetime, timezone

from marketpulse.contract import normalize_event


class ContractTests(unittest.TestCase):
    def setUp(self):
        self.event = {
            "event_id": "evt-1", "symbol": "msft",
            "event_ts": datetime.now(timezone.utc).isoformat(),
            "price": 12.5, "volume": 10, "source": "test",
        }

    def test_normalizes_symbol_and_accepts_valid_event(self):
        result = normalize_event(self.event)
        self.assertEqual(result["symbol"], "MSFT")
        self.assertEqual(result["volume"], 10)

    def test_rejects_non_positive_price(self):
        self.event["price"] = 0
        with self.assertRaisesRegex(ValueError, "price"):
            normalize_event(self.event)

    def test_rejects_negative_volume(self):
        self.event["volume"] = -1
        with self.assertRaisesRegex(ValueError, "volume"):
            normalize_event(self.event)

    def test_rejects_naive_timestamp(self):
        self.event["event_ts"] = "2026-12-08T10:00:00"
        with self.assertRaisesRegex(ValueError, "event_ts"):
            normalize_event(self.event)

    def test_rejects_out_of_range_sentiment(self):
        self.event["sentiment_score"] = 2
        with self.assertRaisesRegex(ValueError, "sentiment_score"):
            normalize_event(self.event)


if __name__ == "__main__":
    unittest.main()
