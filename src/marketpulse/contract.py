"""Canonical event checks shared by producer adapters."""

from datetime import datetime
from typing import Any, Dict


def normalize_event(event: Dict[str, Any]) -> Dict[str, Any]:
    """Normalize a tick event and reject invalid required fields."""
    if not isinstance(event, dict):
        raise ValueError("event must be a JSON object")

    event_id = str(event.get("event_id", "")).strip()
    symbol = str(event.get("symbol", "")).strip().upper()
    source = str(event.get("source", "")).strip()
    if not event_id:
        raise ValueError("event_id is required")
    if not symbol or not symbol.replace(".", "").replace("-", "").isalnum():
        raise ValueError("symbol must contain only letters, digits, dot, or hyphen")
    if not source:
        raise ValueError("source is required")

    try:
        price = float(event["price"])
    except (KeyError, TypeError, ValueError):
        raise ValueError("price must be numeric") from None
    if price <= 0:
        raise ValueError("price must be greater than zero")

    try:
        volume = int(event["volume"])
        if isinstance(event["volume"], bool) or float(event["volume"]) != volume:
            raise ValueError
    except (KeyError, TypeError, ValueError, OverflowError):
        raise ValueError("volume must be a non-negative integer") from None
    if volume < 0:
        raise ValueError("volume must be a non-negative integer")

    timestamp = str(event.get("event_ts", "")).strip()
    try:
        parsed = datetime.fromisoformat(timestamp.replace("Z", "+00:00"))
        if parsed.tzinfo is None:
            raise ValueError
    except (ValueError, TypeError):
        raise ValueError("event_ts must be an ISO-8601 timestamp with timezone") from None

    result: Dict[str, Any] = {
        "event_id": event_id,
        "symbol": symbol,
        "event_ts": parsed.isoformat(),
        "price": price,
        "volume": volume,
        "source": source,
    }
    if event.get("sentiment_score") is not None:
        try:
            score = float(event["sentiment_score"])
        except (ValueError, TypeError):
            raise ValueError("sentiment_score must be numeric") from None
        if not -1 <= score <= 1:
            raise ValueError("sentiment_score must be between -1 and 1")
        result["sentiment_score"] = score
    if event.get("sentiment_label") is not None:
        result["sentiment_label"] = str(event["sentiment_label"])
    return result
