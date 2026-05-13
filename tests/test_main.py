from __future__ import annotations

import math

from deribit_vol_feed.config import Settings
from deribit_vol_feed.main import VolTopicBuilder, _build_vol_rows_vectorized


def _settings() -> Settings:
    return Settings(vol_depth=5)


def _books() -> dict[str, dict]:
    return {
        "BTC:2026-05-15:BTC-15MAY26-65000-C": {
            "ccy": "BTC",
            "expiry": "2026-05-15",
            "expiry_ts": 1_778_832_000_000,
            "instrument": "BTC-15MAY26-65000-C",
            "strike": 65_000,
            "option_type": "C",
            "bids": [[0.176, 2.0]],
            "asks": [[0.177, 3.0]],
        },
        "BTC:2026-05-15:BTC-15MAY26-65000-P": {
            "ccy": "BTC",
            "expiry": "2026-05-15",
            "expiry_ts": 1_778_832_000_000,
            "instrument": "BTC-15MAY26-65000-P",
            "strike": 65_000,
            "option_type": "P",
            "bids": [[0.0006, 1.5]],
            "asks": [[0.0008, 2.5]],
        },
        "BTC:2026-05-22:BTC-22MAY26-70000-C": {
            "ccy": "BTC",
            "expiry": "2026-05-22",
            "expiry_ts": 1_779_436_800_000,
            "instrument": "BTC-22MAY26-70000-C",
            "strike": 70_000,
            "option_type": "C",
            "bids": [[0.124, 1.0]],
            "asks": [[0.126, 1.5]],
        },
        "BTC:2026-05-22:BTC-22MAY26-70000-P": {
            "ccy": "BTC",
            "expiry": "2026-05-22",
            "expiry_ts": 1_779_436_800_000,
            "instrument": "BTC-22MAY26-70000-P",
            "strike": 70_000,
            "option_type": "P",
            "bids": [[0.008, 1.0]],
            "asks": [[0.0085, 1.5]],
        },
    }


def _references(mark_15: float = 78_749.56) -> dict[str, dict]:
    return {
        "BTC:SPOT": {
            "kind": "spot",
            "ccy": "BTC",
            "expiry": "SPOT",
            "reference_price": 78_721.93,
            "spot_index_price": 78_721.93,
        },
        "BTC:2026-05-15": {
            "kind": "future",
            "ccy": "BTC",
            "expiry": "2026-05-15",
            "expiry_ts": 1_778_832_000_000,
            "instrument": "BTC-15MAY26",
            "reference_price": mark_15,
            "underlying_price": 78_725.80,
        },
        "BTC:2026-05-22": {
            "kind": "future",
            "ccy": "BTC",
            "expiry": "2026-05-22",
            "expiry_ts": 1_779_436_800_000,
            "instrument": "BTC-22MAY26",
            "reference_price": 79_500.0,
            "underlying_price": 79_410.0,
        },
    }


def test_vol_topic_builder_emits_snapshot_state_and_delta() -> None:
    builder = VolTopicBuilder(_settings())

    records = builder.build_records(_books(), _references(), now_ms=1_777_000_000_000)

    assert len(records) == 2
    by_key = {key: (state, delta) for key, state, delta in records}
    assert set(by_key) == {"BTC:2026-05-15:65000", "BTC:2026-05-22:70000"}
    state, delta = by_key["BTC:2026-05-15:65000"]
    assert state is not None
    assert state["exchange"] == "deribit"
    assert delta["exchange"] == "deribit"
    assert state["forward"] == 78_749.56
    assert state["vol_reference_price"] == 78_749.56
    assert state["index_spot_price"] == 78_721.93
    assert state["future_underlying_price"] == 78_725.80
    assert state["smile_atm"] == 78_749.56
    assert state["log_mny"] == math.log(65_000 / 78_749.56)
    assert state["best_bid_vol"] is not None
    assert state["best_ask_vol"] is not None
    assert len(state["bids"]) >= 1
    assert len(state["asks"]) >= 1
    assert delta["event_type"] == "snapshot"
    assert delta["best_bid_vol_changed"] is True
    assert delta["bids"]["upserts"] == state["bids"]
    assert delta["asks"]["upserts"] == state["asks"]


def test_vol_topic_builder_emits_change_delta_when_reference_moves() -> None:
    builder = VolTopicBuilder(_settings())
    builder.build_records(_books(), _references(), now_ms=1_777_000_000_000)

    records = builder.build_records(
        _books(),
        _references(mark_15=78_900.0),
        now_ms=1_777_000_001_000,
        dirty_groups={("BTC", "2026-05-15", 1_778_832_000_000)},
    )

    by_key = {key: (state, delta) for key, state, delta in records}
    assert set(by_key) == {"BTC:2026-05-15:65000"}
    state, delta = by_key["BTC:2026-05-15:65000"]
    assert state is not None
    assert state["forward"] == 78_900.0
    assert state["vol_reference_price"] == 78_900.0
    assert delta["event_type"] == "change"
    assert delta["forward_changed"] is True
    assert delta["bids"]["upserts"]
    assert delta["asks"]["upserts"]


def test_vectorized_builder_returns_five_deep_vol_ladder() -> None:
    rows = _build_vol_rows_vectorized(
        _books(),
        ccy="BTC",
        expiry="2026-05-15",
        expiry_ts=1_778_832_000_000,
        forward=78_749.56,
        depth=5,
        fee_rate=0.03,
        fee_cap=12.5,
        now_ms=1_777_000_000_000,
    )

    assert len(rows) == 1
    row = rows[0]
    assert row["strike"] == 65_000
    assert row["bids"]
    assert row["asks"]
    assert row["bids"][0]["price"] > 0
    assert row["asks"][0]["price"] > 0


def test_vol_topic_builder_filters_to_configured_currency_shard() -> None:
    books = _books()
    books.update(
        {
            "ETH:2026-05-15:ETH-15MAY26-3500-C": {
                "ccy": "ETH",
                "expiry": "2026-05-15",
                "expiry_ts": 1_778_832_000_000,
                "instrument": "ETH-15MAY26-3500-C",
                "strike": 3_500,
                "option_type": "C",
                "bids": [[0.12, 4.0]],
                "asks": [[0.13, 5.0]],
            }
        }
    )
    references = _references()
    references["ETH:SPOT"] = {
        "kind": "spot",
        "ccy": "ETH",
        "expiry": "SPOT",
        "reference_price": 3_800.0,
    }
    references["ETH:2026-05-15"] = {
        "kind": "future",
        "ccy": "ETH",
        "expiry": "2026-05-15",
        "expiry_ts": 1_778_832_000_000,
        "reference_price": 3_810.0,
    }
    builder = VolTopicBuilder(Settings(vol_depth=5, vol_exchange="deribit", vol_ccy="ETH"))

    records = builder.build_records(books, references, now_ms=1_777_000_000_000)

    assert [key for key, _, _ in records] == ["ETH:2026-05-15:3500"]
    state = records[0][1]
    assert state is not None
    assert state["exchange"] == "deribit"
    assert state["ccy"] == "ETH"
