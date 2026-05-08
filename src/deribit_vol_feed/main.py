from __future__ import annotations

import asyncio
import contextlib
import datetime
import logging
import math
import sys
import time
import uuid
from collections.abc import Awaitable, Iterable
from pathlib import Path
from typing import Any

from aiokafka import AIOKafkaConsumer, AIOKafkaProducer, TopicPartition
import fast_vollib

if __package__ in {None, ""}:
    sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from deribit_vol_feed.config import Settings, load_settings
from deribit_vol_feed.serde import json_dumps, json_loads, utf8
from deribit_vol_feed.topics import ensure_topics

LOGGER = logging.getLogger(__name__)
VolGroup = tuple[str, str, int]
SECONDS_PER_DAY = 86_400.0
COLLECT_MARKET_DATA_DAYCOUNT = 365.0


def _float_or_none(value: Any) -> float | None:
    try:
        if value is None:
            return None
        return float(value)
    except (TypeError, ValueError):
        return None


def _int_or_none(value: Any) -> int | None:
    try:
        if value is None:
            return None
        return int(value)
    except (TypeError, ValueError):
        return None


def collect_market_data_time_to_expiration(expiry_ts: int, valuation_ms: int | None = None) -> float:
    expiry_datetime = datetime.datetime.fromtimestamp(expiry_ts / 1000.0)
    if valuation_ms is None:
        now_datetime = datetime.datetime.utcnow()
    else:
        now_datetime = datetime.datetime.fromtimestamp(valuation_ms / 1000.0, datetime.UTC).replace(tzinfo=None)
    seconds_remaining = (expiry_datetime - now_datetime).total_seconds()
    days_remaining = seconds_remaining / SECONDS_PER_DAY
    return days_remaining / COLLECT_MARKET_DATA_DAYCOUNT


def brokerage(order_price: float, fee_rate: float, fee_cap: float) -> float:
    return min(fee_rate / 100.0, order_price * fee_cap / 100.0)


def adjusted_price(order_price: float, side: str, fee_rate: float, fee_cap: float) -> float:
    fee = brokerage(order_price, fee_rate, fee_cap)
    if side == "bid":
        return order_price - fee
    return order_price + fee


def uncross_vol_levels(bids: list[dict[str, Any]], asks: list[dict[str, Any]]) -> tuple[list[dict[str, Any]], list[dict[str, Any]]]:
    bids = sorted(bids, key=lambda item: item["vol"], reverse=True)
    asks = sorted(asks, key=lambda item: item["vol"])
    while bids and asks and bids[0]["vol"] > asks[0]["vol"]:
        bids.pop(0)
    return bids, asks


async def topic_partitions(settings: Settings, topic: str) -> list[TopicPartition]:
    admin_consumer = AIOKafkaConsumer(bootstrap_servers=settings.kafka_bootstrap_servers)
    await admin_consumer.start()
    try:
        cluster = await admin_consumer._client.fetch_all_metadata()
        partitions = cluster.partitions_for_topic(topic)
        if not partitions:
            return []
        return [TopicPartition(topic, partition) for partition in sorted(partitions)]
    finally:
        with contextlib.suppress(Exception, asyncio.CancelledError):
            await admin_consumer.stop()


async def bootstrap_compacted_topic(settings: Settings, topic: str) -> dict[str, dict]:
    partitions = await topic_partitions(settings, topic)
    consumer = AIOKafkaConsumer(
        bootstrap_servers=settings.kafka_bootstrap_servers,
        group_id=f"vol_feed.bootstrap.{topic}.{uuid.uuid4()}",
        enable_auto_commit=False,
        auto_offset_reset="earliest",
    )
    await consumer.start()
    try:
        if not partitions:
            return {}
        consumer.assign(partitions)
        beginning = await consumer.beginning_offsets(partitions)
        end = await consumer.end_offsets(partitions)
        for topic_partition in partitions:
            consumer.seek(topic_partition, beginning[topic_partition])

        latest: dict[str, dict] = {}
        remaining = {tp for tp in partitions if beginning[tp] < end[tp]}
        empty_polls = 0
        while remaining and empty_polls < 5:
            batch = await consumer.getmany(*remaining, timeout_ms=1000, max_records=1000)
            if not batch:
                empty_polls += 1
            else:
                empty_polls = 0
            for topic_partition, messages in batch.items():
                for message in messages:
                    if message.key is None:
                        continue
                    key = message.key.decode("utf-8")
                    if message.value is None:
                        latest.pop(key, None)
                    else:
                        latest[key] = json_loads(message.value)
                if await consumer.position(topic_partition) >= end[topic_partition]:
                    remaining.discard(topic_partition)
        return latest
    finally:
        await consumer.stop()


async def start_live_state_consumer(
    settings: Settings,
    topic: str,
    group_id: str | None,
    *,
    use_group_subscription: bool = False,
) -> tuple[AIOKafkaConsumer, dict[TopicPartition, int]]:
    partitions = await topic_partitions(settings, topic)
    consumer_topics = [topic] if use_group_subscription else []
    consumer = AIOKafkaConsumer(
        *consumer_topics,
        bootstrap_servers=settings.kafka_bootstrap_servers,
        group_id=group_id,
        enable_auto_commit=False,
        auto_offset_reset="latest",
    )
    await consumer.start()
    if not partitions:
        return consumer, {}
    if use_group_subscription:
        deadline = time.monotonic() + 30.0
        assigned = consumer.assignment()
        while not assigned and time.monotonic() < deadline:
            await asyncio.sleep(0.1)
            assigned = consumer.assignment()
        if not assigned:
            raise RuntimeError(f"Timed out waiting for assignment for {topic}")
        partitions = sorted(assigned, key=lambda item: item.partition)
    else:
        consumer.assign(partitions)
    end = await consumer.end_offsets(partitions)
    for topic_partition in partitions:
        consumer.seek(topic_partition, end[topic_partition])
    if group_id is not None:
        await consumer.commit()
    return consumer, end


async def drain_live_updates(
    consumer: AIOKafkaConsumer,
    latest: dict[str, dict],
    *,
    settings: Settings | None = None,
    commit: bool = False,
) -> set[str]:
    changed_keys: set[str] = set()
    while True:
        batch = await consumer.getmany(timeout_ms=50, max_records=1000)
        if not batch:
            if commit and changed_keys:
                await consumer.commit()
            return changed_keys
        for messages in batch.values():
            for message in messages:
                if message.key is None:
                    continue
                key = message.key.decode("utf-8")
                if message.value is None:
                    removed = latest.pop(key, None)
                    if removed is None:
                        continue
                else:
                    state = json_loads(message.value)
                    if settings is not None and not _state_matches_shard(state, settings):
                        removed = latest.pop(key, None)
                        if removed is None:
                            continue
                    else:
                        latest[key] = state
                changed_keys.add(key)
        if commit:
            await consumer.commit()


async def publish_vol_records(
    producer: AIOKafkaProducer,
    settings: Settings,
    records: list[tuple[str, dict | None, dict]],
) -> None:
    if not records:
        return
    batch_size = max(2, settings.vol_publish_batch_size)
    pending: list[Awaitable[Any]] = []
    for key, state, delta in records:
        key_bytes = utf8(key)
        pending.append(producer.send_and_wait(settings.vol_delta_topic, key=key_bytes, value=json_dumps(delta)))
        state_value = None if state is None else json_dumps(state)
        pending.append(producer.send_and_wait(settings.vol_state_topic, key=key_bytes, value=state_value))
        if len(pending) >= batch_size:
            await asyncio.gather(*pending)
            pending.clear()
    if pending:
        await asyncio.gather(*pending)


def _expiry_ts_from_state(state: dict[str, Any]) -> int | None:
    value = state.get("expiry_ts")
    try:
        if value is not None:
            return int(value)
    except (TypeError, ValueError):
        pass
    expiry = state.get("expiry")
    if not isinstance(expiry, str):
        return None
    if expiry == "PERPETUAL":
        return None
    try:
        return int(datetime.datetime.fromisoformat(expiry).replace(hour=8, tzinfo=datetime.UTC).timestamp() * 1000)
    except Exception:
        return None


def _vol_groups(books: dict[str, dict], now_ms: int) -> list[VolGroup]:
    groups: set[VolGroup] = set()
    for state in books.values():
        ccy = str(state.get("ccy", "")).upper()
        expiry = state.get("expiry")
        expiry_ts = _expiry_ts_from_state(state)
        if not ccy or not isinstance(expiry, str) or expiry_ts is None:
            continue
        if expiry_ts < now_ms:
            continue
        groups.add((ccy, expiry, expiry_ts))
    return sorted(groups, key=lambda item: (item[0], item[2], item[1]))


def _book_groups(books: dict[str, dict], now_ms: int) -> dict[VolGroup, list[dict[str, Any]]]:
    groups: dict[VolGroup, list[dict[str, Any]]] = {}
    for state in books.values():
        ccy = str(state.get("ccy", "")).upper()
        expiry = state.get("expiry")
        expiry_ts = _expiry_ts_from_state(state)
        if not ccy or not isinstance(expiry, str) or expiry_ts is None:
            continue
        if expiry_ts < now_ms:
            continue
        groups.setdefault((ccy, expiry, expiry_ts), []).append(state)
    return groups


def _iter_book_states(books: dict[str, dict] | Iterable[dict[str, Any]]) -> Iterable[dict[str, Any]]:
    if isinstance(books, dict):
        return books.values()
    return books


def _state_key(ccy: str, expiry: str, strike: float) -> str:
    strike_value = int(strike) if float(strike).is_integer() else strike
    return f"{ccy}:{expiry}:{strike_value}"


def _group_from_option_state_key(key: str, books: dict[str, dict]) -> VolGroup | None:
    state = books.get(key)
    if not state:
        return None
    ccy = str(state.get("ccy", "")).upper()
    expiry = state.get("expiry")
    expiry_ts = _expiry_ts_from_state(state)
    if not ccy or not isinstance(expiry, str) or expiry_ts is None:
        return None
    return ccy, expiry, expiry_ts


def _group_from_reference_key(key: str, books: dict[str, dict], references: dict[str, dict]) -> VolGroup | None:
    state = references.get(key)
    if not state:
        return None
    ccy = str(state.get("ccy", "")).upper()
    expiry = state.get("expiry")
    if not ccy or not isinstance(expiry, str) or expiry == "SPOT":
        return None
    expiry_ts = _int_or_none(state.get("expiry_ts"))
    if expiry_ts is not None:
        return ccy, expiry, expiry_ts
    for book_state in books.values():
        if str(book_state.get("ccy", "")).upper() != ccy or book_state.get("expiry") != expiry:
            continue
        book_expiry_ts = _expiry_ts_from_state(book_state)
        if book_expiry_ts is not None:
            return ccy, expiry, book_expiry_ts
    return None


def _ccy_from_reference_key(key: str, references: dict[str, dict]) -> str | None:
    state = references.get(key)
    if not state:
        return None
    ccy = str(state.get("ccy", "")).upper()
    return ccy or None


def _state_matches_shard(state: dict[str, Any], settings: Settings) -> bool:
    if settings.vol_ccy is not None and str(state.get("ccy", "")).upper() != settings.vol_ccy:
        return False
    state_exchange = str(state.get("exchange") or settings.vol_exchange).lower()
    return state_exchange == settings.vol_exchange.lower()


def _filter_state_shard(states: dict[str, dict], settings: Settings) -> dict[str, dict]:
    if settings.vol_ccy is None and settings.vol_exchange == "deribit":
        return states
    return {key: state for key, state in states.items() if _state_matches_shard(state, settings)}


def _find_reference(references: dict[str, dict], ccy: str, expiry: str, expiry_ts: int) -> tuple[str, dict[str, Any]] | tuple[None, None]:
    key = f"{ccy}:{expiry}"
    state = references.get(key)
    if state and _float_or_none(state.get("reference_price")) is not None:
        return key, state
    exact = [
        (candidate_key, candidate_state)
        for candidate_key, candidate_state in references.items()
        if str(candidate_state.get("ccy", "")).upper() == ccy
        and candidate_state.get("expiry") == expiry
        and _float_or_none(candidate_state.get("reference_price")) is not None
    ]
    if not exact:
        exact = [
            (candidate_key, candidate_state)
            for candidate_key, candidate_state in references.items()
            if str(candidate_state.get("ccy", "")).upper() == ccy
            and _int_or_none(candidate_state.get("expiry_ts")) == expiry_ts
            and _float_or_none(candidate_state.get("reference_price")) is not None
        ]
    if not exact:
        return None, None
    return sorted(exact, key=lambda item: item[0])[0]


def _spot_reference(references: dict[str, dict], ccy: str) -> float | None:
    state = references.get(f"{ccy}:SPOT")
    if not state:
        return None
    value = _float_or_none(state.get("spot_index_price"))
    if value is not None:
        return value
    return _float_or_none(state.get("reference_price"))


def _level_id(side: str, level: dict[str, Any]) -> str:
    instrument = str(level.get("instrument") or "")
    option_type = str(level.get("option_type") or "")
    price = float(level.get("price") or 0.0)
    return f"{instrument}:{option_type}:{side}:{price:.10f}"


def _log_moneyness(strike: float, forward: float) -> float | None:
    if strike <= 0 or forward <= 0:
        return None
    return math.log(strike / forward)


def _fast_black_implied_vol_percents(
    *,
    adjusted_prices: list[float],
    forward: float,
    strikes: list[float],
    t: float,
    flags: list[str],
    prices_are_relative: bool,
) -> list[float | None]:
    if not adjusted_prices:
        return []
    premium_values = [price * forward if prices_are_relative else price for price in adjusted_prices]
    values = fast_vollib.fast_implied_volatility_black(
        premium_values,
        forward,
        strikes,
        0.0,
        t,
        flags,
        on_error="ignore",
        return_as="numpy",
    )
    result: list[float | None] = []
    for value in values:
        vol = float(value)
        if not math.isfinite(vol) or vol <= 0:
            result.append(None)
            continue
        result.append(round(100.0 * vol, 2))
    return result


def _build_vol_rows_vectorized(
    books: dict[str, dict] | Iterable[dict[str, Any]],
    *,
    ccy: str,
    expiry: str,
    expiry_ts: int,
    forward: float,
    depth: int,
    fee_rate: float,
    fee_cap: float,
    now_ms: int,
    prices_are_relative: bool = True,
) -> list[dict[str, Any]]:
    if forward <= 0:
        return []
    t = max(collect_market_data_time_to_expiration(expiry_ts, now_ms), 0.0)
    if t <= 0:
        return []

    by_strike: dict[float, dict[str, Any]] = {}
    calc_inputs: list[dict[str, Any]] = []

    for state in _iter_book_states(books):
        if str(state.get("ccy", "")).upper() != ccy or state.get("expiry") != expiry:
            continue
        option_type = str(state.get("option_type", "")).lower()
        if option_type not in {"c", "p"}:
            continue
        strike = float(state["strike"])
        strike_state = by_strike.setdefault(
            strike,
            {
                "bids": [],
                "asks": [],
                "reference_price": forward,
                "book_top_bid_price": None,
                "book_top_ask_price": None,
                "ticker_bid_price": None,
                "ticker_ask_price": None,
            },
        )

        raw_bids = state.get("bids", [])
        raw_asks = state.get("asks", [])
        bid_source_top_price = state.get("best_bid")
        if bid_source_top_price is None:
            bid_source_top_price = state.get("best_bid_price")
        ask_source_top_price = state.get("best_ask")
        if ask_source_top_price is None:
            ask_source_top_price = state.get("best_ask_price")

        for side_name, levels, source_top_price in (
            ("bid", raw_bids, bid_source_top_price),
            ("ask", raw_asks, ask_source_top_price),
        ):
            for price, size in levels:
                raw_price = float(price)
                adjusted = adjusted_price(raw_price, side_name, fee_rate, fee_cap)
                intrinsic = max(forward - strike, 0.0) if option_type == "c" else max(strike - forward, 0.0)
                premium = adjusted * forward if prices_are_relative else adjusted
                level_input = {
                    "strike": strike,
                    "side": side_name,
                    "raw_price": raw_price,
                    "adjusted_price": adjusted,
                    "size": float(size),
                    "option_type": option_type,
                    "instrument": str(state.get("instrument") or ""),
                    "source_top_price": float(source_top_price) if source_top_price is not None else None,
                }
                if adjusted <= 0 or premium < intrinsic:
                    level_input["vol"] = None
                calc_inputs.append(level_input)

        if raw_bids:
            current_top_bid = strike_state["book_top_bid_price"]
            strike_top_bid = float(raw_bids[0][0])
            strike_state["book_top_bid_price"] = strike_top_bid if current_top_bid is None else max(current_top_bid, strike_top_bid)
        if raw_asks:
            current_top_ask = strike_state["book_top_ask_price"]
            strike_top_ask = float(raw_asks[0][0])
            strike_state["book_top_ask_price"] = strike_top_ask if current_top_ask is None else min(current_top_ask, strike_top_ask)
        ticker_bid_price = state.get("best_bid_price")
        if ticker_bid_price is not None:
            ticker_bid_price = float(ticker_bid_price)
            current_ticker_bid = strike_state["ticker_bid_price"]
            strike_state["ticker_bid_price"] = ticker_bid_price if current_ticker_bid is None else max(current_ticker_bid, ticker_bid_price)
        ticker_ask_price = state.get("best_ask_price")
        if ticker_ask_price is not None:
            ticker_ask_price = float(ticker_ask_price)
            current_ticker_ask = strike_state["ticker_ask_price"]
            strike_state["ticker_ask_price"] = ticker_ask_price if current_ticker_ask is None else min(current_ticker_ask, ticker_ask_price)

    solvable = [item for item in calc_inputs if "vol" not in item]
    if solvable:
        vols = _fast_black_implied_vol_percents(
            adjusted_prices=[item["adjusted_price"] for item in solvable],
            forward=forward,
            strikes=[item["strike"] for item in solvable],
            t=t,
            flags=[item["option_type"] for item in solvable],
            prices_are_relative=prices_are_relative,
        )
        for item, vol in zip(solvable, vols, strict=True):
            item["vol"] = vol

    for item in calc_inputs:
        side = item["side"]
        vol = item.get("vol")
        if side == "bid" and (vol is None or vol <= 0):
            continue
        if side == "ask" and vol is None:
            vol = 0.0
        level = {
            "price": item["raw_price"],
            "adjusted_price": item["adjusted_price"],
            "size": item["size"],
            "vol": float(vol),
            "option_type": item["option_type"].upper(),
            "instrument": item["instrument"],
        }
        if item["source_top_price"] is not None:
            level["source_top_price"] = item["source_top_price"]
        by_strike[item["strike"]][f"{side}s"].append(level)

    rows: list[dict[str, Any]] = []
    for strike, strike_state in by_strike.items():
        bids, asks = uncross_vol_levels(strike_state["bids"], strike_state["asks"])
        bids = bids[:depth]
        asks = asks[:depth]
        if not bids and not asks:
            continue
        rows.append(
            {
                "strike": strike,
                "bids": bids,
                "asks": asks,
                "reference_price": strike_state["reference_price"],
                "book_top_bid_price": strike_state["book_top_bid_price"],
                "book_top_ask_price": strike_state["book_top_ask_price"],
                "ticker_bid_price": strike_state["ticker_bid_price"],
                "ticker_ask_price": strike_state["ticker_ask_price"],
            }
        )
    return sorted(rows, key=lambda item: item["strike"])


def _normalise_level(side: str, level: dict[str, Any]) -> dict[str, Any]:
    payload = {
        "level_id": _level_id(side, level),
        "side": side,
        "instrument": str(level.get("instrument") or ""),
        "option_type": str(level.get("option_type") or ""),
        "price": float(level["price"]),
        "adjusted_price": float(level.get("adjusted_price", level["price"])),
        "size": float(level.get("size", 0.0)),
        "vol": float(level["vol"]),
    }
    source_top_price = _float_or_none(level.get("source_top_price"))
    if source_top_price is not None:
        payload["source_top_price"] = source_top_price
    return payload


def _normalise_levels(side: str, levels: list[dict[str, Any]]) -> list[dict[str, Any]]:
    return [_normalise_level(side, level) for level in levels]


def _state_payload(
    *,
    exchange: str,
    ccy: str,
    expiry: str,
    expiry_ts: int,
    strike: float,
    row: dict[str, Any],
    forward_key: str,
    reference_state: dict[str, Any],
    index_spot_price: float | None,
    sequence: int,
    received_ts: int,
) -> dict[str, Any]:
    bids = _normalise_levels("bid", row.get("bids", []))
    asks = _normalise_levels("ask", row.get("asks", []))
    best_bid = bids[0] if bids else None
    best_ask = asks[0] if asks else None
    forward = float(reference_state["reference_price"])
    future_underlying_price = _float_or_none(reference_state.get("underlying_price"))
    smile_atm = forward
    return {
        "exchange": exchange,
        "ccy": ccy,
        "expiry": expiry,
        "expiry_ts": expiry_ts,
        "strike": strike,
        "forward_key": forward_key,
        "forward": forward,
        "vol_reference_price": forward,
        "index_spot_price": index_spot_price,
        "future_underlying_price": future_underlying_price,
        "smile_atm": smile_atm,
        "log_mny": _log_moneyness(strike, forward),
        "best_bid_vol": best_bid["vol"] if best_bid else None,
        "best_ask_vol": best_ask["vol"] if best_ask else None,
        "best_bid_price": best_bid["price"] if best_bid else None,
        "best_ask_price": best_ask["price"] if best_ask else None,
        "best_bid_option": best_bid["instrument"] if best_bid else None,
        "best_ask_option": best_ask["instrument"] if best_ask else None,
        "bids": bids,
        "asks": asks,
        "sequence": sequence,
        "received_ts": received_ts,
    }


def _levels_diff(previous: list[dict[str, Any]], current: list[dict[str, Any]]) -> dict[str, list[Any]]:
    previous_by_id = {str(level["level_id"]): level for level in previous}
    current_by_id = {str(level["level_id"]): level for level in current}
    upserts = [level for level in current if previous_by_id.get(str(level["level_id"])) != level]
    deletes = [str(level["level_id"]) for level in previous if str(level["level_id"]) not in current_by_id]
    return {"upserts": upserts, "deletes": deletes}


def _delete_delta(state: dict[str, Any], received_ts: int) -> dict[str, Any]:
    return {
        "exchange": state.get("exchange", "deribit"),
        "ccy": state["ccy"],
        "expiry": state["expiry"],
        "expiry_ts": state["expiry_ts"],
        "strike": state["strike"],
        "event_type": "delete",
        "sequence": int(state["sequence"]) + 1,
        "forward_key": state.get("forward_key"),
        "forward": state.get("forward"),
        "vol_reference_price": state.get("vol_reference_price"),
        "index_spot_price": state.get("index_spot_price"),
        "future_underlying_price": state.get("future_underlying_price"),
        "smile_atm": state.get("smile_atm"),
        "bids": {"upserts": [], "deletes": [str(level["level_id"]) for level in state.get("bids", [])]},
        "asks": {"upserts": [], "deletes": [str(level["level_id"]) for level in state.get("asks", [])]},
        "received_ts": received_ts,
    }


def _delta_payload(previous: dict[str, Any] | None, current: dict[str, Any]) -> dict[str, Any]:
    previous_bids = previous.get("bids", []) if previous else []
    previous_asks = previous.get("asks", []) if previous else []
    current_bids = current.get("bids", [])
    current_asks = current.get("asks", [])
    return {
        "exchange": current.get("exchange", "deribit"),
        "ccy": current["ccy"],
        "expiry": current["expiry"],
        "expiry_ts": current["expiry_ts"],
        "strike": current["strike"],
        "event_type": "snapshot" if previous is None else "change",
        "sequence": current["sequence"],
        "forward_key": current["forward_key"],
        "forward": current["forward"],
        "vol_reference_price": current.get("vol_reference_price"),
        "index_spot_price": current.get("index_spot_price"),
        "future_underlying_price": current["future_underlying_price"],
        "smile_atm": current["smile_atm"],
        "best_bid_vol_changed": previous is None or previous.get("best_bid_vol") != current.get("best_bid_vol"),
        "best_ask_vol_changed": previous is None or previous.get("best_ask_vol") != current.get("best_ask_vol"),
        "forward_changed": previous is None or previous.get("forward") != current.get("forward"),
        "index_spot_changed": previous is None or previous.get("index_spot_price") != current.get("index_spot_price"),
        "smile_atm_changed": previous is None or previous.get("smile_atm") != current.get("smile_atm"),
        "bids": _levels_diff(previous_bids, current_bids),
        "asks": _levels_diff(previous_asks, current_asks),
        "received_ts": current["received_ts"],
    }


class VolTopicBuilder:
    def __init__(self, settings: Settings, *, prices_are_relative: bool = True) -> None:
        self.settings = settings
        self.prices_are_relative = prices_are_relative
        self.states: dict[str, dict[str, Any]] = {}
        self.sequences: dict[str, int] = {}
        self.group_state_keys: dict[VolGroup, set[str]] = {}

    def build_records(
        self,
        books: dict[str, dict],
        references: dict[str, dict],
        *,
        now_ms: int | None = None,
        dirty_groups: set[VolGroup] | None = None,
    ) -> list[tuple[str, dict | None, dict]]:
        current_ms = int(time.time() * 1000) if now_ms is None else now_ms
        records: list[tuple[str, dict | None, dict]] = []
        books = _filter_state_shard(books, self.settings)
        references = _filter_state_shard(references, self.settings)
        books_by_group = _book_groups(books, current_ms)
        current_groups = set(books_by_group)
        target_groups = current_groups if dirty_groups is None else {group for group in dirty_groups if group in current_groups}

        for ccy, expiry, expiry_ts in sorted(target_groups, key=lambda item: (item[0], item[2], item[1])):
            forward_key, reference_state = _find_reference(references, ccy, expiry, expiry_ts)
            if forward_key is None or reference_state is None:
                continue
            forward = _float_or_none(reference_state.get("reference_price"))
            if forward is None or forward <= 0:
                continue
            index_spot_price = _spot_reference(references, ccy)
            rows = _build_vol_rows_vectorized(
                books_by_group[(ccy, expiry, expiry_ts)],
                ccy=ccy,
                expiry=expiry,
                expiry_ts=expiry_ts,
                forward=forward,
                depth=self.settings.vol_depth,
                fee_rate=self.settings.vol_fee_rate,
                fee_cap=self.settings.vol_fee_cap,
                now_ms=current_ms,
                prices_are_relative=self.prices_are_relative,
            )
            group = (ccy, expiry, expiry_ts)
            current_group_keys: set[str] = set()
            for row in rows:
                strike = float(row["strike"])
                key = _state_key(ccy, expiry, strike)
                current_group_keys.add(key)
                sequence = self.sequences.get(key, 0) + 1
                state = _state_payload(
                    exchange=self.settings.vol_exchange,
                    ccy=ccy,
                    expiry=expiry,
                    expiry_ts=expiry_ts,
                    strike=strike,
                    row=row,
                    forward_key=forward_key,
                    reference_state=reference_state,
                    index_spot_price=index_spot_price,
                    sequence=sequence,
                    received_ts=current_ms,
                )
                previous = self.states.get(key)
                comparable = {k: v for k, v in state.items() if k not in {"sequence", "received_ts"}}
                previous_comparable = (
                    {k: v for k, v in previous.items() if k not in {"sequence", "received_ts"}}
                    if previous is not None
                    else None
                )
                if previous_comparable == comparable:
                    self.states[key] = previous
                    continue
                self.states[key] = state
                self.sequences[key] = sequence
                records.append((key, state, _delta_payload(previous, state)))

            previous_group_keys = self.group_state_keys.get(group, set())
            for key in previous_group_keys - current_group_keys:
                previous = self.states.pop(key, None)
                if previous is None:
                    continue
                delete_delta = _delete_delta(previous, current_ms)
                self.sequences[key] = int(previous["sequence"]) + 1
                records.append((key, None, delete_delta))
            self.group_state_keys[group] = current_group_keys

        stale_groups = (set(self.group_state_keys) - current_groups) if dirty_groups is None else (dirty_groups - current_groups)
        for group in stale_groups:
            previous_group_keys = self.group_state_keys.pop(group, set())
            for key in previous_group_keys:
                previous = self.states.pop(key, None)
                if previous is None:
                    continue
                delete_delta = _delete_delta(previous, current_ms)
                self.sequences[key] = int(previous["sequence"]) + 1
                records.append((key, None, delete_delta))
        return records


def _dirty_groups_from_updates(
    *,
    books: dict[str, dict],
    references: dict[str, dict],
    book_keys: set[str],
    reference_keys: set[str],
    now_ms: int,
    previous_groups: set[VolGroup],
) -> set[VolGroup]:
    dirty_groups: set[VolGroup] = set()
    current_groups = set(_vol_groups(books, now_ms))

    for key in book_keys:
        group = _group_from_option_state_key(key, books)
        if group is not None:
            dirty_groups.add(group)
        else:
            prefix = ":".join(key.split(":")[:2])
            dirty_groups.update(group for group in previous_groups if f"{group[0]}:{group[1]}" == prefix)

    for key in reference_keys:
        group = _group_from_reference_key(key, books, references)
        if group is not None:
            dirty_groups.add(group)
            continue
        ccy = _ccy_from_reference_key(key, references)
        state = references.get(key, {})
        if ccy and state.get("expiry") == "SPOT":
            dirty_groups.update(group for group in current_groups | previous_groups if group[0] == ccy)
            continue
        prefix = ":".join(key.split(":")[:2])
        dirty_groups.update(group for group in previous_groups if f"{group[0]}:{group[1]}" == prefix)

    return dirty_groups


async def run_vol_feed(settings: Settings) -> None:
    await ensure_topics(settings)
    builder = VolTopicBuilder(settings)
    books, references = await asyncio.gather(
        bootstrap_compacted_topic(settings, settings.book_state_topic),
        bootstrap_compacted_topic(settings, settings.reference_state_topic),
    )
    books = _filter_state_shard(books, settings)
    references = _filter_state_shard(references, settings)
    book_consumer, _ = await start_live_state_consumer(
        settings,
        settings.book_state_topic,
        settings.vol_builder_group_id,
        use_group_subscription=True,
    )
    reference_consumer, _ = await start_live_state_consumer(settings, settings.reference_state_topic, None)
    producer = AIOKafkaProducer(bootstrap_servers=settings.kafka_bootstrap_servers)
    await producer.start()
    try:
        initial_records = builder.build_records(books, references)
        if initial_records:
            LOGGER.info("Bootstrapped %s vol state records", len(initial_records))
        await publish_vol_records(producer, settings, initial_records)

        while True:
            book_updates, reference_updates = await asyncio.gather(
                drain_live_updates(book_consumer, books, settings=settings, commit=True),
                drain_live_updates(reference_consumer, references, settings=settings),
            )
            if not book_updates and not reference_updates:
                await asyncio.sleep(0.1)
                continue
            current_ms = int(time.time() * 1000)
            dirty_groups = _dirty_groups_from_updates(
                books=books,
                references=references,
                book_keys=book_updates,
                reference_keys=reference_updates,
                now_ms=current_ms,
                previous_groups=set(builder.group_state_keys),
            )
            records = builder.build_records(books, references, now_ms=current_ms, dirty_groups=dirty_groups)
            if records:
                LOGGER.info(
                    "Published %s vol updates after %s book_state and %s reference_state changes",
                    len(records),
                    len(book_updates),
                    len(reference_updates),
                )
            await publish_vol_records(producer, settings, records)
    finally:
        await producer.stop()
        await book_consumer.stop()
        await reference_consumer.stop()


def main() -> None:
    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s %(levelname)s %(name)s %(message)s",
    )
    asyncio.run(run_vol_feed(load_settings()))


if __name__ == "__main__":
    main()
