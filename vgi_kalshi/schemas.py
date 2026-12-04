"""Arrow schemas and Kalshi's fixed-point conversions.

Kalshi sends money and contract counts as decimal *strings*, in two flavours:

* ``*_dollars`` — prices, 4 decimal places (``"0.7000"``)
* ``*_fp`` — contract counts and volumes, 2 decimal places (``"136798.00"``)

Both map to Arrow ``decimal128``. Parsing them into ``float`` would be a silent
precision loss on values that arrive exact, so every conversion here goes through
:class:`decimal.Decimal`.
"""

from __future__ import annotations

from collections.abc import Sequence
from datetime import UTC, datetime
from decimal import Decimal, InvalidOperation
from typing import Any, cast

import pyarrow as pa

from vgi_kalshi.meta import field

#: Prices: 4dp, as Kalshi sends them.
DOLLARS = pa.decimal128(18, 4)

#: Contract counts and volumes: 2dp.
COUNT = pa.decimal128(18, 2)

#: Strike levels. Unlike the ``*_dollars`` fields, Kalshi sends these as JSON
#: *numbers* rather than fixed-point strings, and their unit is the series' own:
#: dollars for a price market, thousands of barrels for an inventory one. Decimal
#: rather than double so strikes group and join exactly — a ladder is something
#: you aggregate over, and float equality on 87299.99 is a trap.
STRIKE = pa.decimal128(18, 4)

#: One band of the tick ladder. Kalshi quotes a market in steps that can change
#: with the price level, so the tick is a property of *where* a contract trades,
#: not of the market alone: KXPRESNOMR steps by 0.001 below 0.10 and above 0.90
#: but by 0.01 in between, while KXFEDDECISION and KXBTCD step by 0.01
#: throughout. Field names match Kalshi's own so the nested coercion stays a
#: plain walk of the declared type.
PRICE_RANGE = pa.struct([("start", DOLLARS), ("end", DOLLARS), ("step", DOLLARS)])

#: Kalshi timestamps are RFC 3339 with a trailing ``Z``.
TIMESTAMP = pa.timestamp("us", tz="UTC")

#: The window a nanosecond-resolution consumer can hold. Arrow stores these
#: columns at microsecond resolution, which spans most of recorded time, but
#: pandas, numpy ``datetime64[ns]`` and anything casting to ``timestamp[ns]``
#: are limited to 1677-2262 — and a value outside it does not degrade, it
#: raises ``OverflowError: date value out of range`` when the client
#: materializes the result. Emitting one is therefore a query the caller cannot
#: read, which is worse than emitting NULL.
_NS_FLOOR = datetime(1678, 1, 1, tzinfo=UTC)
_NS_CEILING = datetime(2262, 1, 1, tzinfo=UTC)


def to_decimal(value: Any) -> Decimal | None:
    """Parse a Kalshi fixed-point string into a Decimal, or None if absent/unparseable.

    ``Decimal`` happily constructs ``NaN`` and ``Infinity`` from strings, which
    Arrow then rejects; both are filtered out here so a single odd value cannot
    fail the batch it arrived in.
    """
    if value is None or value == "":
        return None
    try:
        parsed = Decimal(str(value))
    except InvalidOperation, ValueError:
        return None
    return parsed if parsed.is_finite() else None


def fits_decimal(value: Decimal, kind: pa.Decimal128Type) -> bool:
    """Whether ``value`` is exactly representable in ``kind``.

    Arrow raises on a value that needs more scale ("Rescaling Decimal value
    would cause data loss") or more precision than the column declares, and one
    such value would take down the whole scan. Rounding it to fit would be the
    silent precision loss this module exists to avoid, so a value that does not
    fit becomes NULL instead — visible in the result, and not fatal.
    """
    shifted = value.scaleb(kind.scale)
    if shifted != shifted.to_integral_value():
        return False
    return abs(shifted) < Decimal(10) ** kind.precision


def series_of(event_ticker: Any) -> str | None:
    """The series ticker an event belongs to, read off the event ticker's prefix.

    Kalshi's market payload carries ``event_ticker`` but no ``series_ticker``,
    and event tickers are ``{series}-{suffix}`` (``KXBTCD-26SEP0417``). Used
    only where the series is not already known from the call itself — see
    :class:`~vgi_kalshi.markets.MarketFunction`.
    """
    if not event_ticker:
        return None
    return str(event_ticker).split("-")[0] or None


def to_timestamp(value: Any) -> datetime | None:
    """Parse an RFC 3339 string, or an epoch-seconds number, into an aware UTC datetime.

    Total by construction, like :func:`to_decimal`: anything unrepresentable
    becomes NULL rather than raising, and "representable" is judged by what a
    *consumer* can hold, not by what Python can parse.

    Two distinct failures live here, both found by running real payloads rather
    than by any offline test. Parsing can raise — ``ValueError`` or
    ``OverflowError`` depending on platform, and ``OSError`` from
    ``fromtimestamp`` on extreme input — so all three are caught. And a value
    that parses fine can still be unusable: Kalshi sends Go's zero time
    (``0001-01-01T00:00:00Z``) to mean "unset", which Arrow stores happily at
    microsecond resolution and which then raises ``OverflowError`` in any
    nanosecond-resolution client that materializes it. See :data:`_NS_FLOOR`.
    """
    if value is None or value == "":
        return None
    if isinstance(value, bool):
        return None
    if isinstance(value, (int, float)):
        try:
            parsed = datetime.fromtimestamp(float(value), tz=UTC)
        except ValueError, OverflowError, OSError:
            return None
    else:
        try:
            parsed = datetime.fromisoformat(str(value).replace("Z", "+00:00"))
        except ValueError, OverflowError:
            return None
        if parsed.tzinfo is None:
            parsed = parsed.replace(tzinfo=UTC)
    # Kalshi sends Go's zero time, 0001-01-01T00:00:00Z, to mean "unset" — most
    # visibly as `last_updated_ts` on an event that has never been amended. That
    # is not a date, and carrying it through hands the caller a row they cannot
    # materialize. NULL is what it means and what every client can hold.
    if not _NS_FLOOR <= parsed <= _NS_CEILING:
        return None
    return parsed


def to_float(value: Any) -> float | None:
    """A JSON number (or numeric string) as a finite float, else None.

    Used only for the few fields Kalshi itself sends as doubles (leverage,
    return on equity, funding rate), never for money or counts.
    """
    if value is None or isinstance(value, bool):
        return None
    try:
        parsed = float(value)
    except TypeError, ValueError:
        return None
    return parsed if parsed == parsed and parsed not in (float("inf"), float("-inf")) else None


def to_integer(value: Any) -> int | None:
    """Parse an integer, or None when the value is not one.

    Total for the same reason :func:`to_decimal` and :func:`to_timestamp` are:
    a single odd value in a single row must not fail the batch it arrived in.
    ``int("1.5")`` raises, and Kalshi's schema is not a contract we control.
    """
    if value is None or isinstance(value, bool) or value == "":
        return None
    try:
        return int(value)
    except TypeError, ValueError:
        return None


def column(rows: Sequence[dict[str, Any]], key: str, field: pa.Field) -> pa.Array:
    """Extract ``key`` from every row and build the Arrow array ``field`` declares.

    The conversion is chosen from the field's declared type, so a schema edit is
    the only thing needed to change how a column is parsed.

    Every branch is total. One malformed value from one market must never fail
    the whole batch — every row beside it would be lost, and the caller would
    see an exception rather than a mostly-good result with a NULL in it. This
    has now been the cause of three separate production defects (an
    unrepresentable decimal, Go's zero timestamp, a non-integer integer), so the
    nested fallback is guarded too rather than waiting to become the fourth.
    """
    values = [row.get(key) for row in rows]
    if pa.types.is_decimal(field.type):
        kind = cast("pa.Decimal128Type", field.type)
        parsed = (to_decimal(v) for v in values)
        return pa.array(
            [d if d is not None and fits_decimal(d, kind) else None for d in parsed], type=field.type
        )
    if pa.types.is_timestamp(field.type):
        return pa.array([to_timestamp(v) for v in values], type=field.type)
    if pa.types.is_boolean(field.type):
        return pa.array([None if v is None else bool(v) for v in values], type=field.type)
    if pa.types.is_integer(field.type):
        return pa.array([to_integer(v) for v in values], type=field.type)
    if pa.types.is_floating(field.type):
        return pa.array([to_float(v) for v in values], type=field.type)
    if pa.types.is_string(field.type):
        return pa.array([None if v is None else str(v) for v in values], type=field.type)
    # Lists and structs: Arrow validates the shape, and there is no per-value
    # conversion to interpose. Build the whole column, and if the payload does
    # not match the declared type, fall back to isolating the rows that do —
    # a nested column is worth losing a value over, not a scan.
    try:
        return pa.array(values, type=field.type)
    except pa.ArrowInvalid, pa.ArrowTypeError, TypeError, ValueError:
        pass
    coerced = [_coerce_nested(v, field.type) for v in values]
    try:
        return pa.array(coerced, type=field.type)
    except pa.ArrowInvalid, pa.ArrowTypeError, TypeError, ValueError:
        return pa.array([_nullable_nested(v, field.type) for v in coerced], type=field.type)


def _coerce_nested(value: Any, kind: pa.DataType) -> Any:
    """Convert a nested payload's leaves to what ``kind`` declares.

    Arrow will not take a decimal *string* inside a struct — it wants a Decimal
    — and Kalshi sends every price as a string, so ``price_ranges`` cannot be
    built without this. Walking the declared type keeps that conversion in one
    place and reuses the same total leaf parsers as the flat columns: a leaf
    Arrow would reject becomes NULL rather than costing the batch.
    """
    if value is None:
        return None
    if pa.types.is_list(kind) or pa.types.is_large_list(kind):
        if not isinstance(value, (list, tuple)):
            return None
        return [_coerce_nested(item, kind.value_type) for item in value]
    if pa.types.is_struct(kind):
        if not isinstance(value, dict):
            return None
        return {f.name: _coerce_nested(value.get(f.name), f.type) for f in kind}
    if pa.types.is_decimal(kind):
        parsed = to_decimal(value)
        return (
            parsed if parsed is not None and fits_decimal(parsed, cast("pa.Decimal128Type", kind)) else None
        )
    if pa.types.is_timestamp(kind):
        return to_timestamp(value)
    if pa.types.is_integer(kind):
        return to_integer(value)
    if pa.types.is_string(kind):
        return str(value)
    return value


def _nullable_nested(value: Any, kind: pa.DataType) -> Any:
    """``value`` if Arrow accepts it alone, else None."""
    if value is None:
        return None
    try:
        pa.array([value], type=kind)
    except pa.ArrowInvalid, pa.ArrowTypeError, TypeError, ValueError:
        return None
    return value


def batch_from_rows(rows: Sequence[dict[str, Any]], schema: pa.Schema) -> pa.RecordBatch:
    """Build one RecordBatch by pulling each schema field out of ``rows`` by name."""
    return pa.RecordBatch.from_arrays([column(rows, field.name, field) for field in schema], schema=schema)


MARKET_SCHEMA = pa.schema(
    [
        field("ticker", pa.string(), "Unique market ticker; the key every other market-data function takes."),
        field(
            "series_ticker",
            pa.string(),
            "Series this market belongs to. Not in Kalshi's payload — stamped on by the "
            "function that produced the row, so this output can drive candlesticks().",
        ),
        field(
            "event_ticker",
            pa.string(),
            "Event grouping this market with the other strikes resolving on the same date.",
        ),
        field("market_type", pa.string(), "Contract mechanism, e.g. 'binary' or 'scalar'."),
        field(
            "title",
            pa.string(),
            "Full question the contract settles, e.g. 'BTC price on Sep 4, 2026 at 5pm EDT?'.",
        ),
        field("subtitle", pa.string(), "Secondary heading distinguishing this strike within its event."),
        field("yes_sub_title", pa.string(), "Label describing what a YES holder is betting on."),
        field("no_sub_title", pa.string(), "Label describing what a NO holder is betting on."),
        field(
            "strike_type",
            pa.string(),
            "How to read the strike bounds: 'greater' (floor only), 'less' (cap only), "
            "or 'between' (both). The machine-readable form of what `subtitle` says in prose.",
        ),
        field(
            "floor_strike",
            STRIKE,
            "Lower bound of the range this contract settles YES on, exclusive. Set for "
            "'greater' and 'between' strikes, NULL for 'less'. Units are the series' own — "
            "dollars for a price market, thousands of barrels for an inventory one.",
        ),
        field(
            "cap_strike",
            STRIKE,
            "Upper bound of the range this contract settles YES on. Set for 'less' and "
            "'between' strikes, NULL for 'greater'. Same units as floor_strike.",
        ),
        field(
            "custom_strike",
            pa.map_(pa.string(), pa.string()),
            "Kalshi's structured key/value bag for this contract, and the only machine-"
            "readable form of what a 'custom' strike says — those markets carry NULL "
            "floor_strike and cap_strike because the outcome is categorical, not a number "
            "line. The key carries meaning as well as the value: KXFEDDECISION splits into "
            "{'Hike': '25'} and {'Cut': '25'}, which are opposite outcomes. On an ordinary "
            "numeric strike it holds contract metadata instead — KXWTI sets "
            "front_month_contract and strike_date — so it is not exclusive with the strike "
            "columns. Read it rather than parsing yes_sub_title.",
        ),
        field(
            "price_ranges",
            pa.list_(PRICE_RANGE),
            "The tick ladder: the price bands this market quotes in, each with its own "
            "step, in dollars. Needed to tell a one-tick spread from a wide one, because "
            "the step is not the same everywhere — a market may step by 0.001 in the tails "
            "and 0.01 in the middle, so the same 0.01 spread is one tick at 0.50 and ten "
            "at 0.02. Ordered by start; look up the band containing the price of interest.",
        ),
        field(
            "status",
            pa.string(),
            "Lifecycle state: initialized, active, closed, determined, settled or finalized. "
            "Note this is NOT the vocabulary the status filter argument accepts — filter with "
            "'open' to select markets reading 'active'.",
        ),
        field("open_time", TIMESTAMP, "When the market opened, or will open, for trading."),
        field("close_time", TIMESTAMP, "When trading closes and the outcome is locked in."),
        field("expiration_time", TIMESTAMP, "When the contract expires and settlement is final."),
        field(
            "updated_time",
            TIMESTAMP,
            "When Kalshi last changed this market's row. The staleness signal: a market "
            "whose quotes have not moved in weeks is priced but not traded, and volume "
            "alone does not distinguish that from one that simply had a quiet day.",
        ),
        field("yes_bid_dollars", DOLLARS, "Best resting bid for YES, in dollars per contract (0 to 1)."),
        field("yes_ask_dollars", DOLLARS, "Best resting ask for YES, in dollars per contract (0 to 1)."),
        field("no_bid_dollars", DOLLARS, "Best resting bid for NO, in dollars per contract (0 to 1)."),
        field("no_ask_dollars", DOLLARS, "Best resting ask for NO, in dollars per contract (0 to 1)."),
        field("last_price_dollars", DOLLARS, "Price of the most recent trade, in dollars per contract."),
        field("previous_price_dollars", DOLLARS, "Trade price 24 hours ago, for a day-over-day comparison."),
        field("yes_bid_size_fp", COUNT, "Contracts resting at the best YES bid."),
        field("yes_ask_size_fp", COUNT, "Contracts resting at the best YES ask."),
        field("volume_fp", COUNT, "Contracts traded over this market's whole lifetime."),
        field(
            "volume_24h_fp",
            COUNT,
            "Contracts traded in the last 24 hours; the liquidity signal worth filtering on.",
        ),
        field(
            "open_interest_fp",
            COUNT,
            "Contracts currently outstanding (open positions, not cumulative volume).",
        ),
        field("liquidity_dollars", DOLLARS, "Total dollar value resting in the order book on both sides."),
        field("notional_value_dollars", DOLLARS, "Dollar value one contract pays out when it settles YES."),
        field("result", pa.string(), "Settled outcome ('yes' or 'no'); empty until the market settles."),
        field(
            "expiration_value",
            pa.string(),
            "What the underlying actually resolved to, in the series' own units; empty "
            "until the market settles. The column a backtest scores against, since result "
            "only says which side won. String rather than a number because it is not "
            "always one: KXWTI settles to '85.76', KXFEDDECISION to 'Fed maintains rate'.",
        ),
        field(
            "can_close_early",
            pa.bool_(),
            "Whether Kalshi may close this market before its scheduled close time.",
        ),
    ]
)

#: One row per price level per side, flattened out of the nested ``orderbook_fp``
#: object so it joins and aggregates like an ordinary table.
ORDERBOOK_SCHEMA = pa.schema(
    [
        field("ticker", pa.string(), "Market this price level belongs to."),
        field("side", pa.string(), "Which side of the contract rests here: 'yes' or 'no'."),
        field("price_dollars", DOLLARS, "Price of this level, in dollars per contract (0 to 1)."),
        field("count_fp", COUNT, "Contracts resting at this price level."),
    ]
)

#: Nested OHLC structs (``yes_bid``, ``yes_ask``, ``price``) flattened to columns.
CANDLESTICK_SCHEMA = pa.schema(
    [
        field("ticker", pa.string(), "Market these candles cover."),
        field(
            "end_period_ts",
            TIMESTAMP,
            "Closing instant of this candle's period; the column to order and join on.",
        ),
        field("volume_fp", COUNT, "Contracts traded during this period."),
        field("open_interest_fp", COUNT, "Contracts outstanding at the end of this period."),
        field(
            "price_open_dollars",
            DOLLARS,
            "First trade price in the period; NULL when the period had no trades.",
        ),
        field(
            "price_high_dollars",
            DOLLARS,
            "Highest trade price in the period; NULL when the period had no trades.",
        ),
        field(
            "price_low_dollars",
            DOLLARS,
            "Lowest trade price in the period; NULL when the period had no trades.",
        ),
        field(
            "price_close_dollars",
            DOLLARS,
            "Last trade price in the period; NULL when the period had no trades.",
        ),
        field("yes_bid_open_dollars", DOLLARS, "Best YES bid at the start of the period."),
        field("yes_bid_high_dollars", DOLLARS, "Highest best-YES-bid seen during the period."),
        field("yes_bid_low_dollars", DOLLARS, "Lowest best-YES-bid seen during the period."),
        field("yes_bid_close_dollars", DOLLARS, "Best YES bid at the end of the period."),
        field("yes_ask_open_dollars", DOLLARS, "Best YES ask at the start of the period."),
        field("yes_ask_high_dollars", DOLLARS, "Highest best-YES-ask seen during the period."),
        field("yes_ask_low_dollars", DOLLARS, "Lowest best-YES-ask seen during the period."),
        field("yes_ask_close_dollars", DOLLARS, "Best YES ask at the end of the period."),
    ]
)

#: The public trade tape. Each row is one executed trade; ``taker_side`` is the
#: side the aggressor took, and the two price columns are the same trade quoted
#: from each side of the contract.
TRADE_SCHEMA = pa.schema(
    [
        field("trade_id", pa.string(), "Kalshi's unique identifier for this execution."),
        field("ticker", pa.string(), "Market the trade executed on."),
        field("created_time", TIMESTAMP, "When the trade executed; the cursor to poll on with min_ts."),
        field("taker_side", pa.string(), "Contract side the aggressor bought: 'yes' or 'no'."),
        field("taker_outcome_side", pa.string(), "Outcome the aggressor took on, as Kalshi labels it."),
        field("taker_book_side", pa.string(), "Book side the aggressor hit: 'bid' or 'ask'."),
        field(
            "is_block_trade",
            pa.bool_(),
            "Whether this was a negotiated block trade rather than a book execution.",
        ),
        field(
            "yes_price_dollars", DOLLARS, "Execution price quoted from the YES side, in dollars per contract."
        ),
        field("no_price_dollars", DOLLARS, "The same execution quoted from the NO side; the two sum to 1."),
        field("count_fp", COUNT, "Contracts exchanged in this trade."),
    ]
)

#: Events group the markets under a series (one strike date, many strikes).
#: ``settlement_sources`` stays nested — it is a genuine list per event, and
#: flattening it would fan every event out into one row per source.
EVENT_SCHEMA = pa.schema(
    [
        field(
            "event_ticker",
            pa.string(),
            "Unique event ticker; the value markets() accepts as its event_ticker filter.",
        ),
        field("series_ticker", pa.string(), "Series this event belongs to."),
        field("title", pa.string(), "Question the event asks, e.g. 'BTC price on Sep 4, 2026 at 5pm EDT?'."),
        field("sub_title", pa.string(), "Short form of the event's resolution time."),
        field("category", pa.string(), "Kalshi's top-level category, e.g. 'Crypto' or 'Politics'."),
        field("collateral_return_type", pa.string(), "How collateral is returned when the event resolves."),
        field(
            "mutually_exclusive", pa.bool_(), "Whether exactly one market under this event can settle YES."
        ),
        field("strike_date", TIMESTAMP, "When the event's outcome is determined."),
        field(
            "strike_period", pa.string(), "Period label used instead of a strike date for recurring events."
        ),
        field(
            "available_on_brokers",
            pa.bool_(),
            "Whether the event is offered through Kalshi's broker partners.",
        ),
        field("last_updated_ts", TIMESTAMP, "When Kalshi last modified this event's metadata."),
        field(
            "settlement_sources",
            pa.list_(pa.struct([("name", pa.string()), ("url", pa.string())])),
            "Sources Kalshi settles the event against, each a {name, url} struct.",
        ),
    ]
)

#: One row per exchange index. Kalshi runs several trading venues under one
#: exchange (Default, Combos, Crypto, sports), and they open and close
#: independently, so "is the exchange open" is a per-index question.
EXCHANGE_STATUS_SCHEMA = pa.schema(
    [
        field(
            "exchange_index",
            pa.int64(),
            "Kalshi's numeric id for this trading venue (0 = Default, 1 = Combos, "
            "2 = Crypto, ...); a stable identifier, not a count or an ordering.",
        ),
        field("description", pa.string(), "Human label for the venue, e.g. 'Default', 'Crypto'."),
        field("exchange_active", pa.bool_(), "Whether this venue is up at all."),
        field("trading_active", pa.bool_(), "Whether orders can be placed on this venue right now."),
        field(
            "intra_exchange_transfers_active",
            pa.bool_(),
            "Whether positions can be transferred within this venue.",
        ),
        field(
            "exchange_active_overall",
            pa.bool_(),
            "The exchange-wide flag, repeated on every row for a filter that ignores venues.",
        ),
        field(
            "trading_active_overall",
            pa.bool_(),
            "The exchange-wide trading flag, repeated on every row.",
        ),
    ]
)

#: Descriptive metadata for one event: the sources it settles against and the
#: images Kalshi shows for it. Separate from `events()` because it is a
#: different endpoint and a different shape — one row per settlement source.
EVENT_METADATA_SCHEMA = pa.schema(
    [
        field("event_ticker", pa.string(), "Event this metadata describes."),
        field("settlement_source_name", pa.string(), "Name of a source the event settles against."),
        field("settlement_source_url", pa.string(), "Link to that source."),
        field("image_url", pa.string(), "Event image Kalshi displays."),
        field("featured_image_url", pa.string(), "Larger featured image, when Kalshi has one."),
    ]
)

SERIES_SCHEMA = pa.schema(
    [
        field(
            "ticker",
            pa.string(),
            "Unique series ticker; the key markets(), events() and candlesticks() take.",
        ),
        field("title", pa.string(), "Human-readable name of the series, e.g. 'Bitcoin price'."),
        field(
            "category", pa.string(), "Kalshi's top-level category, e.g. 'Crypto', 'Politics' or 'Economics'."
        ),
        field(
            "frequency", pa.string(), "How often new events open under this series, e.g. 'daily' or 'weekly'."
        ),
        field("fee_type", pa.string(), "Fee schedule this series trades under."),
        field(
            "fee_multiplier",
            pa.int64(),
            "Dimensionless multiplier applied to the base trading fee for this series "
            "(1 = the standard fee; higher values scale it up).",
        ),
        field("contract_url", pa.string(), "Link to the contract specification on kalshi.com."),
        field("contract_terms_url", pa.string(), "Link to the full legal terms for the contract."),
        field("tags", pa.list_(pa.string()), "Kalshi's own free-form topic labels for this series."),
        field("last_updated_ts", TIMESTAMP, "When Kalshi last modified this series definition."),
    ]
)


def flatten_candlesticks(ticker: str, candles: Sequence[dict[str, Any]]) -> list[dict[str, Any]]:
    """Flatten Kalshi's nested candlestick OHLC structs into flat rows.

    ``price`` arrives as ``{}`` for a period with no trades, so every nested
    lookup tolerates a missing struct and yields NULL rather than raising.
    """

    def ohlc(candle: dict[str, Any], group: str) -> dict[str, Any]:
        block = candle.get(group) or {}
        # Live candles use ``close_dollars``; the /historical archive uses bare ``close``
        # (same units, dollars).
        return {
            f"{group}_{k}_dollars": block.get(f"{k}_dollars", block.get(k))
            for k in ("open", "high", "low", "close")
        }

    rows: list[dict[str, Any]] = []
    for candle in candles:
        row: dict[str, Any] = {
            "ticker": ticker,
            "end_period_ts": candle.get("end_period_ts"),
            "volume_fp": candle.get("volume_fp", candle.get("volume")),
            "open_interest_fp": candle.get("open_interest_fp", candle.get("open_interest")),
        }
        for group in ("price", "yes_bid", "yes_ask"):
            row.update(ohlc(candle, group))
        rows.append(row)
    return rows


def flatten_orderbook(ticker: str, book: dict[str, Any]) -> list[dict[str, Any]]:
    """Flatten ``orderbook_fp`` into one row per (side, price level).

    Kalshi nests levels as ``{"yes_dollars": [[price, count], ...], "no_dollars": ...}``;
    an absent side simply contributes no rows.
    """
    rows: list[dict[str, Any]] = []
    for key, side in (("yes_dollars", "yes"), ("no_dollars", "no")):
        for level in book.get(key) or []:
            if not level:
                continue
            price = level[0]
            count = level[1] if len(level) > 1 else None
            rows.append({"ticker": ticker, "side": side, "price_dollars": price, "count_fp": count})
    return rows


def flatten_exchange_status(payload: dict[str, Any]) -> list[dict[str, Any]]:
    """Flatten the exchange status into one row per trading venue.

    The payload carries exchange-wide flags alongside a list of per-index
    statuses. The wide flags are repeated on every row so a query can ask
    "is trading open" without knowing the venue layout.
    """
    overall = {
        "exchange_active_overall": payload.get("exchange_active"),
        "trading_active_overall": payload.get("trading_active"),
    }
    indexes = payload.get("exchange_index_statuses") or []
    if not indexes:
        # An exchange with no per-index breakdown still has an answer.
        return [
            {
                **overall,
                "exchange_active": payload.get("exchange_active"),
                "trading_active": payload.get("trading_active"),
                "intra_exchange_transfers_active": payload.get("intra_exchange_transfers_active"),
            }
        ]
    return [{**index, **overall} for index in indexes]


def flatten_event_metadata(event_ticker: str, payload: dict[str, Any]) -> list[dict[str, Any]]:
    """One row per settlement source, carrying the event's images alongside.

    An event with no declared sources still yields one row, so a lookup by
    ticker always returns its images rather than nothing.
    """
    images = {
        "event_ticker": event_ticker,
        "image_url": payload.get("image_url"),
        "featured_image_url": payload.get("featured_image_url"),
    }
    sources = payload.get("settlement_sources") or []
    if not sources:
        return [images]
    return [
        {**images, "settlement_source_name": s.get("name"), "settlement_source_url": s.get("url")}
        for s in sources
    ]


#: Archived markets carry everything a live market does, plus what the contract
#: actually paid out. Derived from MARKET_SCHEMA rather than restated, so a
#: column documented once stays documented in both.
HISTORICAL_MARKET_SCHEMA = pa.schema(
    [
        *MARKET_SCHEMA,
        field(
            "settlement_value_dollars",
            DOLLARS,
            "What one contract paid at settlement, in dollars (1 for the winning side, 0 "
            "for the losing one; a scalar market can settle in between).",
        ),
    ]
)

#: The live/archive boundary, one row. Four timestamps rather than one because
#: Kalshi archives each kind of data on its own schedule.
HISTORICAL_CUTOFF_SCHEMA = pa.schema(
    [
        field(
            "market_settled_ts",
            TIMESTAMP,
            "Markets that settled before this are in the archive, not in markets().",
        ),
        field(
            "trades_created_ts",
            TIMESTAMP,
            "Trades executed before this are in the archive, not in trades().",
        ),
        field(
            "orders_updated_ts",
            TIMESTAMP,
            "Order archive boundary. Informational here: this worker exposes no order data.",
        ),
        field(
            "market_positions_last_updated_ts",
            TIMESTAMP,
            "Position archive boundary. Informational here: this worker exposes no positions.",
        ),
    ]
)


# ---------------------------------------------------------------------------
# Perps (margin) account — the margin_* functions
# ---------------------------------------------------------------------------

#: Account money. Kalshi's spec says responses "emit up to 6" decimal places
#: (balances arrive as "1090.356500"), and :func:`fits_decimal` would NULL a
#: 6dp value in the 4dp :data:`DOLLARS` rather than round it.
ACCOUNT_DOLLARS = pa.decimal128(20, 6)

_SUBACCOUNT = field(
    "subaccount",
    pa.int32(),
    "Subaccount number: 0 is the primary (cross) account, 1-63 numbered subaccounts; "
    "an isolated position has its own.",
)
_SUBACCOUNT_TYPE = field(
    "subaccount_type",
    pa.string(),
    "How the subaccount is margined: 'cross', 'isolated', 'auto_rebalance' or 'managed_isolated'.",
)
_PER_CONTRACT = (
    " Per contract, as Kalshi quotes it: divide by the contract size (e.g. 0.001 oz for KXGOLDPERP, "
    "0.0001 BTC for KXBTCPERP) for a per-unit price."
)

MARGIN_POSITION_SCHEMA = pa.schema(
    [
        _SUBACCOUNT,
        _SUBACCOUNT_TYPE,
        field("market_ticker", pa.string(), "Perp market ticker, e.g. 'KXGOLDPERP'."),
        field("position", COUNT, "Signed contract count: positive = long, negative = short."),
        field(
            "entry_price",
            ACCOUNT_DOLLARS,
            "Weighted average entry price of the open position." + _PER_CONTRACT,
        ),
        field(
            "unrealized_pnl", ACCOUNT_DOLLARS, "Mark-to-market unrealized P&L in dollars (excludes funding)."
        ),
        field(
            "margin_used",
            ACCOUNT_DOLLARS,
            "Maintenance-margin capital used by this position; NULL when it is hedged within a portfolio.",
        ),
        field(
            "fees",
            ACCOUNT_DOLLARS,
            "Fees accumulated over the life of the current open position, in dollars.",
        ),
        field("roe", pa.float64(), "Return on equity, percent: unrealized_pnl / margin_used * 100."),
        field("is_portfolio", pa.bool_(), "True when the position is margined as part of a portfolio."),
    ]
)

MARGIN_BALANCE_SCHEMA = pa.schema(
    [
        _SUBACCOUNT,
        _SUBACCOUNT_TYPE,
        field(
            "account_equity",
            ACCOUNT_DOLLARS,
            "Equity of this subaccount in dollars: cash plus position value.",
        ),
        field(
            "position_value",
            ACCOUNT_DOLLARS,
            "Mark-to-market value of the subaccount's open positions (negative for shorts).",
        ),
        field("initial_margin", ACCOUNT_DOLLARS, "Initial margin requirement in dollars."),
        field(
            "maintenance_margin",
            ACCOUNT_DOLLARS,
            "Maintenance margin requirement in dollars; equity below it is liquidated.",
        ),
        field(
            "resting_orders_margin",
            ACCOUNT_DOLLARS,
            "Margin locked by resting orders (0 unless Kalshi computed it).",
        ),
        field("available_balance", ACCOUNT_DOLLARS, "Available balance (0 unless Kalshi computed it)."),
        field(
            "settled_funds",
            ACCOUNT_DOLLARS,
            "Account-wide settled funds, repeated on every row; NULL for a subaccount-restricted key.",
        ),
    ]
)

MARGIN_RISK_SCHEMA = pa.schema(
    [
        _SUBACCOUNT,
        _SUBACCOUNT_TYPE,
        field("market_ticker", pa.string(), "Perp market ticker."),
        field("position", COUNT, "Signed contract count: positive = long, negative = short."),
        field("mark_price", ACCOUNT_DOLLARS, "Current mark price." + _PER_CONTRACT),
        field("position_notional", ACCOUNT_DOLLARS, "Position notional in dollars."),
        field(
            "maintenance_margin_required",
            ACCOUNT_DOLLARS,
            "Maintenance margin this position needs, in dollars.",
        ),
        field("position_leverage", pa.float64(), "Notional over the margin backing this position."),
        field(
            "estimated_liquidation_price",
            ACCOUNT_DOLLARS,
            "Kalshi's estimated liquidation mark." + _PER_CONTRACT,
        ),
        field("is_portfolio", pa.bool_(), "True when the position is margined as part of a portfolio."),
        field("account_leverage", pa.float64(), "Account-wide leverage, repeated on every row."),
        field(
            "total_position_notional",
            ACCOUNT_DOLLARS,
            "Account-wide position notional, repeated on every row.",
        ),
        field(
            "total_maintenance_margin",
            ACCOUNT_DOLLARS,
            "Account-wide maintenance margin, repeated on every row.",
        ),
    ]
)

MARGIN_FUNDING_SCHEMA = pa.schema(
    [
        field("market_ticker", pa.string(), "Perp market ticker."),
        field("funding_time", TIMESTAMP, "When the funding payment was applied."),
        field("funding_rate", pa.float64(), "Funding rate for the period; positive means longs paid shorts."),
        field("mark_price", ACCOUNT_DOLLARS, "Mark price at funding time." + _PER_CONTRACT),
        field(
            "funding_amount",
            ACCOUNT_DOLLARS,
            "Dollars paid or received by you: positive = received, negative = paid.",
        ),
        field("quantity", COUNT, "Signed position size in contracts at funding time."),
        field("subaccount", pa.int32(), "Subaccount the payment was booked to."),
        _SUBACCOUNT_TYPE,
    ]
)


MARGIN_FILL_SCHEMA = pa.schema(
    [
        field("fill_id", pa.string(), "Unique id of this fill."),
        field("order_id", pa.string(), "Order the fill belongs to; one order can fill in several pieces."),
        field("ticker", pa.string(), "Perp market ticker."),
        field("created_time", TIMESTAMP, "When the fill happened."),
        field("side", pa.string(), "Book side of your order: 'bid' (you bought) or 'ask' (you sold)."),
        field(
            "action",
            pa.string(),
            "'buy' for a bid fill, 'sell' for an ask fill. Derived, not in the payload.",
        ),
        field("count", COUNT, "Contracts filled."),
        field("price", ACCOUNT_DOLLARS, "Fill price." + _PER_CONTRACT),
        field(
            "entry_price",
            ACCOUNT_DOLLARS,
            "Your position's entry price used for this fill's realized P&L." + _PER_CONTRACT,
        ),
        field("realized_pnl", ACCOUNT_DOLLARS, "P&L this fill realized, in dollars, before fees."),
        field("fee", ACCOUNT_DOLLARS, "Fee charged on this fill, in dollars."),
        field("is_taker", pa.bool_(), "True when this fill took liquidity."),
        field("order_source", pa.string(), "'user' or 'system' (e.g. a liquidation), when Kalshi says."),
    ]
)


def flatten_margin_fills(rows: Sequence[dict[str, Any]]) -> list[dict[str, Any]]:
    """Kalshi's ``MarginFill`` rows; ``fees`` becomes ``fee`` and the book side gets a buy/sell action."""
    return [
        {
            **row,
            "action": {"bid": "buy", "ask": "sell"}.get(row.get("side") or ""),
            "fee": row.get("fees"),
        }
        for row in rows
    ]


def flatten_margin_balance(payload: dict[str, Any]) -> list[dict[str, Any]]:
    """One row per subaccount, with the account-wide settled funds on each."""
    settled = payload.get("settled_funds")
    return [{**row, "settled_funds": settled} for row in payload.get("subaccount_balances") or []]


def flatten_margin_risk(payload: dict[str, Any]) -> list[dict[str, Any]]:
    """One row per position, with the account-level totals repeated on each."""
    totals = {
        "account_leverage": payload.get("account_leverage"),
        "total_position_notional": payload.get("total_position_notional"),
        "total_maintenance_margin": payload.get("total_maintenance_margin"),
    }
    return [{**row, **totals} for row in payload.get("positions") or []]


def flatten_margin_funding(rows: Sequence[dict[str, Any]]) -> list[dict[str, Any]]:
    """Kalshi names the subaccount ``subaccount_number`` here and ``subaccount`` elsewhere; unify it."""
    return [{**row, "subaccount": row.get("subaccount_number")} for row in rows]


# --------------------------------------------------------------------------
# Event-contract portfolio (your own positions, fills, settlements, balance)
# --------------------------------------------------------------------------
#
# Kalshi sends these as fixed-point strings with unit suffixes (``position_fp``,
# ``market_exposure_dollars``) and, in a few places, integer cents. The flatten
# functions below rename them to the plain column names and convert cents to
# dollars, so every money column here is in dollars.

_SIGNED_POSITION = "Signed contract count: positive = YES held, negative = NO held (Kalshi's convention)."

PORTFOLIO_POSITION_SCHEMA = pa.schema(
    [
        field("ticker", pa.string(), "Market ticker, e.g. 'KXAAAGASW-26NOV23-3.6400'."),
        field(
            "event_ticker",
            pa.string(),
            "Event the market belongs to: the ticker without its last segment. Derived, not in the payload.",
        ),
        field("position", COUNT, _SIGNED_POSITION),
        field("side", pa.string(), "'yes', 'no' or 'flat', from the sign of position."),
        field("contracts", COUNT, "Absolute number of contracts held."),
        field("market_exposure", ACCOUNT_DOLLARS, "Cost basis of the open position, in dollars."),
        field(
            "total_traded", ACCOUNT_DOLLARS, "Dollar value traded in this market over the position's life."
        ),
        field("realized_pnl", ACCOUNT_DOLLARS, "Realized profit and loss in dollars, before fees."),
        field("fees_paid", ACCOUNT_DOLLARS, "Fees paid on this market, in dollars."),
        field("last_updated", TIMESTAMP, "When Kalshi last changed this position."),
    ]
)

PORTFOLIO_FILL_SCHEMA = pa.schema(
    [
        field("fill_id", pa.string(), "Unique id of this fill."),
        field("order_id", pa.string(), "Order the fill belongs to; one order can fill in several pieces."),
        field("trade_id", pa.string(), "Exchange trade id."),
        field("ticker", pa.string(), "Market ticker."),
        field("created_time", TIMESTAMP, "When the fill happened."),
        field("side", pa.string(), "Contract side bought or sold: 'yes' or 'no'."),
        field("action", pa.string(), "'buy' or 'sell'."),
        field("count", COUNT, "Contracts filled."),
        field(
            "price", DOLLARS, "Price per contract of the side traded (yes_price for YES, no_price for NO)."
        ),
        field("yes_price", DOLLARS, "YES price of the fill, dollars per contract."),
        field("no_price", DOLLARS, "NO price of the fill, dollars per contract (1 - yes_price)."),
        field("fee", ACCOUNT_DOLLARS, "Fee charged on this fill, in dollars."),
        field("is_taker", pa.bool_(), "True when this fill took liquidity."),
        field("subaccount", pa.int32(), "Subaccount the fill was booked to."),
    ]
)

PORTFOLIO_SETTLEMENT_SCHEMA = pa.schema(
    [
        field("ticker", pa.string(), "Market ticker."),
        field("event_ticker", pa.string(), "Event ticker."),
        field("settled_time", TIMESTAMP, "When the market settled."),
        field("market_result", pa.string(), "Outcome: 'yes', 'no' (or 'void'/'scalar' where applicable)."),
        field("yes_count", COUNT, "YES contracts held at settlement."),
        field("no_count", COUNT, "NO contracts held at settlement."),
        field(
            "yes_total_cost", ACCOUNT_DOLLARS, "What the YES contracts held at settlement cost, in dollars."
        ),
        field("no_total_cost", ACCOUNT_DOLLARS, "What the NO contracts held at settlement cost, in dollars."),
        field(
            "revenue", ACCOUNT_DOLLARS, "Paid out at settlement, in dollars (Kalshi sends cents; converted)."
        ),
        field("fee", ACCOUNT_DOLLARS, "Fees attributed to this market, in dollars."),
        field(
            "pnl",
            ACCOUNT_DOLLARS,
            "revenue - yes_total_cost - no_total_cost - fee. Derived, not in the payload; NULL when both "
            "YES and NO were held (paired contracts pay out outside this row).",
        ),
    ]
)

PORTFOLIO_BALANCE_SCHEMA = pa.schema(
    [
        field("balance", ACCOUNT_DOLLARS, "Cash available, in dollars."),
        field("portfolio_value", ACCOUNT_DOLLARS, "Current value of open positions, in dollars."),
        field("updated", TIMESTAMP, "When Kalshi computed the balance."),
    ]
)


def _cents(value: Any) -> Decimal | None:
    """Integer cents (or a numeric string of them) as dollars; None when unparseable."""
    parsed = to_decimal(value)
    return None if parsed is None else parsed / 100


def flatten_portfolio_positions(rows: Sequence[dict[str, Any]]) -> list[dict[str, Any]]:
    """Kalshi's ``market_positions`` rows, renamed and with side/contracts derived from the signed count."""
    out = []
    for row in rows:
        position = to_decimal(row.get("position_fp", row.get("position")))
        ticker = row.get("ticker")
        out.append(
            {
                "ticker": ticker,
                "event_ticker": ticker.rsplit("-", 1)[0]
                if isinstance(ticker, str) and "-" in ticker
                else None,
                "position": position,
                "side": None
                if position is None
                else ("yes" if position > 0 else "no" if position < 0 else "flat"),
                "contracts": None if position is None else abs(position),
                "market_exposure": row.get("market_exposure_dollars"),
                "total_traded": row.get("total_traded_dollars"),
                "realized_pnl": row.get("realized_pnl_dollars"),
                "fees_paid": row.get("fees_paid_dollars"),
                "last_updated": row.get("last_updated_ts"),
            }
        )
    return out


def flatten_portfolio_fills(rows: Sequence[dict[str, Any]]) -> list[dict[str, Any]]:
    """Fills renamed to plain columns; ``price`` is the price of the side actually traded."""
    out = []
    for row in rows:
        yes, no = row.get("yes_price_dollars"), row.get("no_price_dollars")
        out.append(
            {
                "fill_id": row.get("fill_id"),
                "order_id": row.get("order_id"),
                "trade_id": row.get("trade_id"),
                "ticker": row.get("ticker") or row.get("market_ticker"),
                "created_time": row.get("created_time") or row.get("ts"),
                "side": row.get("side"),
                "action": row.get("action"),
                "count": row.get("count_fp", row.get("count")),
                "price": no if row.get("side") == "no" else yes,
                "yes_price": yes,
                "no_price": no,
                "fee": row.get("fee_cost"),
                "is_taker": row.get("is_taker"),
                "subaccount": row.get("subaccount_number"),
            }
        )
    return out


def flatten_portfolio_settlements(rows: Sequence[dict[str, Any]]) -> list[dict[str, Any]]:
    """Settlements renamed, ``revenue`` converted from cents, and P&L derived."""
    out = []
    for row in rows:
        revenue = _cents(row.get("revenue"))
        yes_cost = to_decimal(row.get("yes_total_cost_dollars"))
        no_cost = to_decimal(row.get("no_total_cost_dollars"))
        fee = to_decimal(row.get("fee_cost"))
        parts = (revenue, yes_cost, no_cost, fee)
        yes_n = to_decimal(row.get("yes_count_fp", row.get("yes_count")))
        no_n = to_decimal(row.get("no_count_fp", row.get("no_count")))
        paired = None if yes_n is None or no_n is None else min(yes_n, no_n)
        out.append(
            {
                "ticker": row.get("ticker"),
                "event_ticker": row.get("event_ticker"),
                "settled_time": row.get("settled_time"),
                "market_result": row.get("market_result"),
                "yes_count": row.get("yes_count_fp", row.get("yes_count")),
                "no_count": row.get("no_count_fp", row.get("no_count")),
                "yes_total_cost": yes_cost,
                "no_total_cost": no_cost,
                "revenue": revenue,
                "fee": fee,
                # Held both sides: YES/NO pairs pay out outside this row (verified live 2026-11-18: a paired
                # market showed revenue 0), so a P&L derived from it would be wrong. Leave it NULL.
                "pnl": None
                if any(p is None for p in parts) or (paired is not None and paired > 0)
                else revenue - yes_cost - no_cost - fee,  # type: ignore[operator]
            }
        )
    return out


def flatten_portfolio_balance(payload: dict[str, Any]) -> list[dict[str, Any]]:
    """One row. ``balance_dollars`` is preferred; ``balance`` and ``portfolio_value`` are cents."""
    balance = payload.get("balance_dollars")
    return [
        {
            "balance": balance if balance is not None else _cents(payload.get("balance")),
            "portfolio_value": _cents(payload.get("portfolio_value")),
            "updated": payload.get("updated_ts"),
        }
    ]
