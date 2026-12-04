"""Your own Kalshi perps (margin) account: positions, balance, risk, funding paid.

These are the only functions in the worker that need credentials. Each one is a
signed ``GET`` of a fixed, allowlisted path (:data:`vgi_kalshi.kalshi_api.ACCOUNT_PATHS`)
and returns data about the key holder only; nothing here can place, amend or
cancel an order or move money. Kalshi lets an API key be created read-only, and
that is the right kind to give this worker.

Nothing is cached. Account state is exactly the thing that must never be served
stale: a position that was liquidated five minutes ago must not still appear.

Prices are per contract, as Kalshi quotes them. A KXGOLDPERP contract is 0.001
troy ounce, so ``entry_price`` 3.8643 is $3,864.30/oz; divide by the contract
size to get a per-unit price.
"""

from __future__ import annotations

from dataclasses import dataclass
from datetime import UTC, date, datetime, timedelta
from typing import Annotated, Any, ClassVar

import pyarrow as pa
from vgi.arguments import Arg, SecretLookupEntry
from vgi.invocation import BindResponse
from vgi.metadata import FunctionExample
from vgi.table_function import BindParams, ProcessParams, TableFunctionGenerator, init_single_worker
from vgi_rpc.rpc import OutputCollector

from vgi_kalshi import auth
from vgi_kalshi import kalshi_api as api
from vgi_kalshi.meta import docs, examples
from vgi_kalshi.paging import PagedScanState, _frozen_query
from vgi_kalshi.pushdown import build_filtered
from vgi_kalshi.schemas import (
    MARGIN_BALANCE_SCHEMA,
    MARGIN_FILL_SCHEMA,
    MARGIN_FUNDING_SCHEMA,
    MARGIN_POSITION_SCHEMA,
    MARGIN_RISK_SCHEMA,
    PORTFOLIO_BALANCE_SCHEMA,
    PORTFOLIO_FILL_SCHEMA,
    PORTFOLIO_POSITION_SCHEMA,
    PORTFOLIO_SETTLEMENT_SCHEMA,
    batch_from_rows,
    flatten_margin_balance,
    flatten_margin_fills,
    flatten_margin_funding,
    flatten_margin_risk,
    flatten_portfolio_balance,
    flatten_portfolio_fills,
    flatten_portfolio_positions,
    flatten_portfolio_settlements,
)

#: Shared by every account function's documentation.
_KEY_NOTE = (
    "\n\n### Credentials\n\n"
    "Reads **your own** account, so it needs a `kalshi` secret. RSA and Ed25519 keys both work; "
    "create the key read-only in Kalshi's API key settings.\n\n"
    "```sql\nCREATE SECRET (TYPE kalshi, key_id '...',\n"
    "    private_key '-----BEGIN PRIVATE KEY-----...');\n```\n\n"
    "Without a secret the call fails rather than returning an empty result, so a missing key cannot "
    "read as a flat account."
)
_PER_CONTRACT_NOTE = (
    "\n\n### Units\n\nPrices are per contract, as Kalshi quotes them: KXGOLDPERP is 0.001 oz and "
    "KXBTCPERP 0.0001 BTC per contract, so divide by the contract size for a per-unit price."
)


def _credentials(params: Any, function: str) -> auth.Credentials:
    """This call's credentials; an account read never goes out unsigned."""
    credentials = auth.for_call(params.secrets, params.attach_opaque_data)
    if credentials is None:
        raise api.KalshiCredentialsRequired(function)
    return credentials


def _subaccount(value: int) -> int | None:
    """-1 is the "not supplied" sentinel: every subaccount."""
    return None if value < 0 else value


@dataclass(slots=True, frozen=True, kw_only=True)
class MarginPositionsArgs:
    """``margin_positions()`` with optional market and subaccount filters."""

    ticker: Annotated[
        str, Arg("ticker", doc="Only this perp market, e.g. 'KXGOLDPERP' (default: all)", default="")
    ] = ""
    subaccount: Annotated[
        int, Arg("subaccount", doc="Only this subaccount number (default -1: all)", default=-1, ge=-1, le=255)
    ] = -1


@init_single_worker
class MarginPositionsFunction(TableFunctionGenerator[MarginPositionsArgs, None]):
    """Open perps positions in the key holder's account."""

    FIXED_SCHEMA: ClassVar[pa.Schema] = MARGIN_POSITION_SCHEMA

    class Meta:
        name = "margin_positions"
        description = (
            "Your open Kalshi perps positions: size, entry, unrealized P&L, margin, fees (needs an API key)"
        )
        categories = ["account"]
        required_secrets = [SecretLookupEntry(secret_type=auth.SECRET_TYPE)]
        projection_pushdown = True
        tags = docs(
            category="account",
            result_schema=MARGIN_POSITION_SCHEMA,
            llm=(
                "The caller's own open perpetual-futures positions on Kalshi, one row per position: signed "
                "size (negative = short), entry price, unrealized P&L, maintenance margin used and fees. "
                "Requires a `kalshi` API-key secret. Join to `margin_risk()` on (subaccount, market_ticker) "
                "for the liquidation price, and to `margin_funding_history()` for funding paid or received."
            ),
            md=(
                "Your open Kalshi perps positions, across every subaccount, including isolated ones. "
                "An isolated position lives in its own subaccount, so the subaccount number identifies it."
                + _PER_CONTRACT_NOTE
                + _KEY_NOTE
            ),
            example_queries=examples(
                (
                    "Every open perps position",
                    (
                        "SELECT market_ticker, subaccount_type, position, entry_price, unrealized_pnl "
                        "FROM kalshi.main.margin_positions()"
                    ),
                ),
                (
                    "Open perps positions with per-ounce entry for gold",
                    "SELECT market_ticker, position, entry_price / 0.001 AS entry_per_oz, "
                    "unrealized_pnl, fees "
                    "FROM kalshi.main.margin_positions(ticker => 'KXGOLDPERP')",
                ),
            ),
        )
        examples = [
            FunctionExample(
                sql=(
                    "SELECT market_ticker, subaccount_type, position, entry_price, unrealized_pnl "
                    "FROM kalshi.main.margin_positions()"
                ),
                description="Every open perps position",
            ),
        ]

    @classmethod
    def on_bind(cls, params: BindParams[MarginPositionsArgs]) -> BindResponse:
        return BindResponse(output_schema=cls.FIXED_SCHEMA)

    @classmethod
    def process(cls, params: ProcessParams[MarginPositionsArgs], state: None, out: OutputCollector) -> None:
        rows = api.margin_positions(
            ticker=params.args.ticker or None,
            subaccount=_subaccount(params.args.subaccount),
            credentials=_credentials(params, "margin_positions"),
        )
        out.emit(batch_from_rows(rows, params.output_schema))
        out.finish()


@init_single_worker
class MarginBalanceFunction(TableFunctionGenerator[None, None]):
    """Cash, equity and margin per subaccount."""

    FIXED_SCHEMA: ClassVar[pa.Schema] = MARGIN_BALANCE_SCHEMA

    class Meta:
        name = "margin_balance"
        description = (
            "Your Kalshi perps balance per subaccount: equity, initial and maintenance margin "
            "(needs an API key)"
        )
        categories = ["account"]
        required_secrets = [SecretLookupEntry(secret_type=auth.SECRET_TYPE)]
        projection_pushdown = True
        tags = docs(
            category="account",
            result_schema=MARGIN_BALANCE_SCHEMA,
            llm=(
                "The caller's Kalshi perps balance, one row per subaccount: account equity, position value, "
                "initial and maintenance margin. Equity falling to maintenance margin means liquidation. "
                "Requires a `kalshi` API-key secret."
            ),
            md=(
                "Your Kalshi perps balance, one row per subaccount (the primary cross account is "
                "subaccount 0; each isolated position has its own). `settled_funds` is account-wide "
                "and repeated on every row." + _KEY_NOTE
            ),
            example_queries=examples(
                (
                    "Equity and maintenance margin per subaccount",
                    (
                        "SELECT subaccount, subaccount_type, account_equity, maintenance_margin "
                        "FROM kalshi.main.margin_balance()"
                    ),
                ),
                (
                    "Equity and margin headroom per subaccount",
                    "SELECT subaccount, subaccount_type, account_equity, maintenance_margin, "
                    "account_equity - maintenance_margin AS headroom FROM kalshi.main.margin_balance()",
                ),
            ),
        )
        examples = [
            FunctionExample(
                sql=(
                    "SELECT subaccount, subaccount_type, account_equity, maintenance_margin "
                    "FROM kalshi.main.margin_balance()"
                ),
                description="Equity and maintenance margin per subaccount",
            ),
        ]

    @classmethod
    def on_bind(cls, params: BindParams[None]) -> BindResponse:
        return BindResponse(output_schema=cls.FIXED_SCHEMA)

    @classmethod
    def process(cls, params: ProcessParams[None], state: None, out: OutputCollector) -> None:
        payload = api.margin_balance(credentials=_credentials(params, "margin_balance"))
        out.emit(batch_from_rows(flatten_margin_balance(payload), params.output_schema))
        out.finish()


@init_single_worker
class MarginRiskFunction(TableFunctionGenerator[None, None]):
    """Leverage and Kalshi's estimated liquidation price, per position."""

    FIXED_SCHEMA: ClassVar[pa.Schema] = MARGIN_RISK_SCHEMA

    class Meta:
        name = "margin_risk"
        description = (
            "Your Kalshi perps leverage and estimated liquidation price per position (needs an API key)"
        )
        categories = ["account"]
        required_secrets = [SecretLookupEntry(secret_type=auth.SECRET_TYPE)]
        projection_pushdown = True
        tags = docs(
            category="account",
            result_schema=MARGIN_RISK_SCHEMA,
            llm=(
                "Per-position risk for the caller's Kalshi perps: mark, notional, maintenance margin "
                "required, leverage and Kalshi's own estimated liquidation price, plus account-wide "
                "totals on every row. The way to answer 'how far is my position from liquidation'. "
                "Requires a `kalshi` API-key secret."
            ),
            md=(
                "Kalshi's risk view of each open position. `estimated_liquidation_price` is Kalshi's "
                "estimate; "
                "it moves as funding and P&L change the position's equity." + _PER_CONTRACT_NOTE + _KEY_NOTE
            ),
            example_queries=examples(
                (
                    "Leverage and liquidation price per position",
                    (
                        "SELECT market_ticker, position_leverage, estimated_liquidation_price "
                        "FROM kalshi.main.margin_risk()"
                    ),
                ),
                (
                    "Distance to liquidation for each position",
                    "SELECT market_ticker, mark_price, estimated_liquidation_price, "
                    "estimated_liquidation_price / mark_price - 1 AS move_to_liquidation "
                    "FROM kalshi.main.margin_risk()",
                ),
            ),
        )
        examples = [
            FunctionExample(
                sql=(
                    "SELECT market_ticker, position_leverage, estimated_liquidation_price "
                    "FROM kalshi.main.margin_risk()"
                ),
                description="Leverage and liquidation price per position",
            ),
        ]

    @classmethod
    def on_bind(cls, params: BindParams[None]) -> BindResponse:
        return BindResponse(output_schema=cls.FIXED_SCHEMA)

    @classmethod
    def process(cls, params: ProcessParams[None], state: None, out: OutputCollector) -> None:
        payload = api.margin_risk(credentials=_credentials(params, "margin_risk"))
        out.emit(batch_from_rows(flatten_margin_risk(payload), params.output_schema))
        out.finish()


@dataclass(slots=True, frozen=True, kw_only=True)
class MarginFundingArgs:
    """``margin_funding_history()`` over a date range, optionally one market."""

    ticker: Annotated[str, Arg("ticker", doc="Only this perp market (default: all)", default="")] = ""
    start_date: Annotated[
        str,
        Arg("start_date", doc="Inclusive UTC start date, 'YYYY-MM-DD' (default: 30 days ago)", default=""),
    ] = ""
    end_date: Annotated[
        str, Arg("end_date", doc="Inclusive UTC end date, 'YYYY-MM-DD' (default: today)", default="")
    ] = ""
    subaccount: Annotated[
        int, Arg("subaccount", doc="Only this subaccount number (default -1: all)", default=-1, ge=-1, le=255)
    ] = -1


def _date_arg(value: str, name: str, fallback: date) -> str:
    """A 'YYYY-MM-DD' argument, validated here so a typo is named rather than a bare 400."""
    if not value:
        return fallback.isoformat()
    try:
        return date.fromisoformat(value.strip()[:10]).isoformat()
    except ValueError as exc:
        raise ValueError(f"{name} must be a date like '2026-11-01', got {value!r}") from exc


@init_single_worker
class MarginFundingHistoryFunction(TableFunctionGenerator[MarginFundingArgs, None]):
    """Funding you actually paid or received, per settlement."""

    FIXED_SCHEMA: ClassVar[pa.Schema] = MARGIN_FUNDING_SCHEMA

    class Meta:
        name = "margin_funding_history"
        description = (
            "Funding your Kalshi perps positions paid or received, per settlement (needs an API key)"
        )
        categories = ["account"]
        required_secrets = [SecretLookupEntry(secret_type=auth.SECRET_TYPE)]
        projection_pushdown = True
        tags = docs(
            category="account",
            result_schema=MARGIN_FUNDING_SCHEMA,
            llm=(
                "Funding payments booked to the caller's Kalshi perps positions, one row per settlement: "
                "the rate, "
                "the mark, the position size and the dollar amount (positive = received, negative = paid). "
                "Defaults to the last 30 days; pass start_date/end_date ('YYYY-MM-DD') for another range. "
                "Requires a `kalshi` API-key secret."
            ),
            md=(
                "What funding actually did to your account, as opposed to the published rate: "
                "`funding_amount` is signed from your side, so a short collecting positive funding shows "
                "positive "
                "amounts. Dates are inclusive UTC days." + _KEY_NOTE
            ),
            example_queries=examples(
                (
                    "Gold perp funding payments, oldest first",
                    (
                        "SELECT funding_time, funding_rate, funding_amount "
                        "FROM kalshi.main.margin_funding_history(ticker => 'KXGOLDPERP') "
                        "ORDER BY funding_time"
                    ),
                ),
                (
                    "Funding received per market over the last 30 days",
                    "SELECT market_ticker, count(*) AS settlements, sum(funding_amount) AS received "
                    "FROM kalshi.main.margin_funding_history() GROUP BY market_ticker",
                ),
            ),
        )
        examples = [
            FunctionExample(
                sql=(
                    "SELECT funding_time, funding_rate, funding_amount "
                    "FROM kalshi.main.margin_funding_history(ticker => 'KXGOLDPERP') "
                    "ORDER BY funding_time"
                ),
                description="Gold perp funding payments, oldest first",
            ),
        ]

    @classmethod
    def on_bind(cls, params: BindParams[MarginFundingArgs]) -> BindResponse:
        return BindResponse(output_schema=cls.FIXED_SCHEMA)

    @classmethod
    def process(cls, params: ProcessParams[MarginFundingArgs], state: None, out: OutputCollector) -> None:
        today = datetime.now(UTC).date()
        rows = api.margin_funding_history(
            _date_arg(params.args.start_date, "start_date", today - timedelta(days=30)),
            _date_arg(params.args.end_date, "end_date", today),
            ticker=params.args.ticker or None,
            subaccount=_subaccount(params.args.subaccount),
            credentials=_credentials(params, "margin_funding_history"),
        )
        out.emit(batch_from_rows(flatten_margin_funding(rows), params.output_schema))
        out.finish()


# --------------------------------------------------------------------------
# Event-contract portfolio: positions, fills, settlements, balance
# --------------------------------------------------------------------------
#
# The same rules as the perps reads above: signed GETs of allowlisted paths, the key holder's own data,
# nothing cached. Positions, fills and settlements are cursor-paged, so they are scans (one page per
# tick, cursor in scan state) like markets(); balance is a single response.

_PORTFOLIO_NOTE = (
    "\n\n### Units\n\nMoney columns are dollars. Kalshi sends some of these as integer cents; they are "
    "converted. Counts are contracts (fixed-point, so fractional contracts are representable)."
)

_SETTLEMENT_STATUSES = ("", "all", "settled", "unsettled")


def _emit_account_page(
    params: ProcessParams[Any],
    state: PagedScanState,
    out: OutputCollector,
    *,
    path: str,
    key: str,
    query: dict[str, Any],
    function: str,
    flatten: Any,
    fixed_schema: pa.Schema,
) -> None:
    """One signed page into one batch; the cursor is remembered for the next tick."""
    if state.done:
        out.finish()
        return
    query = _frozen_query(state, query)
    rows, cursor = api.account_page(
        path,
        key,
        query,
        cursor=state.cursor or None,
        function=function,
        credentials=_credentials(params, function),
    )
    state.cursor = cursor or ""
    state.done = cursor is None
    batch, _ = build_filtered(params, flatten(rows), fixed_schema)
    out.emit(batch)


def _epoch(value: int) -> int | None:
    """0 is the "not supplied" sentinel for an epoch-second bound."""
    return value or None


@dataclass(slots=True, frozen=True, kw_only=True)
class PortfolioPositionsArgs:
    """``portfolio_positions()`` with optional market/event and settlement filters."""

    ticker: Annotated[str, Arg("ticker", doc="Only this market ticker (default: all)", default="")] = ""
    event_ticker: Annotated[
        str, Arg("event_ticker", doc="Only markets of this event, e.g. 'KXAAAGASW-26NOV23'", default="")
    ] = ""
    settlement_status: Annotated[
        str,
        Arg(
            "settlement_status",
            doc="'unsettled' (Kalshi's default), 'settled' or 'all'",
            default="",
        ),
    ] = ""


@init_single_worker
class PortfolioPositionsFunction(TableFunctionGenerator[PortfolioPositionsArgs, PagedScanState]):
    """Your event-contract positions, one row per market."""

    FIXED_SCHEMA: ClassVar[pa.Schema] = PORTFOLIO_POSITION_SCHEMA

    class Meta:
        name = "portfolio_positions"
        description = (
            "Your Kalshi event-contract positions: side, contracts, cost, P&L, fees (needs an API key)"
        )
        categories = ["account"]
        required_secrets = [SecretLookupEntry(secret_type=auth.SECRET_TYPE)]
        projection_pushdown = True
        tags = docs(
            category="account",
            result_schema=PORTFOLIO_POSITION_SCHEMA,
            llm=(
                "The caller's own positions in Kalshi event contracts (not perps), one row per market: "
                "signed position (positive = YES, negative = NO), side, contracts, cost basis, "
                "realized P&L and fees. "
                "Unsettled positions by default; settlement_status => 'all' or 'settled' for others. "
                "Requires a `kalshi` API-key secret."
            ),
            md=(
                "Your Kalshi event-contract positions. Kalshi signs the position: positive is YES held, "
                "negative is NO held; `side` and `contracts` spell that out." + _PORTFOLIO_NOTE + _KEY_NOTE
            ),
            example_queries=examples(
                (
                    "Open event-contract positions",
                    "SELECT ticker, side, contracts, market_exposure, fees_paid "
                    "FROM kalshi.main.portfolio_positions()",
                ),
                (
                    "Positions in one weekly gas event",
                    "SELECT ticker, side, contracts, market_exposure "
                    "FROM kalshi.main.portfolio_positions(event_ticker => 'KXAAAGASW-26NOV23')",
                ),
            ),
        )
        examples = [
            FunctionExample(
                sql=(
                    "SELECT ticker, side, contracts, market_exposure, fees_paid "
                    "FROM kalshi.main.portfolio_positions()"
                ),
                description="Open event-contract positions",
            ),
        ]

    @classmethod
    def on_bind(cls, params: BindParams[PortfolioPositionsArgs]) -> BindResponse:
        if params.args.settlement_status not in _SETTLEMENT_STATUSES:
            raise ValueError("settlement_status must be 'all', 'settled' or 'unsettled'")
        return BindResponse(output_schema=cls.FIXED_SCHEMA)

    @classmethod
    def initial_state(cls, params: ProcessParams[PortfolioPositionsArgs]) -> PagedScanState:
        return PagedScanState()

    @classmethod
    def process(
        cls, params: ProcessParams[PortfolioPositionsArgs], state: PagedScanState, out: OutputCollector
    ) -> None:
        a = params.args
        _emit_account_page(
            params,
            state,
            out,
            path="/portfolio/positions",
            key="market_positions",
            query={
                "ticker": a.ticker or None,
                "event_ticker": a.event_ticker or None,
                "settlement_status": a.settlement_status or None,
            },
            function="portfolio_positions",
            flatten=flatten_portfolio_positions,
            fixed_schema=cls.FIXED_SCHEMA,
        )


@dataclass(slots=True, frozen=True, kw_only=True)
class PortfolioFillsArgs:
    """``portfolio_fills()`` with optional market and time bounds."""

    ticker: Annotated[str, Arg("ticker", doc="Only fills in this market (default: all)", default="")] = ""
    min_ts: Annotated[int, Arg("min_ts", doc="Only fills at or after this epoch second", default=0, ge=0)] = 0
    max_ts: Annotated[
        int, Arg("max_ts", doc="Only fills at or before this epoch second", default=0, ge=0)
    ] = 0


@init_single_worker
class PortfolioFillsFunction(TableFunctionGenerator[PortfolioFillsArgs, PagedScanState]):
    """Your fills, newest first."""

    FIXED_SCHEMA: ClassVar[pa.Schema] = PORTFOLIO_FILL_SCHEMA

    class Meta:
        name = "portfolio_fills"
        description = "Your Kalshi fills: side, action, contracts, price, fee (needs an API key)"
        categories = ["account"]
        required_secrets = [SecretLookupEntry(secret_type=auth.SECRET_TYPE)]
        projection_pushdown = True
        tags = docs(
            category="account",
            result_schema=PORTFOLIO_FILL_SCHEMA,
            llm=(
                "The caller's own executed fills on Kalshi, newest first: market, side ('yes'/'no'), action "
                "('buy'/'sell'), contracts, the price of the side traded, and the fee. One order can fill in "
                "several rows. Requires a `kalshi` API-key secret."
            ),
            md=(
                "Every fill on your account. `price` is what you paid or received per contract for the side "
                "you traded, so a NO buy at 83¢ shows price 0.83 and yes_price 0.17."
                + _PORTFOLIO_NOTE
                + _KEY_NOTE
            ),
            example_queries=examples(
                (
                    "Recent fills",
                    "SELECT created_time, ticker, action, side, count, price, fee "
                    "FROM kalshi.main.portfolio_fills() LIMIT 20",
                ),
                (
                    "Average price and total fees per market",
                    "SELECT ticker, side, sum(count) AS contracts, "
                    "sum(price * count) / sum(count) AS avg_price, "
                    "sum(fee) AS fees FROM kalshi.main.portfolio_fills() WHERE action = 'buy' GROUP BY ALL",
                ),
            ),
        )
        examples = [
            FunctionExample(
                sql=(
                    "SELECT created_time, ticker, action, side, count, price, fee "
                    "FROM kalshi.main.portfolio_fills() LIMIT 20"
                ),
                description="Recent fills",
            ),
        ]

    @classmethod
    def on_bind(cls, params: BindParams[PortfolioFillsArgs]) -> BindResponse:
        return BindResponse(output_schema=cls.FIXED_SCHEMA)

    @classmethod
    def initial_state(cls, params: ProcessParams[PortfolioFillsArgs]) -> PagedScanState:
        return PagedScanState()

    @classmethod
    def process(
        cls, params: ProcessParams[PortfolioFillsArgs], state: PagedScanState, out: OutputCollector
    ) -> None:
        a = params.args
        _emit_account_page(
            params,
            state,
            out,
            path="/portfolio/fills",
            key="fills",
            query={"ticker": a.ticker or None, "min_ts": _epoch(a.min_ts), "max_ts": _epoch(a.max_ts)},
            function="portfolio_fills",
            flatten=flatten_portfolio_fills,
            fixed_schema=cls.FIXED_SCHEMA,
        )


@dataclass(slots=True, frozen=True, kw_only=True)
class MarginFillsArgs:
    """``margin_fills()`` with optional market, time and subaccount bounds."""

    ticker: Annotated[str, Arg("ticker", doc="Only fills in this perp market (default: all)", default="")] = (
        ""
    )
    min_ts: Annotated[int, Arg("min_ts", doc="Only fills at or after this epoch second", default=0, ge=0)] = 0
    max_ts: Annotated[
        int, Arg("max_ts", doc="Only fills at or before this epoch second", default=0, ge=0)
    ] = 0
    subaccount: Annotated[
        int, Arg("subaccount", doc="Only this subaccount number (default -1: all)", default=-1, ge=-1, le=255)
    ] = -1


@init_single_worker
class MarginFillsFunction(TableFunctionGenerator[MarginFillsArgs, PagedScanState]):
    """Your perps fills, newest first."""

    FIXED_SCHEMA: ClassVar[pa.Schema] = MARGIN_FILL_SCHEMA

    class Meta:
        name = "margin_fills"
        description = "Your Kalshi perps fills: side, contracts, price, realized P&L, fee (needs an API key)"
        categories = ["account"]
        required_secrets = [SecretLookupEntry(secret_type=auth.SECRET_TYPE)]
        projection_pushdown = True
        tags = docs(
            category="account",
            result_schema=MARGIN_FILL_SCHEMA,
            llm=(
                "The caller's own executed fills on Kalshi perpetual futures, newest first: market, side "
                "('bid' = bought, 'ask' = sold) with a derived action ('buy'/'sell'), contracts, price per "
                "contract, the entry price and realized P&L Kalshi booked, and the fee. One order can "
                "fill in several rows. Requires a `kalshi` API-key secret."
            ),
            md=(
                "Every perps execution on your account. Kalshi has no market filter on this endpoint, so "
                "`ticker` is applied by the worker after each page; `min_ts`/`max_ts` (epoch seconds) are "
                "sent to Kalshi. Prices are dollars per contract, as Kalshi quotes them." + _KEY_NOTE
            ),
            example_queries=examples(
                (
                    "Recent perps fills",
                    "SELECT created_time, ticker, action, count, price, fee "
                    "FROM kalshi.main.margin_fills() LIMIT 20",
                ),
                (
                    "Today's natural-gas perp fills",
                    "SELECT created_time, action, count, price, realized_pnl, fee "
                    "FROM kalshi.main.margin_fills(ticker => 'KXHHGASFUTURE', "
                    "min_ts => epoch(current_date)::BIGINT) ORDER BY created_time",
                ),
                (
                    "Volume-weighted price and fees per order",
                    "SELECT order_id, any_value(action) AS action, sum(count) AS contracts, "
                    "sum(price * count) / sum(count) AS avg_price, sum(fee) AS fees "
                    "FROM kalshi.main.margin_fills() GROUP BY order_id",
                ),
            ),
        )
        examples = [
            FunctionExample(
                sql=(
                    "SELECT created_time, ticker, action, count, price, fee "
                    "FROM kalshi.main.margin_fills() LIMIT 20"
                ),
                description="Recent perps fills",
            ),
        ]

    @classmethod
    def on_bind(cls, params: BindParams[MarginFillsArgs]) -> BindResponse:
        return BindResponse(output_schema=cls.FIXED_SCHEMA)

    @classmethod
    def initial_state(cls, params: ProcessParams[MarginFillsArgs]) -> PagedScanState:
        return PagedScanState()

    @classmethod
    def process(
        cls, params: ProcessParams[MarginFillsArgs], state: PagedScanState, out: OutputCollector
    ) -> None:
        a = params.args

        def flatten(rows: list[dict[str, Any]]) -> list[dict[str, Any]]:
            return flatten_margin_fills([r for r in rows if not a.ticker or r.get("ticker") == a.ticker])

        _emit_account_page(
            params,
            state,
            out,
            path="/margin/fills",
            key="fills",
            query={
                "min_ts": _epoch(a.min_ts),
                "max_ts": _epoch(a.max_ts),
                "subaccount": _subaccount(a.subaccount),
            },
            function="margin_fills",
            flatten=flatten,
            fixed_schema=cls.FIXED_SCHEMA,
        )


@dataclass(slots=True, frozen=True, kw_only=True)
class PortfolioSettlementsArgs:
    """``portfolio_settlements()`` with optional market/event and time bounds."""

    ticker: Annotated[str, Arg("ticker", doc="Only this market ticker (default: all)", default="")] = ""
    event_ticker: Annotated[str, Arg("event_ticker", doc="Only markets of this event", default="")] = ""
    min_ts: Annotated[
        int, Arg("min_ts", doc="Only settlements at or after this epoch second", default=0, ge=0)
    ] = 0
    max_ts: Annotated[
        int, Arg("max_ts", doc="Only settlements at or before this epoch second", default=0, ge=0)
    ] = 0


@init_single_worker
class PortfolioSettlementsFunction(TableFunctionGenerator[PortfolioSettlementsArgs, PagedScanState]):
    """What your settled markets paid, newest first."""

    FIXED_SCHEMA: ClassVar[pa.Schema] = PORTFOLIO_SETTLEMENT_SCHEMA

    class Meta:
        name = "portfolio_settlements"
        description = (
            "Your settled Kalshi markets: result, contracts held, cost, payout, P&L (needs an API key)"
        )
        categories = ["account"]
        required_secrets = [SecretLookupEntry(secret_type=auth.SECRET_TYPE)]
        projection_pushdown = True
        tags = docs(
            category="account",
            result_schema=PORTFOLIO_SETTLEMENT_SCHEMA,
            llm=(
                "The caller's own settled Kalshi markets, newest first: outcome, YES and NO contracts "
                "held at "
                "settlement, what they cost, what was paid out, fees, and the derived P&L. "
                "Requires a `kalshi` API-key secret."
            ),
            md=(
                "One row per market you held when it settled. `revenue` is the payout in dollars "
                "(Kalshi sends "
                "cents); `pnl` = revenue - costs - fees." + _PORTFOLIO_NOTE + _KEY_NOTE
            ),
            example_queries=examples(
                (
                    "Recent settlements with P&L",
                    "SELECT settled_time, ticker, market_result, revenue, pnl "
                    "FROM kalshi.main.portfolio_settlements() LIMIT 20",
                ),
                (
                    "P&L by event",
                    "SELECT event_ticker, sum(pnl) AS pnl "
                    "FROM kalshi.main.portfolio_settlements() GROUP BY 1",
                ),
            ),
        )
        examples = [
            FunctionExample(
                sql=(
                    "SELECT settled_time, ticker, market_result, revenue, pnl "
                    "FROM kalshi.main.portfolio_settlements() LIMIT 20"
                ),
                description="Recent settlements with P&L",
            ),
        ]

    @classmethod
    def on_bind(cls, params: BindParams[PortfolioSettlementsArgs]) -> BindResponse:
        return BindResponse(output_schema=cls.FIXED_SCHEMA)

    @classmethod
    def initial_state(cls, params: ProcessParams[PortfolioSettlementsArgs]) -> PagedScanState:
        return PagedScanState()

    @classmethod
    def process(
        cls, params: ProcessParams[PortfolioSettlementsArgs], state: PagedScanState, out: OutputCollector
    ) -> None:
        a = params.args
        _emit_account_page(
            params,
            state,
            out,
            path="/portfolio/settlements",
            key="settlements",
            query={
                "ticker": a.ticker or None,
                "event_ticker": a.event_ticker or None,
                "min_ts": _epoch(a.min_ts),
                "max_ts": _epoch(a.max_ts),
            },
            function="portfolio_settlements",
            flatten=flatten_portfolio_settlements,
            fixed_schema=cls.FIXED_SCHEMA,
        )


@init_single_worker
class PortfolioBalanceFunction(TableFunctionGenerator[None, None]):
    """Your cash balance and open-position value."""

    FIXED_SCHEMA: ClassVar[pa.Schema] = PORTFOLIO_BALANCE_SCHEMA

    class Meta:
        name = "portfolio_balance"
        description = "Your Kalshi cash balance and open-position value (needs an API key)"
        categories = ["account"]
        required_secrets = [SecretLookupEntry(secret_type=auth.SECRET_TYPE)]
        projection_pushdown = True
        tags = docs(
            category="account",
            result_schema=PORTFOLIO_BALANCE_SCHEMA,
            llm=(
                "One row: the caller's Kalshi cash balance and the current value of open event-contract "
                "positions, in dollars. Requires a `kalshi` API-key secret."
            ),
            md="Your Kalshi cash and portfolio value, in dollars (Kalshi sends cents; converted)."
            + _KEY_NOTE,
            example_queries=examples(
                (
                    "Cash and portfolio value",
                    "SELECT balance, portfolio_value FROM kalshi.main.portfolio_balance()",
                ),
                (
                    "Total account value",
                    "SELECT balance + portfolio_value AS total FROM kalshi.main.portfolio_balance()",
                ),
            ),
        )
        examples = [
            FunctionExample(
                sql="SELECT balance, portfolio_value FROM kalshi.main.portfolio_balance()",
                description="Cash and portfolio value",
            ),
        ]

    @classmethod
    def on_bind(cls, params: BindParams[None]) -> BindResponse:
        return BindResponse(output_schema=cls.FIXED_SCHEMA)

    @classmethod
    def process(cls, params: ProcessParams[None], state: None, out: OutputCollector) -> None:
        payload = api.portfolio_balance(credentials=_credentials(params, "portfolio_balance"))
        out.emit(batch_from_rows(flatten_portfolio_balance(payload), params.output_schema))
        out.finish()


ACCOUNT_FUNCTIONS: list[type] = [
    MarginPositionsFunction,
    MarginBalanceFunction,
    MarginRiskFunction,
    MarginFundingHistoryFunction,
    MarginFillsFunction,
    PortfolioPositionsFunction,
    PortfolioFillsFunction,
    PortfolioSettlementsFunction,
    PortfolioBalanceFunction,
]
