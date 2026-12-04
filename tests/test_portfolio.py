"""The event-contract portfolio reads: signed, allowlisted, never anonymous, exact.

Offline: a mock transport stands in for Kalshi. The payloads mirror real `/portfolio/*` responses
captured 2026-11-18 (values changed): fixed-point strings with `_fp`/`_dollars` suffixes, and integer
cents for `revenue`, `balance` and `portfolio_value`.
"""

from __future__ import annotations

import base64
from decimal import Decimal
from typing import Any

import httpx
import pytest
from cryptography.hazmat.primitives import serialization
from cryptography.hazmat.primitives.asymmetric import ed25519

from vgi_kalshi import auth, kalshi_api
from vgi_kalshi.schemas import (
    PORTFOLIO_BALANCE_SCHEMA,
    PORTFOLIO_FILL_SCHEMA,
    PORTFOLIO_POSITION_SCHEMA,
    PORTFOLIO_SETTLEMENT_SCHEMA,
    batch_from_rows,
    flatten_portfolio_balance,
    flatten_portfolio_fills,
    flatten_portfolio_positions,
    flatten_portfolio_settlements,
)

POSITIONS = {
    "cursor": "",
    "event_positions": [{"event_ticker": "KXAAAGASW-26NOV23", "total_cost_dollars": "97.110000"}],
    "market_positions": [
        {
            "exchange_index": 0,
            "fees_paid_dollars": "1.155700",
            "last_updated_ts": "2026-11-18T17:50:39.829239Z",
            "market_exposure_dollars": "97.110000",
            "netting_enabled": False,
            "position_fp": "-117.00",
            "realized_pnl_dollars": "0.000000",
            "ticker": "KXAAAGASW-26NOV23-3.6400",
            "total_traded_dollars": "97.110000",
        }
    ],
}
FILLS = {
    "cursor": "next-page",
    "fills": [
        {
            "action": "buy",
            "count_fp": "67.00",
            "created_time": "2026-11-18T17:50:39.82911Z",
            "fee_cost": "0.661800",
            "fill_id": "f1",
            "is_taker": True,
            "market_ticker": "KXAAAGASW-26NOV23-3.6400",
            "no_price_dollars": "0.8300",
            "order_id": "o1",
            "side": "no",
            "subaccount_number": 0,
            "ticker": "KXAAAGASW-26NOV23-3.6400",
            "trade_id": "t1",
            "ts": 1795024239,
            "yes_price_dollars": "0.1700",
        }
    ],
}
SETTLEMENTS = {
    "cursor": "",
    "settlements": [
        {
            "event_ticker": "KXAAAGASW-26NOV16",
            "fee_cost": "1.050000",
            "market_result": "no",
            "no_count_fp": "117.00",
            "no_total_cost_dollars": "97.110000",
            "revenue": 11700,
            "settled_time": "2026-11-16T15:01:00Z",
            "ticker": "KXAAAGASW-26NOV16-3.8200",
            "value": 0,
            "yes_count_fp": "0.00",
            "yes_total_cost_dollars": "0.000000",
        }
    ],
}
BALANCE = {"balance": 10174, "balance_dollars": "101.7441", "portfolio_value": 9711, "updated_ts": 1795024336}
BODIES = {
    "/trade-api/v2/portfolio/positions": POSITIONS,
    "/trade-api/v2/portfolio/fills": FILLS,
    "/trade-api/v2/portfolio/settlements": SETTLEMENTS,
    "/trade-api/v2/portfolio/balance": BALANCE,
}


@pytest.fixture(scope="module")
def creds() -> auth.Credentials:
    key = ed25519.Ed25519PrivateKey.generate()
    pem = key.private_bytes(
        encoding=serialization.Encoding.PEM,
        format=serialization.PrivateFormat.PKCS8,
        encryption_algorithm=serialization.NoEncryption(),
    ).decode()
    return auth.load("key-ed", pem)


@pytest.fixture
def recorder() -> tuple[httpx.Client, list[httpx.Request]]:
    seen: list[httpx.Request] = []

    def handler(request: httpx.Request) -> httpx.Response:
        seen.append(request)
        return httpx.Response(200, json=BODIES[request.url.path])

    return httpx.Client(transport=httpx.MockTransport(handler)), seen


def _page(path: str, key: str, **params: Any) -> Any:
    return lambda c, cr: kalshi_api.account_page(
        f"/portfolio/{path}", key, params, cursor=None, function=f"portfolio_{path}", credentials=cr, client=c
    )


CALLS: list[tuple[str, Any]] = [
    ("portfolio_positions", _page("positions", "market_positions")),
    ("portfolio_fills", _page("fills", "fills")),
    ("portfolio_settlements", _page("settlements", "settlements")),
    ("portfolio_balance", lambda c, cr: kalshi_api.portfolio_balance(client=c, credentials=cr)),
]


class TestNeverAnonymous:
    @pytest.mark.parametrize(("name", "call"), CALLS, ids=[c[0] for c in CALLS])
    def test_refuses_without_credentials_and_sends_nothing(
        self, name: str, call: Any, recorder: tuple[httpx.Client, list[httpx.Request]]
    ) -> None:
        client, seen = recorder
        with pytest.raises(kalshi_api.KalshiCredentialsRequired, match=name):
            call(client, None)
        assert seen == []


class TestSignedRequests:
    @pytest.mark.parametrize(("name", "call"), CALLS, ids=[c[0] for c in CALLS])
    def test_each_is_a_signed_get_of_its_path(
        self,
        name: str,
        call: Any,
        creds: auth.Credentials,
        recorder: tuple[httpx.Client, list[httpx.Request]],
    ) -> None:
        client, seen = recorder
        call(client, creds)
        (request,) = seen
        assert request.method == "GET"
        assert request.url.path == f"/trade-api/v2/portfolio/{name.removeprefix('portfolio_')}"
        assert request.headers["KALSHI-ACCESS-KEY"] == "key-ed"
        message = f"{request.headers['KALSHI-ACCESS-TIMESTAMP']}GET{request.url.path}".encode()
        creds.private_key.public_key().verify(  # type: ignore[union-attr]
            base64.b64decode(request.headers["KALSHI-ACCESS-SIGNATURE"]), message
        )

    def test_paging_sends_filters_limit_and_cursor_and_returns_the_next_cursor(
        self, creds: auth.Credentials, recorder: tuple[httpx.Client, list[httpx.Request]]
    ) -> None:
        client, seen = recorder
        rows, cursor = kalshi_api.account_page(
            "/portfolio/fills",
            "fills",
            {"ticker": "KXAAAGASW-26NOV23-3.6400", "min_ts": None},
            cursor="abc",
            function="portfolio_fills",
            credentials=creds,
            client=client,
        )
        params = dict(seen[0].url.params)
        assert params == {"ticker": "KXAAAGASW-26NOV23-3.6400", "limit": "200", "cursor": "abc"}
        assert cursor == "next-page" and len(rows) == 1

    def test_a_non_allowlisted_path_is_refused_before_sending(
        self, creds: auth.Credentials, recorder: tuple[httpx.Client, list[httpx.Request]]
    ) -> None:
        client, seen = recorder
        with pytest.raises(ValueError, match="not an allowlisted"):
            kalshi_api.account_page(
                "/trade", "x", None, cursor=None, function="x", credentials=creds, client=client
            )
        assert seen == []


class TestShaping:
    def test_positions_spell_out_the_no_side(self) -> None:
        (row,) = batch_from_rows(
            flatten_portfolio_positions(POSITIONS["market_positions"]), PORTFOLIO_POSITION_SCHEMA
        ).to_pylist()
        assert row["position"] == Decimal("-117.00")
        assert row["side"] == "no" and row["contracts"] == Decimal("117.00")
        assert row["event_ticker"] == "KXAAAGASW-26NOV23"
        assert row["market_exposure"] == Decimal("97.110000") and row["fees_paid"] == Decimal("1.155700")
        assert row["last_updated"].isoformat().startswith("2026-11-18T17:50:39")

    def test_fill_price_is_the_side_traded(self) -> None:
        (row,) = batch_from_rows(flatten_portfolio_fills(FILLS["fills"]), PORTFOLIO_FILL_SCHEMA).to_pylist()
        assert row["side"] == "no" and row["action"] == "buy"
        assert row["price"] == Decimal("0.8300") and row["yes_price"] == Decimal("0.1700")
        assert row["count"] == Decimal("67.00") and row["fee"] == Decimal("0.661800")
        assert row["is_taker"] is True and row["subaccount"] == 0

    def test_settlement_revenue_is_converted_from_cents_and_pnl_derived(self) -> None:
        (row,) = batch_from_rows(
            flatten_portfolio_settlements(SETTLEMENTS["settlements"]), PORTFOLIO_SETTLEMENT_SCHEMA
        ).to_pylist()
        assert row["revenue"] == Decimal("117.00")
        assert row["pnl"] == Decimal("117.00") - Decimal("97.11") - Decimal("1.05")
        assert row["no_count"] == Decimal("117.00") and row["market_result"] == "no"

    def test_pnl_is_null_when_both_sides_were_held(self) -> None:
        paired = {
            **SETTLEMENTS["settlements"][0],
            "yes_count_fp": "28.76",
            "no_count_fp": "28.76",
            "revenue": 0,
        }
        (row,) = batch_from_rows(
            flatten_portfolio_settlements([paired]), PORTFOLIO_SETTLEMENT_SCHEMA
        ).to_pylist()
        assert row["pnl"] is None and row["revenue"] == Decimal("0")

    def test_balance_is_in_dollars(self) -> None:
        (row,) = batch_from_rows(flatten_portfolio_balance(BALANCE), PORTFOLIO_BALANCE_SCHEMA).to_pylist()
        assert row["balance"] == Decimal("101.7441")
        assert row["portfolio_value"] == Decimal("97.11")
        assert row["updated"].year == 2026

    def test_balance_falls_back_to_cents_when_dollars_are_absent(self) -> None:
        (row,) = batch_from_rows(
            flatten_portfolio_balance({"balance": 10174, "portfolio_value": 0}), PORTFOLIO_BALANCE_SCHEMA
        ).to_pylist()
        assert row["balance"] == Decimal("101.74") and row["portfolio_value"] == Decimal("0")

    def test_empty_pages_are_empty_batches(self) -> None:
        assert batch_from_rows(flatten_portfolio_positions([]), PORTFOLIO_POSITION_SCHEMA).num_rows == 0
        assert batch_from_rows(flatten_portfolio_fills([]), PORTFOLIO_FILL_SCHEMA).num_rows == 0
