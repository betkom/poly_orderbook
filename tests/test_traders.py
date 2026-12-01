from decimal import Decimal

import httpx
import pytest

from poly_orderbook.traders import aggregate, fetch_traders, parse_position, ranked

CONDITION = "0x" + "a" * 64
WALLET = "0x" + "1" * 40
OTHER = "0x" + "2" * 40


def row(wallet=WALLET, token="yes", realized="3.1", unrealized="-1.2"):
    return dict(
        proxy_wallet=wallet,
        token_id=token,
        condition_id=CONDITION,
        name="Trader",
        realized_pnl=realized,
        unrealized_pnl=unrealized,
    )


def test_wallet_ranking_nets_both_outcomes_and_preserves_decimals():
    positions = tuple(
        map(
            lambda value: parse_position(value, CONDITION),
            (
                row(realized="100", unrealized="-90"),
                row(token="no", realized="-30", unrealized="0"),
                row(OTHER, realized="2.1", unrealized="0.2"),
                row("0x" + "3" * 40, realized="5", unrealized="0"),
                row("0x" + "4" * 40, realized="1", unrealized="-31"),
                row("0x" + "5" * 40, realized="0", unrealized="0"),
                row("0x" + "6" * 40, realized="5", unrealized="0"),
            ),
        )
    )
    traders = aggregate(positions)
    assert tuple(trader.wallet for trader in ranked(traders, "total", True)) == (
        "0x" + "3" * 40,
        "0x" + "6" * 40,
        OTHER,
    )
    assert tuple(trader.total for trader in ranked(traders, "total", False)) == (
        Decimal("-30"),
        Decimal("-20"),
    )
    assert len(ranked(traders, "total", True, limit=2)) == 2
    assert ranked(traders, "realized", True)[0].wallet == WALLET
    assert ranked(traders, "unrealized", False)[0].wallet == WALLET
    assert next(trader for trader in traders if trader.wallet == OTHER).total == Decimal("2.3")
    with pytest.raises(ValueError, match="double counting"):
        aggregate((positions[0], positions[0]))


@pytest.mark.parametrize(
    "change",
    [
        dict(condition_id="other"),
        dict(proxy_wallet="bad"),
        dict(unrealized_pnl="NaN"),
        dict(realized_pnl=None),
    ],
)
def test_invalid_or_wrong_market_positions_are_rejected(change):
    with pytest.raises(ValueError):
        parse_position({**row(), **change}, CONDITION)


async def test_cursor_pagination_includes_exited_traders_and_keeps_market_anchor():
    requests = []

    def respond(request):
        params = request.url.params
        requests.append(dict(params))
        assert params["condition"] == CONDITION
        if params["status"] == "OPEN" and not params.get("cursor"):
            return httpx.Response(
                200, json=dict(data=[row()], pagination=dict(has_more=True, next_cursor="next"))
            )
        rows = [row(token="no")] if params["status"] == "OPEN" else [row(OTHER, realized="-50")]
        return httpx.Response(
            200, json=dict(data=rows, pagination=dict(has_more=False, next_cursor=None))
        )

    async with httpx.AsyncClient(transport=httpx.MockTransport(respond)) as client:
        result = await fetch_traders(CONDITION, client)
    assert result.complete
    assert result.position_count == 3
    assert len(result.traders) == 2
    assert ranked(result.traders, "total", False)[0].wallet == OTHER
    assert any(request.get("cursor") == "next" for request in requests)


async def test_page_limit_marks_partial_results_and_failed_pages_do_not_show_rankings():
    async with httpx.AsyncClient(
        transport=httpx.MockTransport(
            lambda request: httpx.Response(
                200,
                json=dict(
                    data=[row(token=request.url.params["status"])],
                    pagination=dict(has_more=True, next_cursor="next"),
                ),
            )
        )
    ) as client:
        result = await fetch_traders(CONDITION, client, max_pages=1)
    assert not result.complete
    async with httpx.AsyncClient(
        transport=httpx.MockTransport(lambda request: httpx.Response(429))
    ) as client:
        with pytest.raises(httpx.HTTPStatusError):
            await fetch_traders(CONDITION, client)
