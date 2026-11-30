import httpx
import pytest

from poly_orderbook.config import load_config
from poly_orderbook.markets import parse_identifier, parse_market, resolve_watchlist


def row():
    return {
        "id": "1",
        "slug": "synthetic-market",
        "outcomes": '["Yes","No"]',
        "clobTokenIds": '["asset-yes","asset-no"]',
    }


def test_protocol_identifiers_are_preserved():
    assert parse_market(row()).asset_ids == ("asset-yes", "asset-no")
    modern = {
        **row(),
        "version": "v2",
        "outcomes": {"yes": {"positionId": "huge-yes"}, "no": {"positionId": "huge-no"}},
    }
    assert parse_market(modern).asset_ids == ("huge-yes", "huge-no")
    legacy = {**row(), "version": "v1", "positionIds": ["future-yes", "future-no"]}
    assert parse_market(legacy).asset_ids == ("asset-yes", "asset-no")
    modern_arrays = {**legacy, "version": "v2"}
    assert parse_market(modern_arrays).asset_ids == ("future-yes", "future-no")


def test_only_polymarket_urls_are_accepted():
    with pytest.raises(ValueError):
        parse_identifier("https://internal.example/event/foo")
    assert (
        parse_identifier("https://polymarket.com/event/event-slug/market-slug")[0] == "market-slug"
    )


async def test_multi_market_events_require_selection():
    async with httpx.AsyncClient(
        transport=httpx.MockTransport(
            lambda request: httpx.Response(200, json={"markets": [row(), {**row(), "id": "2"}]})
        )
    ) as client:
        with pytest.raises(ValueError, match="multiple"):
            await resolve_watchlist(client, ("https://polymarket.com/event/example",))


def test_config_paths_and_validation(tmp_path):
    config = tmp_path / "config.toml"
    config.write_text('markets = ["example"]\ndata_dir = "relative"\n')
    assert load_config(config).data_dir == tmp_path / "relative"
    config.write_text('markets = ["example", "example"]')
    with pytest.raises(ValueError, match="unique"):
        load_config(config)
    config.write_text('prefix = "../unsafe"')
    with pytest.raises(ValueError, match="prefix"):
        load_config(config)


async def test_inspection_keeps_valid_entries_when_another_lookup_fails(monkeypatch):
    from poly_orderbook import markets

    market = parse_market(row())

    async def discover(client, value):
        if value == "broken":
            raise httpx.ConnectError("synthetic connection failure")
        return (market,)

    monkeypatch.setattr(markets, "discover", discover)
    result = await markets.inspect_watchlist(("synthetic-good", "broken"))
    assert result[0].markets == (market,)
    assert result[0].error is None
    assert result[1].markets == ()
    assert result[1].error is not None
