import httpx
import pytest

from poly_orderbook.config import load_config
from poly_orderbook.markets import select_markets, top_category_markets


def market(identity, volume=100, **changes):
    return dict(
        id=identity,
        slug=identity,
        question=identity,
        outcomes=["Yes", "No"],
        clobTokenIds=[identity + "-yes", identity + "-no"],
        volume24hr=volume,
        active=True,
        closed=False,
        acceptingOrders=True,
        enableOrderBook=True,
        **changes,
    )


async def test_top_three_per_category_skip_ineligible_and_deduplicate():
    requests = []

    def respond(request):
        requests.append(request)
        if "/tags/" in request.url.path:
            return httpx.Response(200, json={"id": request.url.path.split("/")[-1]})
        p = request.url.params
        assert p["order"] == "volume24hr" and p["ascending"] == "false"
        assert p["closed"] == "false" and p["active"] == "true"
        cat = p["tag_id"]
        rows = [
            {**market("closed"), "closed": True},
            {**market("disabled"), "acceptingOrders": False},
            market("shared"),
            *map(lambda i: market(f"{cat}-{i}"), range(4)),
        ]
        return httpx.Response(200, json=rows)

    async with httpx.AsyncClient(transport=httpx.MockTransport(respond)) as client:
        result = await select_markets(client, ("ignored-manual-slug",), True)
    assert len(result) == 9
    assert len({item.market_id for item in result}) == 9
    assert (
        tuple(map(lambda item: item.category, result))
        == ("tech",) * 3 + ("sports",) * 3 + ("politics",) * 3
    )
    assert tuple(map(lambda item: item.slug, result[:3])) == ("shared", "tech-0", "tech-1")
    assert result[3].slug == "sports-0"
    assert len(requests) == 6


async def test_category_pagination_and_shortfalls():
    def respond(request):
        if "/tags/" in request.url.path:
            return httpx.Response(200, json={"id": request.url.path.split("/")[-1]})
        cat, offset = request.url.params["tag_id"], request.url.params["offset"]
        rows = (
            [{**market(f"bad-{i}"), "enableOrderBook": False} for i in range(100)]
            if offset == "0"
            else [market(f"{cat}-{i}") for i in range(3)]
        )
        return httpx.Response(200, json=rows)

    async with httpx.AsyncClient(transport=httpx.MockTransport(respond)) as client:
        assert len(await top_category_markets(client)) == 9
    async with httpx.AsyncClient(
        transport=httpx.MockTransport(
            lambda request: httpx.Response(
                200, json={"id": "1"} if "/tags/" in request.url.path else []
            )
        )
    ) as client:
        with pytest.raises(ValueError, match="three distinct"):
            await top_category_markets(client)


def test_automatic_selection_config_is_explicit(tmp_path):
    path = tmp_path / "config.toml"
    path.write_text("auto_select = true\n")
    assert load_config(path).auto_select
    path.write_text('auto_select = "true"\n')
    with pytest.raises(ValueError, match="true or false"):
        load_config(path)
    path.write_text("markets = []\n")
    assert not load_config(path).auto_select
