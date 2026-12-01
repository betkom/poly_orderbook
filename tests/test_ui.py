from pathlib import Path

import pytest
import streamlit as st
from streamlit.testing.v1 import AppTest

from poly_orderbook.config import Config
from poly_orderbook.demo import create_demo


@pytest.fixture(autouse=True)
def isolated_ui_cache():
    st.cache_data.clear()
    yield
    st.cache_data.clear()


def test_visual_explorer_loads_steps_and_seeks_into_gap(tmp_path, monkeypatch):
    create_demo(Config(data_dir=tmp_path / "recordings"))
    config_path = tmp_path / "config.toml"
    config_path.write_text('data_dir = "recordings"\n')
    monkeypatch.setenv("POLY_ORDERBOOK_CONFIG", str(config_path))
    app = AppTest.from_file(str(Path(__file__).parents[1] / "src/poly_orderbook/ui.py"))
    app.run(timeout=30)
    assert not app.exception
    assert not app.error
    assert app.subheader[0].value == "Synthetic example: will the event occur?"
    next(filter(lambda widget: widget.label == "Frame →", app.button)).click().run()
    assert app.session_state["position"] == 1
    assert not app.exception
    assert not app.error
    next(filter(lambda widget: widget.label == "Jump to UTC timestamp", app.text_input)).set_value(
        "2026-01-01T00:01:10Z"
    ).run()
    next(filter(lambda widget: widget.label == "Jump", app.button)).click().run()
    assert not app.exception
    assert not app.error
    assert any("synthetic disconnect" in item.value for item in app.warning)
    assert tuple(metric.value for metric in app.metric) == ("—", "—", "—", "—")
    app.slider[0].set_value(0).run()
    assert not app.exception and not app.error
    assert app.metric[0].value == "0.45"
    assert not any("synthetic disconnect" in warning.value for warning in app.warning)


def test_event_contract_selection_is_explicit_and_preserves_config(tmp_path, monkeypatch):
    import tomllib

    from poly_orderbook import markets
    from poly_orderbook.markets import Market, WatchlistEntry

    first = Market("1", "first-contract", "First contract?", ("a", "b"), ("Yes", "No"), "v1")
    second = Market("2", "second-contract", "Second contract?", ("c", "d"), ("Yes", "No"), "v1")
    closed = Market(
        "3", "closed-contract", "Closed contract?", ("e", "f"), ("Yes", "No"), "v1", True
    )

    async def inspect(values):
        return (
            WatchlistEntry(values[0], (first, second, closed)),
            WatchlistEntry(values[1], error="Could not load this URL. Check it and try again."),
        )

    monkeypatch.setattr(markets, "inspect_watchlist", inspect)
    config_path = tmp_path / "config.toml"
    original = 'markets = ["synthetic-group", "synthetic-invalid"]\n'
    config_path.write_text(original)
    monkeypatch.setenv("POLY_ORDERBOOK_CONFIG", str(config_path))
    app = AppTest.from_file(str(Path(__file__).parents[1] / "src/poly_orderbook/ui.py"))
    app.session_state["view"] = "Recorder setup"
    app.run(timeout=30)
    # The watchlist must be visible before a network lookup or any recording exists.
    assert not app.exception and not app.error
    assert app.dataframe[0].value["Configured URL or slug"].tolist() == [
        "synthetic-group",
        "synthetic-invalid",
    ]
    next(filter(lambda widget: widget.label == "Check watchlist", app.button)).click().run()
    assert not app.exception
    assert not app.error
    assert any("multiple contracts" in item.value for item in app.warning)
    assert any("Could not load" in item.value for item in app.warning)
    assert app.multiselect[0].value == []
    assert "Closed contract?" not in app.multiselect[0].options
    app.multiselect[0].set_value([first]).run()
    assert not app.exception
    snippet = next(filter(lambda element: element.language == "toml", app.code))
    assert tomllib.loads(snippet.value)["markets"] == ["first-contract"]
    assert config_path.read_text() == original


def test_automatic_market_rankings_change_scope_and_show_partial_coverage(tmp_path, monkeypatch):
    from decimal import Decimal

    from poly_orderbook import markets, traders
    from poly_orderbook.markets import Market
    from poly_orderbook.traders import Trader, TraderSnapshot

    first = Market(
        "1",
        "one",
        "First tech market?",
        ("a", "b"),
        ("Yes", "No"),
        "v1",
        condition_id="0x" + "1" * 64,
        category="tech",
    )
    second = Market(
        "2",
        "two",
        "Second sports market?",
        ("c", "d"),
        ("Yes", "No"),
        "v1",
        condition_id="0x" + "2" * 64,
        category="sports",
    )
    requests = []

    async def automatic(client):
        return (first, second)

    async def fetch(condition, client):
        requests.append(condition)
        refresh = requests.count(condition)
        return TraderSnapshot(
            condition,
            (
                Trader(
                    "0x" + "a" * 40,
                    "Winner one" if condition == first.condition_id else "Winner two",
                    Decimal("20") * refresh,
                    Decimal("-1"),
                    1,
                ),
                Trader("0x" + "b" * 40, "Loser", Decimal("-5"), Decimal("2"), 1),
            ),
            2,
            condition == first.condition_id,
            "2026-12-01T00:00:00+00:00",
        )

    monkeypatch.setattr(markets, "top_category_markets", automatic)
    monkeypatch.setattr(traders, "fetch_traders", fetch)
    path = tmp_path / "config.toml"
    path.write_text("auto_select = true\n")
    monkeypatch.setenv("POLY_ORDERBOOK_CONFIG", str(path))
    app = AppTest.from_file(str(Path(__file__).parents[1] / "src/poly_orderbook/ui.py")).run(
        timeout=30
    )
    assert not app.exception and not app.error
    assert app.header[0].value == "Trader rankings"
    assert app.metric[0].label == "Top winner · Winner one"
    assert app.metric[0].value == "+19.00 USDC"
    assert app.metric[1].value == "-3.00 USDC"
    next(widget for widget in app.selectbox if widget.label == "Market").set_value(second).run()
    assert not app.exception and not app.error
    assert app.metric[0].label == "Top winner · Winner two"
    assert any("Partial coverage" in warning.value for warning in app.warning)
    next(widget for widget in app.radio if widget.label == "Rank traders by").set_value(
        "realized"
    ).run()
    assert app.metric[0].value == "+20.00 USDC"
    next(widget for widget in app.selectbox if widget.label == "Category").set_value("sports").run()
    assert next(widget for widget in app.selectbox if widget.label == "Market").options == [
        second.question
    ]
    next(widget for widget in app.button if widget.label == "Refresh trader rankings").click().run()
    assert app.metric[0].value == "+40.00 USDC"
    next(widget for widget in app.radio if widget.label == "View").set_value(
        "Order book replay"
    ).run()
    assert any("No saved recordings" in info.value for info in app.info)
    assert app.subheader[0].value == second.question
    assert (
        next(widget for widget in app.selectbox if widget.label == "Market").value.market_id
        == second.market_id
    )
    assert not app.metric
    assert not app.exception and not app.error


def test_rankings_failure_has_context_and_replay_still_works(tmp_path, monkeypatch):
    from poly_orderbook import markets, traders
    from poly_orderbook.markets import Market

    create_demo(Config(data_dir=tmp_path / "recordings"))

    async def automatic(client):
        return (
            Market(
                "failure",
                "failure",
                "Unavailable market?",
                ("a", "b"),
                ("Yes", "No"),
                "v1",
                condition_id="0x" + "3" * 64,
            ),
        )

    async def fail(*args):
        raise ValueError("Positions changed during pagination")

    monkeypatch.setattr(markets, "top_category_markets", automatic)
    monkeypatch.setattr(traders, "fetch_traders", fail)
    path = tmp_path / "config.toml"
    path.write_text('auto_select = true\ndata_dir = "recordings"\n')
    monkeypatch.setenv("POLY_ORDERBOOK_CONFIG", str(path))
    app = AppTest.from_file(str(Path(__file__).parents[1] / "src/poly_orderbook/ui.py")).run(
        timeout=30
    )
    assert not app.exception
    assert "Positions changed during pagination" in app.error[0].value
    assert not app.metric
    next(widget for widget in app.radio if widget.label == "View").set_value(
        "Order book replay"
    ).run()
    assert not app.exception and not app.error
    assert app.subheader[0].value == "Unavailable market?"
    assert not app.metric
    next(widget for widget in app.checkbox if widget.label == "Show synthetic demo").set_value(
        True
    ).run()
    next(widget for widget in app.selectbox if widget.label == "Market").select_index(1).run()
    assert not app.exception and not app.error
    assert app.metric[0].value == "0.45"


def test_replay_filters_session_and_book_by_selected_market(tmp_path, monkeypatch):
    from poly_orderbook import journal
    from poly_orderbook.archive import seal_pending
    from poly_orderbook.domain import dumps
    from poly_orderbook.markets import Market

    config = Config(data_dir=tmp_path / "recordings", min_free_bytes=1)
    journal.initialize(config.journal)
    first = Market("first", "first", "A market?", ("a", "b"), ("Yes", "No"), "v1")
    second = Market("second", "second", "B market?", ("c", "d"), ("Up", "Down"), "v1")
    journal.start_recording(config.journal, "both", 1, (first.data(), second.data()))
    tuple(
        map(
            lambda pair: journal.append_frame(
                config.journal,
                "both",
                "connection",
                pair[0] * 1_000_000_000,
                pair[0] * 1_000_000_000,
                dumps(
                    {
                        "event_type": "book",
                        "asset_id": pair[1],
                        "bids": [{"price": "0.2" if pair[1] == "a" else "0.7", "size": "5"}],
                        "asks": [],
                    }
                ),
            ),
            enumerate(("a", "c", "a", "c"), 1),
        )
    )
    seal_pending(config, force=True, now_ns=5_000_000_000)
    path = tmp_path / "config.toml"
    path.write_text('data_dir = "recordings"\n')
    monkeypatch.setenv("POLY_ORDERBOOK_CONFIG", str(path))
    app = AppTest.from_file(str(Path(__file__).parents[1] / "src/poly_orderbook/ui.py")).run(
        timeout=30
    )
    assert not app.exception and not app.error
    next(widget for widget in app.button if widget.label == "Frame →").click().run()
    assert app.metric[0].value == "0.2"
    next(widget for widget in app.selectbox if widget.label == "Market").set_value(second).run()
    next(widget for widget in app.button if widget.label == "Frame →").click().run()
    assert not app.exception and not app.error
    assert app.metric[0].value == "0.7"
    assert next(
        widget for widget in app.selectbox if widget.label == "Outcome to replay"
    ).options == ["Up", "Down"]


def test_pending_real_market_becomes_replayable_without_demo_fallback(tmp_path, monkeypatch):
    import time

    import httpx

    from poly_orderbook import journal, markets
    from poly_orderbook.archive import seal_pending
    from poly_orderbook.domain import dumps
    from poly_orderbook.markets import Market

    async def unavailable(client):
        raise httpx.ConnectError("Metadata temporarily unavailable")

    monkeypatch.setattr(markets, "top_category_markets", unavailable)
    config = Config(data_dir=tmp_path / "recordings", min_free_bytes=1)
    create_demo(config)
    market = Market(
        "real",
        "real-market",
        "Will the real event occur?",
        ("real-yes", "real-no"),
        ("Yes", "No"),
        "v1",
    )
    start = time.time_ns() - 2_000_000_000
    journal.start_recording(config.journal, "active", start, (market.data(),))
    snapshot = {
        "event_type": "book",
        "asset_id": "real-yes",
        "bids": [{"price": "0.4", "size": "10"}],
        "asks": [],
    }
    change = {
        "event_type": "price_change",
        "price_changes": [{"asset_id": "real-yes", "side": "BUY", "price": "0.4", "size": "3"}],
    }
    tuple(
        map(
            lambda pair: journal.append_frame(
                config.journal,
                "active",
                "connection",
                start + pair[0] * 1_000_000_000,
                start + pair[0] * 1_000_000_000,
                dumps(pair[1]),
            ),
            enumerate((snapshot, change)),
        )
    )
    path = tmp_path / "config.toml"
    path.write_text('data_dir = "recordings"\nauto_select = true\n')
    monkeypatch.setenv("POLY_ORDERBOOK_CONFIG", str(path))
    app = AppTest.from_file(str(Path(__file__).parents[1] / "src/poly_orderbook/ui.py"))
    app.session_state["view"] = "Order book replay"
    app.run(timeout=30)
    assert not app.exception and not app.error
    assert app.subheader[0].value == market.question
    selector = next(widget for widget in app.selectbox if widget.label == "Market")
    assert selector.value.market_id == market.market_id
    assert all("Synthetic example" not in option for option in selector.options)
    assert any("waiting for the first saved batch" in info.value for info in app.info)
    assert not app.metric
    # Simulate the recorder publishing its first batch, then refresh the existing selection.
    seal_pending(config, force=True, now_ns=time.time_ns())
    next(widget for widget in app.button if widget.label == "Refresh archives").click().run(
        timeout=30
    )
    assert not app.exception and not app.error
    assert app.subheader[0].value == market.question
    assert app.metric[0].value == "0.4"
    next(widget for widget in app.button if widget.label == "Frame →").click().run()
    assert app.dataframe[0].value["Size"].tolist() == ["3"]
    sessions = journal.recordings(config.journal)
    assert next(session for session in sessions if session["id"] == "active")["ended_ns"] is None
