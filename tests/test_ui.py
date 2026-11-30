from pathlib import Path

from streamlit.testing.v1 import AppTest

from poly_orderbook.config import Config
from poly_orderbook.demo import create_demo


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
    app.button[2].click().run()
    assert not app.exception
    assert not app.error
    app.slider[0].set_value(70).run()
    assert not app.exception
    assert not app.error
    next(filter(lambda widget: widget.label == "Jump to UTC timestamp", app.text_input)).set_value(
        "2026-01-01T00:01:10Z"
    ).run()
    next(filter(lambda widget: widget.label == "Jump", app.button)).click().run()
    assert not app.exception
    assert not app.error
    assert any("synthetic disconnect" in item.value for item in app.warning)


def test_missing_config_explains_how_to_start(tmp_path, monkeypatch):
    monkeypatch.setenv("POLY_ORDERBOOK_CONFIG", str(tmp_path / "missing.toml"))
    app = AppTest.from_file(str(Path(__file__).parents[1] / "src/poly_orderbook/ui.py"))
    app.run()
    assert not app.exception
    assert "config.example.toml" in app.info[0].value


def test_configured_markets_are_visible_before_recording(tmp_path, monkeypatch):
    values = ["https://polymarket.com/event/example", "another-market"]
    config_path = tmp_path / "config.toml"
    original = 'markets = ["https://polymarket.com/event/example", "another-market"]\n'
    config_path.write_text(original)
    monkeypatch.setenv("POLY_ORDERBOOK_CONFIG", str(config_path))
    app = AppTest.from_file(str(Path(__file__).parents[1] / "src/poly_orderbook/ui.py"))
    app.run(timeout=30)
    assert not app.exception
    assert not app.error
    assert app.expander[0].label == "Configured watchlist (2)"
    assert app.dataframe[0].value["Configured URL or slug"].tolist() == values
    assert any("only saved recordings" in item.value for item in app.info)
    assert not app.selectbox
    assert config_path.read_text() == original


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
    app.run(timeout=30)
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
