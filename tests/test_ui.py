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
