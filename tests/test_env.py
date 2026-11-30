import os
from dataclasses import asdict

import boto3

from poly_orderbook.config import load_config


def clear_aws(monkeypatch):
    def clear(key):
        # Register absent variables too, so dotenv additions are undone after the test.
        monkeypatch.setenv(key, "")
        monkeypatch.delenv(key)

    tuple(
        map(
            clear,
            (
                "AWS_ACCESS_KEY_ID",
                "AWS_SECRET_ACCESS_KEY",
                "AWS_SESSION_TOKEN",
                "AWS_PROFILE",
                "PYTHON_DOTENV_DISABLED",
            ),
        )
    )


def test_credentials_load_from_config_directory_and_remain_outside_config(tmp_path, monkeypatch):
    clear_aws(monkeypatch)
    config_dir = tmp_path / "project"
    config_dir.mkdir()
    config = config_dir / "config.toml"
    config.write_text('data_dir = "data"\n')
    (config_dir / ".env").write_text(
        "AWS_ACCESS_KEY_ID=testing-access\n"
        'AWS_SECRET_ACCESS_KEY="testing-${UNEXPANDED}"\n'
        "AWS_SESSION_TOKEN=testing-session\n"
    )
    other = tmp_path / "other"
    other.mkdir()
    (other / ".env").write_text("AWS_ACCESS_KEY_ID=wrong-directory\n")
    monkeypatch.chdir(other)
    loaded = load_config(config)
    assert os.environ["AWS_ACCESS_KEY_ID"] == "testing-access"
    assert os.environ["AWS_SECRET_ACCESS_KEY"] == "testing-${UNEXPANDED}"
    assert os.environ["AWS_SESSION_TOKEN"] == "testing-session"
    assert not any(key.startswith("AWS_") for key in asdict(loaded))
    credentials = boto3.Session().get_credentials().get_frozen_credentials()
    assert credentials.access_key == "testing-access"
    assert credentials.secret_key == "testing-${UNEXPANDED}"
    assert credentials.token == "testing-session"


def test_existing_environment_takes_precedence(tmp_path, monkeypatch):
    clear_aws(monkeypatch)
    monkeypatch.setenv("AWS_ACCESS_KEY_ID", "shell-access")
    monkeypatch.setenv("AWS_SECRET_ACCESS_KEY", "shell-secret")
    config = tmp_path / "config.toml"
    config.write_text("")
    (tmp_path / ".env").write_text(
        "AWS_ACCESS_KEY_ID=file-access\nAWS_SECRET_ACCESS_KEY=file-secret\n"
    )
    load_config(config)
    assert os.environ["AWS_ACCESS_KEY_ID"] == "shell-access"
    assert os.environ["AWS_SECRET_ACCESS_KEY"] == "shell-secret"


def test_missing_dotenv_keeps_local_only_mode_working(tmp_path, monkeypatch):
    clear_aws(monkeypatch)
    config = tmp_path / "config.toml"
    config.write_text("")
    loaded = load_config(config)
    assert loaded.bucket == ""
    assert "AWS_ACCESS_KEY_ID" not in os.environ
