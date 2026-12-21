from pathlib import Path
from typing import Callable, Optional

import click
import pytest
from click.testing import CliRunner

from latch_cli import main
from latch_cli.services.register import register
from latch_cli.services.register.staging import register_staging


@pytest.mark.parametrize("beta", [None, "1"])
@pytest.mark.parametrize("staging", [False, True])
def test_retired_builder(
    monkeypatch: pytest.MonkeyPatch, beta: Optional[str], *, staging: bool
):
    monkeypatch.setenv("LATCH_SKIP_VERSION_CHECK", "1")
    monkeypatch.setattr(main, "_require_login", lambda: pytest.fail("login attempted"))
    args = ["register", "--remote", "."]
    if staging:
        args.insert(1, "--staging")
    result = CliRunner().invoke(main.latch, args, env={"LATCH_REGISTER_BETA": beta})
    assert result.exit_code == 2, result.output
    assert "Remove --remote" in result.output
    assert "Docker" in result.output
    assert "Traceback" not in result.output


@pytest.mark.parametrize("entry", [register, register_staging])
def test_programmatic_remote_registration(entry: Callable[..., object]):
    with pytest.raises(click.UsageError, match="Remove --remote"):
        entry(Path(), remote=True)


@pytest.mark.parametrize("options", [[], ["--no-remote"]])
def test_local_registration(monkeypatch: pytest.MonkeyPatch, options: list[str]):
    monkeypatch.setenv("LATCH_SKIP_VERSION_CHECK", "1")
    monkeypatch.setattr(main, "_require_login", lambda: None)
    monkeypatch.setattr(main, "current_workspace", lambda: "123")
    calls = []
    monkeypatch.setattr(
        "latch_cli.services.register.register",
        lambda *_args, **kwargs: calls.append(kwargs["remote"]),
    )
    result = CliRunner().invoke(main.latch, ["register", *options, "."])
    assert result.exit_code == 0, result.output
    assert calls == [False]
