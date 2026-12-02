"""The promoted worker release is default; frozen releases remain selectable."""

import sys

import pytest

from blobforge import cli


@pytest.mark.parametrize("explicit", [None, "v3", "v4", "v5", "v6", "v7", "v8", "v9", "v10"])
def test_mistral_worker_release_selection(monkeypatch, explicit):
    captured = []
    monkeypatch.setattr(cli, "cmd_recipe_worker", lambda args: captured.append(args))
    arguments = ["blobforge", "recipe-worker", "--max-pages", "100",
                 "--max-cost-usd", "1.0", "--confirm-api-rights"]
    if explicit is not None:
        arguments.extend(["--mistral-recipe", explicit])
    monkeypatch.setattr(sys, "argv", arguments)
    with pytest.raises(SystemExit) as stopped:
        cli.main()
    assert stopped.value.code == 0
    assert captured[0].mistral_recipe == (explicit or "v10")


def cli_parser_args(monkeypatch, arguments):
    seen = []
    monkeypatch.setattr(cli, "cmd_recipe_worker", lambda args: seen.append(args))
    monkeypatch.setattr(sys, "argv", ["blobforge", "recipe-worker", *arguments])
    with pytest.raises(SystemExit):
        cli.main()
    return seen[0]


def test_marker_worker_needs_no_api_key_rights_or_caps(monkeypatch):
    command = cli.cmd_recipe_worker
    args = cli_parser_args(monkeypatch, ["--provider", "marker"])
    monkeypatch.setattr(cli, "cmd_recipe_worker", command)
    captured = []
    monkeypatch.setattr(cli, "_run_recipe_worker", lambda a, url, token, recipes: captured.append(recipes) or 0)
    monkeypatch.setenv("BLOBFORGE_COORDINATOR_URL", "http://coordinator")
    monkeypatch.setenv("BLOBFORGE_COORDINATOR_TOKEN", "t" * 32)
    assert cli.cmd_recipe_worker(args) == 0
    assert [recipe.backend for recipe in captured[0]] == ["marker-pdf-enriched"]


def test_hosted_worker_still_requires_caps(monkeypatch, capsys):
    command = cli.cmd_recipe_worker
    args = cli_parser_args(monkeypatch, ["--provider", "mistral", "--confirm-api-rights"])
    monkeypatch.setattr(cli, "cmd_recipe_worker", command)
    monkeypatch.setenv("BLOBFORGE_COORDINATOR_URL", "http://coordinator")
    monkeypatch.setenv("BLOBFORGE_COORDINATOR_TOKEN", "t" * 32)
    assert cli.cmd_recipe_worker(args) == 1
    assert "--max-pages and --max-cost-usd" in capsys.readouterr().out


def test_marker_worker_accepts_run_windows(monkeypatch):
    command = cli.cmd_recipe_worker
    args = cli_parser_args(monkeypatch, ["--provider", "marker", "--run-window", "22:00-06:00",
                                         "--abort-outside-window"])
    monkeypatch.setattr(cli, "cmd_recipe_worker", command)
    assert args.run_window == ["22:00-06:00"] and args.abort_outside_window
