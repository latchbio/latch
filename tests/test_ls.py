"""Test the ls CLI without a live account or credentials."""

import socket
from types import SimpleNamespace

import pytest
from click.testing import CliRunner
from graphql import DocumentNode, print_ast

from latch_cli import main
from latch_cli.services import ls as ls_service
from latch_cli.utils import path as path_utils


@pytest.fixture(params=[{"id": "1111"}, None])
def local_ls(monkeypatch: pytest.MonkeyPatch, request: pytest.FixtureRequest):
    monkeypatch.setenv("LATCH_SKIP_VERSION_CHECK", "1")
    monkeypatch.setattr(main, "get_auth_header", lambda: "Bearer local-fixture")
    monkeypatch.setattr(path_utils, "user_config", SimpleNamespace(workspace_id="1111"))

    def no_network(*_args: object, **_kwargs: object):
        pytest.fail("ls fixtures must not access the network")

    monkeypatch.setattr(socket.socket, "connect", no_network)
    calls = []

    def query_fixture(document: DocumentNode, variables: dict[str, str]):
        assert "query LdataInfo" in print_ast(document)
        calls.append(variables["argPath"])
        children = [
            {"child": {"name": "z-dir", "type": "DIR", "ldataObjectMeta": None}},
            {
                "child": {
                    "name": "a-file.txt",
                    "type": "OBJ",
                    "ldataObjectMeta": {"contentSize": 12, "modifyTime": None},
                }
            },
        ]
        return {
            "accountInfoCurrent": request.param,
            "ldataResolvePathData": None
            if variables["argPath"].endswith("/missing")
            else {
                "name": "fixture",
                "type": "DIR",
                "ldataObjectMeta": None,
                "finalLinkTarget": {"childLdataTreeEdges": {"nodes": children}},
            },
        }

    monkeypatch.setattr(ls_service, "execute", query_fixture)
    return calls


@pytest.mark.parametrize(
    ("args", "expected_path", "expected_names"),
    [
        ([], "latch://1111.account/", ["a-file.txt", "z-dir/"]),
        (["/folder"], "latch://1111.account/folder", ["a-file.txt", "z-dir/"]),
        (
            ["--group-directories-first"],
            "latch://1111.account/",
            ["z-dir/", "a-file.txt"],
        ),
    ],
)
def test_ls(
    local_ls: list[str], args: list[str], expected_path: str, expected_names: list[str]
):
    result = CliRunner().invoke(main.latch, ["ls", *args])
    assert result.exit_code == 0, result.output + repr(result.exception)
    assert local_ls == [expected_path]
    assert "Size" in result.output
    assert [
        line.split()[-1] for line in result.output.splitlines()[1:]
    ] == expected_names
    assert "12" in result.output


def test_ls_missing_directory(local_ls: list[str]):
    result = CliRunner().invoke(main.latch, ["ls", "/missing"])
    assert result.exit_code == 1
    assert local_ls == ["latch://1111.account/missing"]
    assert "no such directory" in result.output
    assert "Account 1111" in result.output or "Your account" in result.output
