"""Exercise registration feedback through the CLI with local boundary fixtures."""

import contextlib
import importlib
import socket
from pathlib import Path
from types import SimpleNamespace
from typing import Optional

import pytest
from click.testing import CliRunner
from graphql import DocumentNode, build_schema, execute_sync, print_ast, validate

from latch_cli import main
from latch_cli.utils import WorkflowType

registration = importlib.import_module("latch_cli.services.register.register")

# Relevant subset of console's generated WorkflowInfoCondition contract.
# isRelease is selectable, but is not an allowed condition/filter field.
WORKFLOW_SCHEMA = build_schema("""
    scalar BigInt
    input WorkflowInfoCondition {
        name: String
        ownerId: BigInt
        version: String
        removed: Boolean
    }
    type WorkflowInfo { id: BigInt!, isRelease: Boolean! }
    type WorkflowInfoConnection { nodes: [WorkflowInfo!]! }
    type Query {
        workflowInfos(condition: WorkflowInfoCondition, first: Int): WorkflowInfoConnection
    }
""")


@pytest.mark.parametrize("empty_polls", [0, 5])
@pytest.mark.parametrize(
    ("is_release", "has_release", "mark_as_release", "scenario"),
    [
        (False, True, False, "normal"),
        (False, False, False, "normal"),
        (True, True, False, "normal"),
        (False, True, True, "normal"),
        (False, True, False, "hint_failure"),
        (False, True, True, "ambiguous"),
        (False, True, False, "ambiguous"),
        (False, True, True, "missing"),
        (False, True, False, "missing"),
    ],
)
def test_registration_visibility_feedback(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
    *,
    empty_polls: int,
    is_release: bool,
    has_release: bool,
    mark_as_release: bool,
    scenario: str,
):
    """Only an unreleased version behind an existing release needs the hint."""
    monkeypatch.setenv("LATCH_SKIP_VERSION_CHECK", "1")
    monkeypatch.delenv("LATCH_REGISTER_BETA", raising=False)
    (tmp_path / ".latch").mkdir()

    def no_network(*_args: object, **_kwargs: object):
        pytest.fail("Registration fixtures must not access the network")

    monkeypatch.setattr(socket.socket, "connect", no_network)
    monkeypatch.setattr(main, "get_auth_header", lambda: "Bearer local-fixture")
    monkeypatch.setattr(main, "current_workspace", lambda: "1111")
    monkeypatch.setattr(
        registration, "get_workspaces", lambda: {"1111": {"name": "Fixture Team"}}
    )

    @contextlib.contextmanager
    def local_context(pkg_root: Path, **kwargs: object):
        assert kwargs["remote"] is False
        assert kwargs["account_id"] == "1111"
        yield SimpleNamespace(
            workflow_name="wf.fixture",
            version="1.0-wip",
            workflow_type=WorkflowType.latchbiosdk,
            default_container=SimpleNamespace(
                image_name="fixture:1.0-wip", pkg_dir=pkg_root, dockerfile=None
            ),
            container_map={},
            ssh_client=None,
            token="local-fixture",  # noqa: S106 -- never sent to a service
        )

    def serialize_fixture(
        _ctx: object, _image: str, _root: Path, output_dir: str, **_kwargs: object
    ):
        Path(output_dir, "fixture.pb").write_bytes(b"local test fixture")

    def register_fixture(protos: list[Path], _token: str, version: str, workspace: str):
        assert workspace == "1111"
        assert version == "1.0-wip"
        assert [p.read_bytes() for p in protos] == [b"local test fixture"]
        return {"success": True, "stdout": "Successfully registered file", "stderr": ""}

    mutations = []
    sleeps = []
    polls = []
    hints = []

    registered = {
        "id": "42",
        "name": "wf.fixture",
        "ownerId": "1111",
        "version": "1.0-wip",
        "isRelease": is_release,
        "removed": False,
    }
    versions = [
        # A stale row must not win link generation or --mark-as-release.
        {**registered, "id": "37", "removed": True},
        registered,
        {**registered, "id": "41", "version": "0.9", "isRelease": has_release},
        {
            **registered,
            "id": "40",
            "version": "0.8",
            "isRelease": True,
            "removed": True,
        },
        {**registered, "id": "39", "ownerId": "2222", "isRelease": True},
        {**registered, "id": "38", "name": "wf.other", "isRelease": True},
    ]

    if scenario == "ambiguous":
        versions.append({**registered, "id": "45"})
    if scenario == "missing":
        versions.remove(registered)

    def workflow_infos(
        _info: object, condition: dict[str, object], first: Optional[int] = None
    ):
        matching = [
            row
            for row in versions
            if all(row[key] == value for key, value in condition.items())
        ]
        return {"nodes": matching[:first]}

    def query_fixture(
        document: DocumentNode, variables: dict[str, str], *, max_retries: int = 5
    ):
        query = print_ast(document)
        if "mutation MarkWorkflowAsRelease" in query:
            mutations.append(variables)
            return {}
        family_query = "query familyVersions" in query
        expected = {"name": "wf.fixture", "ownerId": "1111"}
        if family_query:
            hints.append((variables, max_retries))
            if scenario == "hint_failure":
                raise TimeoutError
        else:
            polls.append(variables)
            expected["version"] = "1.0-wip"
        assert variables == expected
        assert validate(WORKFLOW_SCHEMA, document) == []
        response = execute_sync(
            WORKFLOW_SCHEMA,
            document,
            root_value={"workflowInfos": workflow_infos},
            variable_values=variables,
        )
        assert response.errors is None
        if not family_query and len(sleeps) < empty_polls:
            response.data["workflowInfos"]["nodes"] = []
        return response.data

    monkeypatch.setattr(registration, "_CentromereCtx", local_context)
    monkeypatch.setattr(registration, "_build_and_serialize", serialize_fixture)
    monkeypatch.setattr(registration, "register_serialized_pkg", register_fixture)
    monkeypatch.setattr(registration.l_gql, "execute", query_fixture)
    monkeypatch.setattr(registration.time, "sleep", sleeps.append)
    opened = []
    monkeypatch.setattr(registration.webbrowser, "open", opened.append)

    args = [
        "register",
        str(tmp_path),
        "--no-remote",
        "--yes",
        "--open",
        "--workspace-id",
        "1111",
    ]
    if mark_as_release:
        args.append("--mark-as-release")
    result = CliRunner().invoke(main.latch, args)
    unique = scenario not in {"ambiguous", "missing"}
    expected_exit = int(mark_as_release and not unique)
    assert result.exit_code == expected_exit, result.output + repr(result.exception)
    assert "Successfully registered workflow." in result.output
    assert sleeps == [1] * (5 if scenario == "missing" else empty_polls)
    assert len(polls) == len(sleeps) + 1
    assert ("Failed to query" in result.output) is (scenario == "missing")
    assert ("is not unique" in result.output) is (scenario == "ambiguous")
    assert ("Cannot mark" in result.output) is (not unique and mark_as_release)
    hint_needed = unique and not is_release and not mark_as_release
    assert hints == (
        [({"name": "wf.fixture", "ownerId": "1111"}, 0)] if hint_needed else []
    )
    expected_hint = hint_needed and has_release and scenario != "hint_failure"
    assert ("choose 'Non-Released'" in result.output) is expected_hint
    assert opened == (["https://console.latch.bio/workflows/42"] if unique else [])
    assert mutations == ([{"id": "42"}] if unique and mark_as_release else [])
