"""Register a workflow whose task has its own Dockerfile."""

import importlib
import socket
from pathlib import Path

import pytest

from latch_cli.centromere import ctx as centromere

registration = importlib.import_module("latch_cli.services.register.register")

WORKFLOW_SOURCE = """\
from latch.resources.tasks import small_task
from latch.resources.workflow import workflow


@small_task(dockerfile="Dockerfile.task")
def custom_image_task(x: int) -> int:
    return x


@workflow
def foo(x: int = 1) -> int:
    return custom_image_task(x=x)
"""


def test_local_registration_builds_task_dockerfile(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
):
    (tmp_path / "wf").mkdir()
    (tmp_path / "wf" / "__init__.py").write_text(WORKFLOW_SOURCE)
    (tmp_path / "Dockerfile").touch()
    (tmp_path / "Dockerfile.task").touch()

    def no_network(*_args: object, **_kwargs: object):
        pytest.fail("Registration fixtures must not access the network")

    monkeypatch.setattr(socket.socket, "connect", no_network)
    monkeypatch.setattr(centromere, "retrieve_or_login", lambda: "local-fixture")
    monkeypatch.setattr(centromere, "_construct_dkr_client", lambda: None)
    monkeypatch.setattr(
        centromere._CentromereCtx,  # ruff: ignore[private-member-access]
        "nucleus_check_version",
        lambda *_args: False,
    )
    monkeypatch.setattr(
        registration, "get_workspaces", lambda: {"1111": {"name": "Fixture Team"}}
    )

    def serialize_fixture(
        _ctx: object,
        _image: str,
        _root: Path,
        output_dir: str,
        *,
        dockerfile: Path,
        **_kwargs: object,
    ):
        proto = Path(output_dir, "wf.__init__.custom_image_task.pb")
        proto.write_text(dockerfile.name, encoding="utf-8")

    registered = []

    def register_fixture(protos: list[Path], *_args: object):
        registered.extend(p.read_text(encoding="utf-8") for p in protos)
        return {"success": True, "stdout": "Successfully registered file", "stderr": ""}

    monkeypatch.setattr(registration, "_build_and_serialize", serialize_fixture)
    monkeypatch.setattr(registration, "register_serialized_pkg", register_fixture)
    monkeypatch.setattr(
        registration.l_gql,
        "execute",
        lambda *_args, **_kwargs: {
            "workflowInfos": {"nodes": [{"id": "42", "isRelease": True}]}
        },
    )

    registration.register(
        str(tmp_path),
        disable_auto_version=True,
        skip_confirmation=True,
        workspace_id="1111",
    )

    assert registered == ["Dockerfile.task"]
