import contextlib
import re
import shutil
import sys
import tempfile
import time
import webbrowser
from logging import getLogger
from pathlib import Path
from textwrap import dedent
from typing import Iterable, List, Optional

import click
import gql
from flytekit.core.workflow import WorkflowBase
from scp import SCPClient

import latch_sdk_gql.execute as l_gql
from latch.utils import current_workspace, get_workspaces
from latch_cli.centromere.ctx import _CentromereCtx
from latch_cli.centromere.utils import MaybeRemoteDir
from latch_cli.constants import latch_constants
from latch_cli.registration_build import require_local_registration
from latch_cli.services.register.constants import (
    ANSI_REGEX,
    EXPIRED_TOKEN_ERROR,
    MAX_LINES,
)
from latch_cli.services.register.utils import (
    DockerBuildLogItem,
    DockerPushAux,
    DockerPushLogItem,
    build_image,
    register_serialized_pkg,
    serialize_pkg_in_container,
    upload_image,
)
from latch_cli.utils import WorkflowType

log = getLogger(__name__)


def _delete_lines(num: int):
    """Deletes the previous len(lines) lines, assuming cursor is on a
    new line just below the first line to be deleted"""
    for i in range(num):
        click.echo("\x1b[1F\x1b[0G\x1b[2K", nl=False)


def _print_window(cur_lines: List[str], line: str):
    """Prints the lines curr_lines[1:] and line, overwriting curr_lines
    in the process"""
    if line == "":
        return cur_lines
    elif len(cur_lines) >= MAX_LINES:
        line = ANSI_REGEX.sub("", line)
        new_lines = cur_lines[len(cur_lines) - MAX_LINES + 1 :]
        new_lines.append(line)
        _delete_lines(len(cur_lines))
        for s in new_lines:
            click.echo("\x1b[38;5;245m" + s + "\x1b[0m")
        return new_lines
    else:
        click.echo("\x1b[38;5;245m" + line + "\x1b[0m")
        cur_lines.append(line)
        return cur_lines


docker_build_step_pat = re.compile("^Step [0-9]+/[0-9]+ :")


def _replace_task_protos(
    protos: List[Path], new_protos: List[Path], task_name: str
) -> List[Path]:
    """Replace a task's default-image protobuf with its custom-image version."""
    new_task_protos = {
        proto.name: proto for proto in new_protos if task_name in proto.name
    }

    return [new_task_protos.get(proto.name, proto) for proto in protos]


def print_and_write_build_logs(
    build_logs: Iterable[DockerBuildLogItem],
    image: str,
    pkg_root: Path,
    *,
    progress_plain: bool = False,
    write_build_logs: bool = True,
):
    click.secho("Building Docker image", bold=True)

    logs_path = pkg_root / ".latch" / ".logs" / image
    logs_path.mkdir(parents=True, exist_ok=True)

    if write_build_logs:
        click.echo(f"  Writing log to {click.style(logs_path, italic=True)}\n")

    with (logs_path / "docker-build-logs.txt").open("w") as save_file:

        def write(s: str):
            if not write_build_logs:
                return

            save_file.write(s)

        cur_lines: list[str] = []

        log.debug("Streaming docker logs")
        for x in build_logs:
            log.debug("Received: %s", x)

            # for dockerfile parse errors
            message = x.get("message")
            if message is not None:
                write(message)
                raise ValueError(message)

            lines = x.get("stream")
            error = x.get("error")
            if error is not None:
                write(error)
                click.secho(f"Error when building image:\n{error}", fg="red", bold=True)
                sys.exit(1)

            if lines is not None:
                write(lines)

                if progress_plain:
                    click.echo(lines, nl=False)
                    continue

                for line in lines.split("\n"):
                    term_width = shutil.get_terminal_size()[0]

                    if len(line) > term_width:
                        line = line[: term_width - 3] + "..."

                    if docker_build_step_pat.match(line):
                        _delete_lines(len(cur_lines))
                        cur_lines = []
                        click.secho(line, fg="blue")
                    else:
                        cur_lines = _print_window(cur_lines, line)

        if not progress_plain:
            _delete_lines(len(cur_lines))


# todo(ayush): this sucks
def print_upload_logs(
    upload_image_logs: Iterable[DockerPushLogItem],
    image: str,
    *,
    print_header: bool = True,
) -> Optional[str]:
    """Render the stream, and return the digest of what the registry stored.

    The stream is a single-pass iterator, so the digest is picked out during the same
    traversal that renders it.

    Returns:
        The digest the registry reported, or None if the stream carried none. A pull
        stream never carries one, so only a caller that pushed should ask.
    """
    if print_header:
        click.secho("Uploading Docker image", bold=True)

    prog_map: dict[str, Optional[str]] = {}

    def _pp_prog_map(prog_map: dict[str, Optional[str]], prev_lines: int) -> int:
        if prev_lines > 0:
            click.echo("\x1b[2K\x1b[1E" * prev_lines + f"\x1b[{prev_lines}F", nl=False)

        prog_chunk = ""
        i = 0
        for id, prog in prog_map.items():
            if prog is None:
                continue

            prog_chunk += f"{id} ~ {prog}\n"
            i += 1

        if prog_chunk == "":
            return 0

        click.echo(prog_chunk + f"\x1b[{i}A", nl=False)

        return i

    def _move_below_progress(prev_lines: int) -> None:
        # the cursor sits at the top of the progress block. Move below it so that the
        # next line, and whatever the caller prints next, do not overwrite a row.
        if prev_lines > 0:
            click.echo(f"\x1b[{prev_lines}E", nl=False)

    prev_lines = 0
    digest: Optional[str] = None

    for x in upload_image_logs:
        error = x.get("error")
        if error is not None:
            _move_below_progress(prev_lines)

            if EXPIRED_TOKEN_ERROR in error:
                click.secho(
                    f"Docker authorization token for {image} is expired.",
                    fg="red",
                    bold=True,
                )
            else:
                click.secho(error, fg="red", bold=True)

            raise click.exceptions.Exit(1)

        aux: Optional[DockerPushAux] = x.get("aux")
        if aux is not None and aux.get("Digest"):
            digest = aux["Digest"]

        # status-only items carry no id, and would collide on a single None key
        layer_id = x.get("id")
        if layer_id is None:
            continue

        prog_map[layer_id] = x.get("progress")
        prev_lines = _pp_prog_map(prog_map, prev_lines)

    _move_below_progress(prev_lines)

    if digest is not None:
        click.secho(f"digest: {digest}", dim=True, italic=True)

    return digest


def _print_reg_resp(resp, image):
    click.secho(f"Registering workflow {image}", bold=True)
    version = image.split(":")[1]

    if not resp.get("success"):
        error_str = f"Failed:\n\n"
        if resp.get("stderr") is not None:
            for line in resp.get("stderr").split("\n"):
                if not line:
                    continue

                if line.startswith('{"json"'):
                    continue

                error_str += line + "\n"

        error_code = 1
        if "task with different structure already exists" in error_str:
            error_str = (
                f"Version {version} already exists. Make sure that you've saved any"
                " changes you made."
            )
            error_code = 2

        click.secho(f"\n{error_str}", fg="red", bold=True)
        raise click.exceptions.Exit(error_code)
    elif not "Successfully registered file" in resp["stdout"]:
        click.secho(
            f"\nVersion ({version}) already exists."
            " Make sure that you've saved any changes you made.",
            fg="red",
            bold=True,
        )
        raise click.exceptions.Exit(2)

    click.echo(resp.get("stdout"))


def print_serialize_logs(serialize_logs, image):
    click.secho(f"\nSerializing workflow", bold=True)
    for x in serialize_logs:
        click.echo(x, nl=False)


def _build_and_serialize(
    ctx: _CentromereCtx,
    image_name: str,
    context_path: Path,
    tmp_dir: str,
    dockerfile: Optional[Path] = None,
    *,
    progress_plain: bool = False,
    sm_jit_wf: Optional[WorkflowBase] = None,
):
    log.debug("_build_and_serialize")
    assert ctx.pkg_root is not None

    image_build_logs = build_image(ctx, image_name, context_path, dockerfile)
    print_and_write_build_logs(
        image_build_logs, image_name, ctx.pkg_root, progress_plain=progress_plain
    )

    if ctx.workflow_type == WorkflowType.snakemake:
        from ...snakemake.serialize import (
            JITRegisterWorkflow,
            serialize_jit_register_workflow,
        )

        assert sm_jit_wf is not None and isinstance(sm_jit_wf, JITRegisterWorkflow)
        assert ctx.dkr_repo is not None

        serialize_jit_register_workflow(sm_jit_wf, tmp_dir, image_name, ctx.dkr_repo)
    else:
        serialize_logs, container_id = serialize_pkg_in_container(
            ctx, image_name, tmp_dir, ctx.workflow_name
        )
        print_serialize_logs(serialize_logs, image_name)

        assert ctx.dkr_client is not None
        exit_status = ctx.dkr_client.wait(container_id)
        if exit_status["StatusCode"] != 0:
            click.secho("\nWorkflow failed to serialize", fg="red", bold=True)
            if "TypeTransformerFailedError" in "".join(serialize_logs):
                file_to_update = (
                    "latch_metadata/parameters.py"
                    if ctx.workflow_type
                    in (WorkflowType.nextflow, WorkflowType.snakemake)
                    else "workflow function"
                )
                click.secho(
                    dedent(f"""
                    This is likely caused by a type mismatch between the type of one of
                    your input parameters and the type of the default value for that
                    parameter.

                    To fix this, ensure that the default value for each parameter matches
                    the type of the parameter itself in your {file_to_update}.

                    For example, if you have a parameter `x: float` and the default value
                    `x = 200000`, you will need to update the default value of x to
                    `200000.0`.
                    """),
                    fg="red",
                )

            sys.exit(1)

        ctx.dkr_client.remove_container(container_id)

    click.echo()
    upload_image_logs = upload_image(ctx, image_name)
    print_upload_logs(upload_image_logs, image_name)


def _recursive_list(directory: Path) -> List[Path]:
    res: List[Path] = []

    stack: List[Path] = [directory]
    while len(stack) > 0:
        cur = stack.pop()
        for x in cur.iterdir():
            res.append(x)

            if x.is_dir():
                stack.append(x)

    return res


def _has_release(name: str, workspace_id: str) -> bool:
    # This lookup provides a hint only. Do not retry or fail registration if
    # the server cannot return the workflow family's release flags.
    try:
        result = l_gql.execute(
            gql.gql("""
                query familyVersions($name: String!, $ownerId: BigInt!) {
                    workflowInfos(condition: {name: $name, ownerId: $ownerId, removed: false}) {
                        nodes { isRelease }
                    }
                }
            """),
            {"name": name, "ownerId": workspace_id},
            max_retries=0,
        )
        return any(v["isRelease"] for v in result["workflowInfos"]["nodes"])
    except Exception:
        log.debug("Workflow release information unavailable")
        return False


def register(
    pkg_root: str,
    *,
    disable_auto_version: bool = False,
    remote: bool = False,
    open: bool = False,
    skip_confirmation: bool = False,
    wf_module: Optional[str] = None,
    metadata_root: Optional[Path] = None,
    snakefile: Optional[Path] = None,
    nf_script: Optional[Path] = None,
    nf_execution_profile: Optional[str] = None,
    progress_plain: bool = False,
    cache_tasks: bool = False,
    use_new_centromere: bool = False,
    mark_as_release: bool = False,
    dockerfile_path: Optional[Path] = None,
    workspace_id: Optional[str] = None,
):
    """Registers a workflow, defined as python code, with Latch.

    Kicks off a three-legged OAuth2.0 flow outlined in `RFC6749`_.  Logic
    scaffolding this flow and detailed documentation can be found in the
    `latch.auth` package

    From a high-level, the user will be redirected to a browser and prompted to
    login. The SDK meanwhile spins up a callback server on a separate thread
    that will be hit when the browser login is successful with an access token.

    .. _RFC6749:
        https://datatracker.ietf.org/doc/html/rfc6749

    The major constituent steps are:

        - Constructing a Docker image
        - Serializing flyte objects within an instantiated container
        - Uploading the container with a latch-owned registry
        - Registering serialized objects + the container with latch.

    The Docker image is constructed by inferring relevant files + dependencies
    from the workflow package code itself. If a Dockerfile is provided
    explicitly, it will be used for image construction instead.

    The registration flow makes heavy use of `Flyte`_, and while the Latch SDK
    modifies many components to play nicely with Latch, eg. platform API,
    user-specific auth, the underlying concepts are nicely summarized in the
    `flytekit documentation`_.

    Args:
        pkg_root: A valid path pointing to the worklow code a user wishes to
            register. The path can be absolute or relative. The path is always
            a directory, with its structure exactly as constructed and
            described in the `cli.services.init` function.


    Example:
        >>> register("./example_workflow")

    .. _Flyte:
        https://docs.flyte.org
    .. _flytekit documentation:
        https://docs.flyte.org/en/latest/concepts/registration.html
    """

    require_local_registration(remote=remote)

    if snakefile is not None:
        try:
            import snakemake
        except ImportError as e:
            click.secho("\n`snakemake` package is not installed.", fg="red", bold=True)
            sys.exit(1)

    if workspace_id is None:
        workspace_id = current_workspace()

    with _CentromereCtx(
        Path(pkg_root),
        disable_auto_version=disable_auto_version,
        remote=remote,
        wf_module=wf_module,
        metadata_root=metadata_root,
        snakefile=snakefile,
        nf_script=nf_script,
        use_new_centromere=use_new_centromere,
        overwrite=skip_confirmation,
        dockerfile_path=dockerfile_path,
        account_id=workspace_id,
    ) as ctx:
        assert ctx.workflow_name is not None, "Unable to determine workflow name"
        assert ctx.version is not None, "Unable to determine workflow version"

        # todo(maximsmol): we really want the workflow display name here
        click.echo(
            " ".join([
                click.style("Workflow name:", fg="bright_blue"),
                ctx.workflow_name,
            ])
        )
        click.echo(" ".join([click.style("Version:", fg="bright_blue"), ctx.version]))

        workspaces = get_workspaces()

        if workspace_id not in workspaces:
            click.secho(
                f"User does not have permission to access workspace {workspace_id}.",
                fg="red",
                bold=True,
            )
            raise click.exceptions.Exit(1)

        ws_name = next(
            (x[1]["name"] for x in workspaces.items() if x[0] == workspace_id), "N/A"
        )
        click.echo(
            " ".join([
                click.style("Target workspace:", fg="bright_blue"),
                ws_name,
                f"({workspace_id})",
            ])
        )
        click.echo(
            " ".join([
                click.style("Workflow root:", fg="bright_blue"),
                str(ctx.default_container.pkg_dir),
            ])
        )

        click.echo(
            " ".join([
                click.style("Workflow type:", fg="bright_blue"),
                ctx.workflow_type.value,
            ])
        )
        if ctx.workflow_type == WorkflowType.snakemake:
            click.echo(
                " ".join([
                    click.style("Snakefile:", fg="bright_blue"),
                    str(ctx.snakefile),
                ])
            )
        elif ctx.workflow_type == WorkflowType.nextflow:
            click.echo(
                " ".join([
                    click.style("NF script:", fg="bright_blue"),
                    str(ctx.nf_script),
                ])
            )

        if use_new_centromere:
            click.secho("Using experimental registration server.", fg="yellow")

        if not skip_confirmation:
            if not click.confirm("Start registration?"):
                click.secho("Cancelled", bold=True)
                return
        else:
            click.secho("Skipping confirmation because of --yes", bold=True)

        sm_jit_wf = None
        if ctx.workflow_type == WorkflowType.snakemake:
            assert ctx.snakefile is not None
            assert ctx.version is not None

            from ...snakemake.serialize import generate_jit_register_code
            from ...snakemake.workflow import build_jit_register_wrapper

            sm_jit_wf = build_jit_register_wrapper(
                cache_tasks, ctx.git_commit_hash, ctx.git_is_dirty
            )
            generate_jit_register_code(
                sm_jit_wf,
                ctx.pkg_root,
                ctx.metadata_root,
                ctx.snakefile,
                ctx.version,
                ctx.default_container.image_name,
                workspace_id,
            )
        elif ctx.workflow_type == WorkflowType.nextflow:
            assert ctx.nf_script is not None
            assert ctx.pkg_root is not None

            from ...nextflow.workflow import generate_nextflow_workflow

            dest = ctx.pkg_root / "wf" / "entrypoint.py"
            dest.parent.mkdir(exist_ok=True)
            generate_nextflow_workflow(
                ctx.pkg_root,
                ctx.metadata_root,
                ctx.nf_script,
                dest,
                execution_profile=nf_execution_profile,
            )

        click.secho("\nInitializing registration", bold=True)
        transport = None
        scp = None

        click.echo(
            " ".join([
                click.style("Docker Image:", fg="bright_blue"),
                ctx.default_container.image_name,
            ])
        )
        click.echo()

        if remote:
            click.secho("Connecting to remote server for docker build\n", bold=True)

            log.debug("Getting ssh transport")
            assert ctx.ssh_client is not None
            transport = ctx.ssh_client.get_transport()

            log.debug("Making SCP client")
            assert transport is not None
            scp = SCPClient(transport=transport, sanitize=lambda x: x)

        with contextlib.ExitStack() as stack:
            # We serialize locally with snakemake projects
            remote_dir_client = None
            if snakefile is None:
                remote_dir_client = ctx.ssh_client

            td: str = stack.enter_context(
                MaybeRemoteDir(
                    remote_dir_client, getattr(ctx, "remote_conn_info", None)
                )
            )

            _build_and_serialize(
                ctx,
                ctx.default_container.image_name,
                ctx.default_container.pkg_dir,
                td,
                dockerfile=ctx.default_container.dockerfile,
                progress_plain=progress_plain,
                sm_jit_wf=sm_jit_wf,
            )

            if remote and snakefile is None:
                local_td = Path(stack.enter_context(tempfile.TemporaryDirectory()))

                assert scp is not None
                scp.get(f"{td}/*", local_path=str(local_td), recursive=True)
            else:
                local_td = Path(td)

            protos = _recursive_list(local_td)

            for task_name, container in ctx.container_map.items():
                task_td = stack.enter_context(
                    MaybeRemoteDir(ctx.ssh_client, ctx.remote_conn_info)
                )
                try:
                    _build_and_serialize(
                        ctx,
                        container.image_name,
                        ctx.default_container.pkg_dir,
                        task_td,
                        dockerfile=container.dockerfile,
                        progress_plain=progress_plain,
                    )

                    if remote:
                        local_task_td = Path(
                            stack.enter_context(tempfile.TemporaryDirectory())
                        )

                        assert scp is not None
                        scp.get(
                            f"{task_td}/*",
                            local_path=str(local_task_td),
                            recursive=True,
                        )
                    else:
                        local_task_td = Path(task_td)

                    new_protos = _recursive_list(local_task_td)

                    protos = _replace_task_protos(protos, new_protos, task_name)
                except TypeError as e:
                    raise ValueError(
                        "The path to your provided dockerfile ",
                        f"{container.dockerfile} given to {task_name} is invalid.",
                    ) from e

            reg_resp = register_serialized_pkg(
                protos, ctx.token, ctx.version, workspace_id
            )
            _print_reg_resp(reg_resp, ctx.default_container.image_name)

            click.secho("Successfully registered workflow.", fg="green", bold=True)

            wf_infos = []
            retries = 0

            wf_name = ctx.workflow_name

            name_path = Path(pkg_root) / latch_constants.pkg_workflow_name
            if not name_path.exists():
                name_path.write_text(ctx.workflow_name)

            while len(wf_infos) == 0:
                workflow_query = l_gql.execute(
                    gql.gql("""
                    query workflowQuery($name: String, $ownerId: BigInt, $version: String) {
                        workflowInfos(
                            first: 2
                            condition: {name: $name, ownerId: $ownerId, version: $version, removed: false}
                        ) {
                            nodes {
                                id
                                isRelease
                            }
                        }
                    }
                    """),
                    {"name": wf_name, "version": ctx.version, "ownerId": workspace_id},
                )
                wf_infos = workflow_query["workflowInfos"]["nodes"]
                if wf_infos:
                    break

                if retries >= 5:
                    click.secho(
                        "Failed to query workflow ID in 5 seconds.", fg="red", bold=True
                    )
                    click.secho(
                        "This could be due to high demand or a bug in the platform.",
                        fg="red",
                    )
                    click.secho(
                        "If the workflow is not visible in latch console, contact"
                        " support.",
                        fg="red",
                    )
                    break

                retries += 1
                time.sleep(1)

            if len(wf_infos) != 1:
                if wf_infos:
                    click.secho(
                        f"Workflow {ctx.workflow_name}:{ctx.version} is not unique."
                        " Cannot determine the Console link.",
                        fg="yellow",
                    )
                if mark_as_release:
                    raise click.ClickException(
                        "Cannot mark this version as a release without a unique workflow ID."
                    )
                return

            wf_id = wf_infos[0]["id"]
            url = f"https://console.latch.bio/workflows/{wf_id}"
            click.secho(url, fg="green")

            if mark_as_release:
                l_gql.execute(
                    gql.gql("""
                    mutation MarkWorkflowAsRelease($id: BigInt!) {
                        updateWorkflowInfo(input: {patch: {isRelease: true}, id: $id}) {
                            clientMutationId
                        }
                    }
                    """),
                    {"id": wf_id},
                )
                click.secho("Workflow marked as release", fg="green")
            elif wf_infos[0]["isRelease"] is False and _has_release(
                wf_name, workspace_id
            ):
                click.secho(
                    "This version is not marked as a release. The workflow already"
                    " has released versions, so the console's default workflow"
                    " list shows a released version instead. To find this version,"
                    " open the workflow and choose 'Non-Released' in the version"
                    " selector.",
                    fg="yellow",
                )

            if open:
                webbrowser.open(url)
