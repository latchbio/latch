import click


def require_local_registration(*, remote: bool) -> None:
    if remote:
        raise click.UsageError(
            "Remote workflow builds have been retired. Remove --remote and run "
            "latch register on a machine or CI runner with Docker running."
        )
