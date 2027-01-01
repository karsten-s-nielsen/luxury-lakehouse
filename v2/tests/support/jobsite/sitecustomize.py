"""What a real job does not have (delegation spec D20): the installed distribution `lakehouse`.

A job installs the locked packages without the project and takes the code of the release from `PYTHONPATH`. The test
environment has the project installed, so a lookup of its version passes in a test and fails in each unit of a real
job (run 1 of 2026-12-30). `delegatekit.job_environment` puts this folder first on the path of a worker process, and
each child process of the worker gets it too.
"""

from importlib import metadata

_from_name = metadata.Distribution.from_name


def _of_a_job(name: str) -> metadata.Distribution:
    if name == "lakehouse":
        raise metadata.PackageNotFoundError(name)
    return _from_name(name)


metadata.Distribution.from_name = staticmethod(_of_a_job)  # pyright: ignore[reportAttributeAccessIssue]
