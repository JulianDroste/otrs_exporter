"""Importing the exporter must not perform I/O."""

import os
import subprocess
import sys
import textwrap
from pathlib import Path

_SRC_DIR = Path(__file__).resolve().parents[1] / "src"

_IMPORT_SCRIPT = textwrap.dedent(
    """
    import os
    import sys

    _WATCHED_PREFIXES = (os.environ["OTRS_EXP_TEST_WATCH"], "/opt/otrs", "/dev/shm")


    def _guard(event, args):
        if event in {"socket.connect", "socket.getaddrinfo", "socket.gethostbyname", "socket.sendto"}:
            raise AssertionError(f"network access while importing: {event}")
        if event in {"subprocess.Popen", "os.system"}:
            raise AssertionError(f"process spawned while importing: {event}")
        if event == "open" and args and isinstance(args[0], (str, bytes)):
            path = os.fsdecode(args[0])
            if path.startswith(_WATCHED_PREFIXES):
                raise AssertionError(f"file access while importing: {path}")


    sys.addaudithook(_guard)

    import otrs_exporter.db.api
    import otrs_exporter.main
    import otrs_exporter.otrs.collector
    """
)


def test_import_performs_no_io(tmp_path: Path) -> None:
    """Importing every application module touches neither OTRS files nor the network."""
    env = {
        **os.environ,
        "PYTHONPATH": str(_SRC_DIR),
        "OTRS_EXP_TEST_WATCH": str(tmp_path),
        "OTRS_EXP_LOG_PATH": str(tmp_path / "SchedulerTaskWorkerERR.log"),
        "OTRS_EXP_LOG_OFFSET": str(tmp_path / "logfile.offset"),
        "OTRS_EXP_OTRS_CONSOLE": str(tmp_path / "otrs.Console.pl"),
    }

    completed = subprocess.run(  # noqa: S603
        [sys.executable, "-c", _IMPORT_SCRIPT],
        env=env,
        capture_output=True,
        text=True,
        check=False,
    )

    assert completed.returncode == 0, completed.stderr
