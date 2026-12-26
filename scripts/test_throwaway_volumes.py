"""test_migrations.sh removes its Postgres WITH its anonymous volume (#28)."""

import os
import pathlib
import subprocess

ROOT = pathlib.Path(__file__).resolve().parent.parent


def test_the_throwaway_postgres_is_removed_with_its_volume(tmp_path):
    # A stand-in for docker that notes its arguments and fails `run`, so the script stops there
    # and leaves through its cleanup.
    log = tmp_path / "calls"
    fake = tmp_path / "docker"
    fake.write_text(f'#!/bin/sh\necho "$*" >>"{log}"\n[ "$1" != run ]\n')
    fake.chmod(0o755)
    env = {**os.environ, "PATH": f"{tmp_path}:{os.environ['PATH']}"}
    result = subprocess.run(
        ["bash", "scripts/test_migrations.sh"], cwd=ROOT, env=env, capture_output=True
    )
    assert result.returncode != 0
    calls = log.read_text().splitlines()
    assert any(call.startswith("run ") for call in calls)
    removals = [call.split() for call in calls if call.startswith("rm ")]
    assert len(removals) == 2  # before the run, and on exit
    assert all("-v" in removal for removal in removals)
