"""The timers' alerts (#33): what a unit records is what its alert reads, end to end in files."""

import pathlib
import re
import shutil
import subprocess
import time

import pytest
import yaml

ROOT = pathlib.Path(__file__).resolve().parent.parent
TASKS = {
    "audit-backup": ("quant-platform-backup.service", "qp-backup-late"),
    "audit-maintenance": ("quant-platform-maintenance.service", "qp-maintenance-late"),
}


def record(root: pathlib.Path, task: str) -> subprocess.CompletedProcess:
    (root / "scripts").mkdir(exist_ok=True)
    shutil.copy(ROOT / "scripts/record_task.sh", root / "scripts")
    return subprocess.run(
        ["bash", "scripts/record_task.sh", task],
        cwd=root,
        capture_output=True,
        text=True,
    )


def rule(uid: str) -> dict:
    groups = yaml.safe_load((ROOT / "alerts/rules.yml").read_text())["groups"]
    return next(r for g in groups for r in g["rules"] if r["uid"] == uid)


def test_a_success_is_recorded_readable_by_the_exporter(tmp_path):
    assert record(tmp_path, "audit-backup").returncode == 0
    directory = tmp_path / "run/textfile"
    assert [p.name for p in directory.iterdir()] == ["qp_task_audit-backup.prom"]
    path = directory / "qp_task_audit-backup.prom"
    assert path.stat().st_mode & 0o777 == 0o644
    assert directory.stat().st_mode & 0o005 == 0o005
    name, value = path.read_text().splitlines()[-1].split(" ")
    assert name == 'qp_task_last_success_timestamp_seconds{task="audit-backup"}'
    assert abs(time.time() - int(value)) < 60


def test_a_name_that_would_break_the_file_is_refused(tmp_path):
    assert record(tmp_path, 'x"} 1').returncode != 0
    assert not (tmp_path / "run").exists()


@pytest.mark.parametrize("task", TASKS)
def test_the_unit_records_the_task_its_alert_reads(task):
    unit, uid = TASKS[task]
    lines = (ROOT / "deploy" / unit).read_text().splitlines()
    # No `-` prefix: a success that cannot be recorded must show as a failed unit.
    assert f"ExecStartPost=/bin/bash scripts/record_task.sh {task}" in lines
    alert = rule(uid)
    assert f'{{task="{task}"}}' in alert["data"][0]["model"]["expr"]
    # The case of #33: a timer that was never installed has never written anything.
    assert alert["noDataState"] == "Alerting"


def test_git_creates_the_directory_and_ignores_its_content():
    """Not deploy.sh: it goes on with its old version after pulling a new one, so Docker would
    create the missing mount as root, and the units could not write there."""

    def git(*args):
        return subprocess.run(["git", *args], cwd=ROOT, capture_output=True, text=True)

    assert git("ls-files", "run").stdout.split() == ["run/textfile/.gitignore"]
    assert git("check-ignore", "run/textfile/qp_task_audit-backup.prom").returncode == 0


def test_prometheus_keeps_the_metric_and_the_exporter_reads_the_directory():
    config = yaml.safe_load((ROOT / "prometheus/prometheus.yml").read_text())
    jobs = {j["job_name"]: j for j in config["scrape_configs"]}
    keep = jobs["scheduled-tasks"]["metric_relabel_configs"][0]["regex"]
    assert re.fullmatch(keep, "qp_task_last_success_timestamp_seconds")
    compose = yaml.safe_load((ROOT / "docker-compose.yml").read_text())
    exporter = compose["services"]["node-exporter"]
    mount = next(v for v in exporter["volumes"] if v.startswith("./run/textfile:"))
    target = mount.split(":")[1]
    assert f"--collector.textfile.directory={target}" in exporter["command"]


def test_no_compose_command_of_the_runbook_swallows_the_ones_pasted_after_it():
    """`docker compose run` and `exec` read the terminal, even with -T: pasted with the lines that follow, it
    ate the installation of the timers."""
    blocks = re.findall(
        r"```bash\n(.*?)```", (ROOT / "docs/RUNBOOK.md").read_text(), re.S
    )
    lines = [line for block in blocks for line in block.splitlines()]
    runs = [line for line in lines if re.search("docker compose (run|exec)", line)]
    assert runs
    assert [line for line in runs if "</dev/null" not in line] == []
