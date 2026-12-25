"""Deployment contracts checked without starting containers (#158)."""

import json
import os
import re
import shutil
import subprocess
from pathlib import Path

import pytest
import yaml

ROOT = Path(__file__).resolve().parents[2]
COMPOSE = ROOT / "deploy/compose/compose.yaml"
MONITORING = COMPOSE.parent / "monitoring"


def load(path):
    return yaml.safe_load(path.read_text())


def documented_limits(text):
    limits = {}
    for line in text.splitlines():
        cells = [cell.strip().replace("`", "") for cell in line.split("|")[1:-1]]
        if len(cells) < 2:
            continue
        memory = re.fullmatch(r"(\d+) MB(?: each)?", cells[1])
        if not memory:
            continue
        names = cells[0].split(" (")[0].split(", ")
        for name in names:
            limits[name] = int(memory[1])
    return limits


def output_volume(checkout):
    """Runs a copy of scripts/output-volume.sh as if it were in checkout."""
    (checkout / "scripts").mkdir(parents=True, exist_ok=True)
    (checkout / "deploy/compose").mkdir(parents=True, exist_ok=True)
    script = checkout / "scripts/output-volume.sh"
    shutil.copy(ROOT / "scripts/output-volume.sh", script)
    return subprocess.run(
        ["sh", str(script)], check=True, capture_output=True, text=True
    ).stdout.strip()


def test_each_checkout_gets_its_own_output_volume(tmp_path):
    # A project-named volume was shared by every checkout on the machine and
    # deleted by any one's cluster-down; each checkout now names its own.
    first = output_volume(tmp_path / "mr one")
    again = output_volume(tmp_path / "mr one")
    other = output_volume(tmp_path / "elsewhere" / "mr one")
    assert first == again
    assert first != other
    for name in (first, other):
        assert re.fullmatch(r"mapreduce_output_mr_one_[0-9a-f]{8}", name), name
    assert (tmp_path / "mr one/deploy/compose/.env").read_text() == f"MR_OUTPUT_VOLUME={first}\n"


def test_output_volume_is_never_a_fixed_name():
    # Compose takes the name from MR_OUTPUT_VOLUME and stops without it, and
    # nothing mounts a volume by a literal name.
    name = load(COMPOSE)["volumes"]["output"]["name"]
    assert name.startswith("${MR_OUTPUT_VOLUME:?"), name
    paths = ["Makefile", "bench/codecs.sh", "bench/experiments.sh", "bench/run.sh"]
    for path in paths:
        text = (ROOT / path).read_text()
        assert not re.search(r"-v mapreduce_[A-Za-z_-]*:/out", text), path
        assert "MR_OUTPUT_VOLUME" in text, path
    for path in [*paths[1:], "scripts/chaos.sh", "scripts/e2e.sh", "scripts/soak.sh"]:
        assert "scripts/output-volume.sh" in (ROOT / path).read_text(), path


def test_compose_memory_limits_match_vm_documentation():
    services = load(COMPOSE)["services"]
    documented = documented_limits((ROOT / "docs/cluster-vm.md").read_text())
    assert set(documented) == set(services)
    for name, service in services.items():
        assert service["mem_limit"] == f"{documented[name]}m", name


def test_documented_memory_totals_include_replicas_and_profiles():
    services = load(COMPOSE)["services"]
    core = sum(
        int(service["mem_limit"].removesuffix("m")) * service.get("deploy", {}).get("replicas", 1)
        for service in services.values()
        if not service.get("profiles")
    )
    with_tools_and_s3 = core + sum(
        int(services[name]["mem_limit"].removesuffix("m")) for name in ("mr", "s3")
    )
    everything = with_tools_and_s3 + sum(
        int(services[name]["mem_limit"].removesuffix("m")) for name in ("prometheus", "grafana")
    )
    text = (ROOT / "docs/cluster-vm.md").read_text()
    totals = [int(value.replace(",", "")) for value in re.findall(r"\*\*([\d,]+) MB", text)]
    assert totals == [core, with_tools_and_s3, everything]


def test_prometheus_preserves_mapreduce_job_labels():
    scrapes = load(MONITORING / "prometheus.yml")["scrape_configs"]
    coordinator = [scrape for scrape in scrapes if scrape["job_name"] == "coordinator"]
    assert len(coordinator) == 1
    scrape = coordinator[0]
    assert scrape.get("honor_labels") is True
    assert "coordinator:8080" in [
        target for config in scrape["static_configs"] for target in config["targets"]
    ]
    for rule in scrape.get("metric_relabel_configs", []):
        assert rule.get("target_label") not in {"job", "exported_job"}
        assert rule.get("action") not in {"labeldrop", "labelkeep", "labelmap"}


def test_worker_scraping_discovers_all_replicas():
    scrapes = load(MONITORING / "prometheus.yml")["scrape_configs"]
    worker = [scrape for scrape in scrapes if scrape["job_name"] == "worker"]
    assert len(worker) == 1
    assert {"names": ["worker"], "type": "A", "port": 8081} in worker[0]["dns_sd_configs"]


def test_dashboard_datasources_are_provisioned():
    provisioning = MONITORING / "grafana/provisioning/datasources"
    sources = {
        source["uid"]: source
        for path in provisioning.glob("*.yml")
        for source in load(path)["datasources"]
    }
    dashboard = load(MONITORING / "grafana/dashboards/mapreduce.json")
    assert dashboard["panels"]
    for panel in dashboard["panels"]:
        datasource = panel["datasource"]
        assert datasource["uid"] in sources
        source = sources[datasource["uid"]]
        assert source["type"] == datasource["type"] == "prometheus"
        assert source["url"] == "http://prometheus:9090"


@pytest.fixture(scope="module")
def docker_compose():
    docker = shutil.which("docker")
    if not docker:
        pytest.skip("Docker CLI not installed; skipping Compose validation")
    version = subprocess.run(
        [docker, "compose", "version"], capture_output=True, text=True, timeout=15, check=False
    )
    if version.returncode:
        pytest.skip(f"Docker Compose plugin unavailable: {version.stderr.strip()}")
    # compose.yaml stops without a volume name; make exports this checkout's.
    os.environ.setdefault("MR_OUTPUT_VOLUME", "mapreduce_output_test")
    return [docker, "compose", "-f", str(COMPOSE)]


@pytest.mark.parametrize("profiles", [(), ("s3",), ("monitoring",), ("tools",), ("*",)])
def test_compose_profiles_validate_without_daemon(docker_compose, profiles):
    command = list(docker_compose)
    for profile in profiles:
        command.extend(["--profile", profile])
    result = subprocess.run(
        [*command, "config", "--format", "json"],
        check=True,
        capture_output=True,
        text=True,
        cwd=ROOT,
        env=os.environ | {"COMPOSE_PROFILES": ""},
        timeout=30,
    )
    services = json.loads(result.stdout)["services"]
    expected = {
        name
        for name, service in load(COMPOSE)["services"].items()
        if not service.get("profiles")
        or "*" in profiles
        or set(service["profiles"]) & set(profiles)
    }
    assert set(services) == expected


def test_backups_override_keeps_recovery_enabled(docker_compose):
    result = subprocess.run(
        [
            *docker_compose,
            "-f",
            str(COMPOSE.with_name("backups-off.yaml")),
            "config",
            "--format",
            "json",
        ],
        check=True,
        capture_output=True,
        text=True,
        env=os.environ | {"COMPOSE_PROFILES": ""},
        timeout=30,
    )
    command = json.loads(result.stdout)["services"]["coordinator"]["command"]
    assert "-backups=false" in command
    assert "-api" in command
    assert command[command.index("-data-dir") + 1] == "/out/wal"


def test_speculation_override_keeps_recovery_enabled(docker_compose):
    result = subprocess.run(
        [
            *docker_compose,
            "-f",
            str(COMPOSE.with_name("speculation-late.yaml")),
            "config",
            "--format",
            "json",
        ],
        check=True,
        capture_output=True,
        text=True,
        env=os.environ | {"COMPOSE_PROFILES": ""},
        timeout=30,
    )
    command = json.loads(result.stdout)["services"]["coordinator"]["command"]
    assert "-speculation=late" in command
    assert "-api" in command
    assert "-backups=false" not in command
    assert command[command.index("-data-dir") + 1] == "/out/wal"


def test_soak_override_lowers_the_worker_limit(docker_compose):
    result = subprocess.run(
        [
            *docker_compose,
            "-f",
            str(COMPOSE.with_name("soak.yaml")),
            "config",
            "--format",
            "json",
        ],
        check=True,
        capture_output=True,
        text=True,
        env=os.environ | {"COMPOSE_PROFILES": ""},
        timeout=30,
    )
    worker = json.loads(result.stdout)["services"]["worker"]
    # Compose keeps "256m" in one version and normalizes it to bytes in another.
    limit = worker["mem_limit"]
    assert (int(limit[:-1]) << 20 if limit.endswith("m") else int(limit)) == 256 << 20
    assert worker["command"][0] == "worker"


def test_python_workers_override_mixes_the_cluster(docker_compose):
    """Two Go and two Python workers, with the memory of four Go ones and the
    same mounts, both scraped by Prometheus as worker (ADR 0027)."""
    override = COMPOSE.with_name("python-workers.yaml")
    result = subprocess.run(
        [*docker_compose, "-f", str(override), "config", "--format", "json"],
        check=True,
        capture_output=True,
        text=True,
        env=os.environ | {"COMPOSE_PROFILES": ""},
        timeout=30,
    )
    services = json.loads(result.stdout)["services"]
    go, py = services["worker"], services["python-worker"]
    assert go["deploy"]["replicas"] == py["deploy"]["replicas"] == 2
    assert (go["mem_limit"], go["cpus"]) == (py["mem_limit"], py["cpus"])
    assert py["volumes"] == go["volumes"] and py["logging"] == go["logging"]
    assert py["networks"]["default"]["aliases"] == ["worker"]
    # The same flags, and mr for Go job files (ADR 0029): only the program
    # differs.
    assert py["command"] == [*go["command"][1:], "-mr", "mr"]
    dockerfile = check_python_image(py)
    assert '["python", "-m", "mapreduce_reloaded.worker"]' in dockerfile


def check_python_image(service):
    """Checks that service is built from both languages' code, and returns
    its Dockerfile."""
    build = service["build"]
    assert service["image"] == "mapreduce-reloaded-python"
    assert Path(build["context"]) == ROOT / "python"
    contexts = build["additional_contexts"]
    if isinstance(contexts, list):  # as some versions of Compose print them
        contexts = dict(c.split("=", 1) for c in contexts)
    assert {n: (COMPOSE.parent / p).resolve() for n, p in contexts.items()} == {"go": ROOT / "go"}
    text = (ROOT / "python" / build["dockerfile"]).resolve().read_text()
    assert "/dist/worker /dist/mr /usr/local/bin/" in text
    return text


def test_python_udf_override_runs_python_on_go_workers(docker_compose):
    """The usual four Go workers, in an image with Python (ADR 0029)."""

    def worker(*files):
        result = subprocess.run(
            [*docker_compose, *files, "config", "--format", "json"],
            check=True,
            capture_output=True,
            text=True,
            env=os.environ | {"COMPOSE_PROFILES": ""},
            timeout=30,
        )
        return json.loads(result.stdout)["services"]["worker"]

    go, py = worker(), worker("-f", str(COMPOSE.with_name("python-udf.yaml")))
    check_python_image(py)
    assert [*py["entrypoint"], *py["command"]] == [*go["command"], "-python", "python"]
    for key in ("deploy", "mem_limit", "cpus", "volumes", "logging", "environment", "networks"):
        assert py[key] == go[key], key


def test_the_job_api_is_published_on_loopback_only():
    """The API has no authentication (ADR 0018, ADR 0030)."""
    coordinator = load(COMPOSE)["services"]["coordinator"]
    assert "-api" in coordinator["command"]
    assert coordinator["ports"]
    assert all(p.startswith("127.0.0.1:") for p in coordinator["ports"])


def test_promtool_config():
    promtool = shutil.which("promtool")
    if not promtool:
        pytest.skip("promtool not installed; skipping external Prometheus config validation")
    subprocess.run(
        [promtool, "check", "config", str(MONITORING / "prometheus.yml")],
        check=True,
        capture_output=True,
        text=True,
        timeout=30,
    )
