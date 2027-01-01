"""Every Shepherd image builds on the shared base, in cache-friendly order
(#223 C11-5).

Each Dockerfile used to copy shepherd_utils before ``pip install .``, so any
code change reinstalled every dependency in every image; none used
``--no-cache-dir``; and ``chmod -R 777`` made /app (and, in some images, the
code) world-writable. Building the images needs Docker and the registry, so
the layout is pinned on the sources here.
"""

import re
from pathlib import Path

import pytest
import yaml

REPO = Path(__file__).resolve().parents[2]
IMAGES = sorted(
    [REPO / "shepherd_server" / "Dockerfile", *REPO.glob("workers/*/Dockerfile")]
)


def _instructions(path):
    """The Dockerfile's instructions, continuation lines joined."""
    text = re.sub(r"\\\n\s*", " ", path.read_text())
    return [
        line.strip()
        for line in text.splitlines()
        if line.strip() and not line.strip().startswith("#")
    ]


def _index(instructions, pattern):
    for i, line in enumerate(instructions):
        if re.search(pattern, line):
            return i
    raise AssertionError(f"no instruction matches {pattern!r}")


def _final_stage(instructions):
    """The instructions of the image's last stage, and its earlier (build)
    stages' ``FROM`` lines. A multi-stage image -- aragorn_score compiles its
    Rust scorer in a stage of its own -- ships only its last stage."""
    froms = [i for i, line in enumerate(instructions) if line.startswith("FROM ")]
    assert froms, "no FROM"
    return instructions[froms[-1] :], [instructions[i] for i in froms[:-1]]


@pytest.mark.parametrize("dockerfile", IMAGES, ids=lambda p: p.parent.name)
def test_images_build_on_the_base_in_cache_friendly_order(dockerfile):
    steps, build_stages = _final_stage(_instructions(dockerfile))

    # The shipped image is the last stage, and it builds on the base.
    assert steps[0] == "FROM shepherd_base"
    # Any earlier stage is a named build stage the image copies from (a
    # builder, not a second image built on something else).
    for stage in build_stages:
        name = re.fullmatch(r"FROM \S+ AS (\w+)", stage, re.IGNORECASE)
        assert name, f"an earlier stage must be named: {stage!r}"
        assert any(
            step.startswith(f"COPY --from={name.group(1)} ") for step in steps
        ), f"stage {name.group(1)} is never copied from"
    code = _index(steps, r"^COPY \./shepherd_utils ")
    # Shepherd itself is installed without its dependencies (the base has them)
    install = _index(steps, r"^RUN pip install (--no-deps -e|--no-deps) \.$")
    assert code < install
    # the image's own requirements come before any Shepherd code ...
    if any(re.match(r"COPY \S+/requirements\.txt ", step) for step in steps):
        assert _index(steps, r"^RUN pip install .*-r requirements\.txt") < code
    # ... and the release version after it, so neither invalidates the layers
    # above them
    assert _index(steps, r"^ARG SHEPHERD_VERSION") > install
    assert steps[-1].startswith("CMD ")
    assert any(step == "USER nru" for step in steps)


@pytest.mark.parametrize(
    "dockerfile",
    [*IMAGES, REPO / "shepherd_base" / "Dockerfile"],
    ids=lambda p: p.parent.name,
)
def test_no_image_is_world_writable(dockerfile):
    assert not [s for s in _instructions(dockerfile) if "chmod -R 777" in s]


def test_the_base_installs_dependencies_without_code_or_cache():
    steps = _instructions(REPO / "shepherd_base" / "Dockerfile")
    joined = "\n".join(steps)
    assert "PIP_NO_CACHE_DIR=1" in joined
    assert "shepherd_utils" not in joined
    assert _index(steps, r"deps\.py > /tmp/requirements\.txt")


def test_every_compose_image_gets_the_base_context():
    compose = yaml.safe_load((REPO / "compose.yml").read_text())
    for name, service in compose["services"].items():
        build = service.get("build")
        if not isinstance(build, dict):
            continue
        if not (REPO / build["dockerfile"]).read_text().count("FROM shepherd_base"):
            continue
        assert build.get("additional_contexts", {}).get("shepherd_base") == (
            "service:shepherd_base"
        ), name
    # The base is built, never run. `scale: 0` rather than a profile: some
    # Compose versions drop a profile-disabled service before resolving
    # `additional_contexts`, and then no image that builds on it can load.
    base = compose["services"]["shepherd_base"]
    assert base["scale"] == 0
    assert "profiles" not in base


def test_the_release_builds_every_image_on_this_releases_base():
    workflow = yaml.safe_load(
        (REPO / ".github" / "workflows" / "release.yml").read_text()
    )
    jobs = workflow["jobs"]
    assert "push_base_to_registry" in jobs
    for name in ("push_server_to_registry", "push_workers_to_registry"):
        assert jobs[name]["needs"] == "push_base_to_registry"
        (push,) = [
            step
            for step in jobs[name]["steps"]
            if step.get("uses", "").startswith("docker/build-push-action")
        ]
        assert "shepherd_base=docker-image://" in push["with"]["build-contexts"]
        assert ":${{ steps.get_version.outputs.VERSION }}" in (
            push["with"]["build-contexts"]
        )


def test_deps_lists_pyproject_dependencies():
    import subprocess
    import sys
    import tomllib

    project = tomllib.loads((REPO / "pyproject.toml").read_text())["project"]
    out = subprocess.run(
        [sys.executable, str(REPO / "shepherd_base" / "deps.py")],
        capture_output=True,
        text=True,
        check=True,
    ).stdout.split()
    assert out == project["dependencies"]
    extra = subprocess.run(
        [sys.executable, str(REPO / "shepherd_base" / "deps.py"), "arax-api"],
        capture_output=True,
        text=True,
        check=True,
    ).stdout.split()
    assert extra == project["optional-dependencies"]["arax-api"]


def test_every_compose_worker_runs_under_an_init():
    """PID 1 must reap orphans; ``python worker.py`` never does (see compose.yml)."""
    compose = yaml.safe_load((REPO / "compose.yml").read_text())
    workers = {
        name: service
        for name, service in compose["services"].items()
        if isinstance(service.get("build"), dict)
        and service["build"].get("dockerfile", "").startswith("workers/")
    }
    assert workers
    assert [name for name, s in workers.items() if s.get("init") is not True] == []


def test_the_arax_worker_has_a_fixed_hash_seed():
    """ARAX orders tied results by set order, so a fixed seed makes its answers
    reproducible across processes and restarts."""
    instructions = _instructions(REPO / "workers" / "arax" / "Dockerfile")
    assert "ENV PYTHONHASHSEED=0" in instructions


# The monitor is the one image started as a module (python -m workers.monitor.worker).
WORKER_IMAGES = [p for p in IMAGES if p.parent.parent.name == "workers"]


@pytest.mark.parametrize(
    "dockerfile",
    [p for p in WORKER_IMAGES if p.parent.name != "monitor"],
    ids=lambda p: p.parent.name,
)
def test_worker_images_start_with_python_worker_py(dockerfile):
    """Deployments run `python worker.py` from /app for every worker, so each
    image copies its worker directory flat into /app and starts worker.py."""
    steps = _instructions(dockerfile)
    name = dockerfile.parent.name
    assert steps[-1] == 'CMD ["python", "worker.py"]'
    assert f"COPY ./workers/{name} ." in steps, f"{name}'s image has no /app/worker.py"
    assert (dockerfile.parent / "worker.py").is_file()


def test_compose_builds_every_image_for_one_architecture():
    """A service pinned to a platform still gets shepherd_base built for the
    host's, so on an arm64 Mac aragorn_score's amd64 Rust wheel met an arm64
    Python ("not a supported wheel on this platform")."""
    services = yaml.safe_load((REPO / "compose.yml").read_text())["services"]
    pinned = [
        name
        for name, service in services.items()
        if "platform" in service or "platforms" in (service.get("build") or {})
    ]
    assert pinned == []
