"""shepherd_utils/process_usage.py: what a stretch of work cost the process."""

from shepherd_utils import process_usage


def _cgroup(tmp_path, throttled, stalled, memory="1048576", limit="max"):
    (tmp_path / "cpu.stat").write_text(
        f"usage_usec 5\nnr_periods 9\nnr_throttled 3\nthrottled_usec {throttled}\n"
    )
    for name in ("cpu", "io", "memory"):
        (tmp_path / f"{name}.pressure").write_text(
            f"some avg10=0.00 avg60=0.00 avg300=0.00 total={stalled}\n"
            f"full avg10=0.00 avg60=0.00 avg300=0.00 total=1\n"
        )
    (tmp_path / "memory.current").write_text(memory + "\n")
    (tmp_path / "memory.max").write_text(limit + "\n")
    return str(tmp_path)


def test_cpu_time_is_this_processes_own():
    before = process_usage.snapshot("/nonexistent")
    sum(i * i for i in range(300_000))
    used = process_usage.since(before, "/nonexistent")

    assert used["cpu_ms"] > 0
    assert used["wall_ms"] >= used["cpu_ms"] * 0.5
    assert 0 < used["cpu_share"] <= 1.5
    assert used["max_rss_mb"] > 1
    assert used["involuntary_switches"] >= 0
    # no cgroup files: its counters are left out
    assert not any(key.startswith("cgroup.") for key in used)


def test_container_counters_are_the_change_over_the_stretch(tmp_path):
    before = process_usage.snapshot(_cgroup(tmp_path, 2_000, 10_000))
    cgroup = _cgroup(tmp_path, 9_000, 40_000, memory=str(3 * 2**20), limit=str(2**30))
    used = process_usage.since(before, cgroup)

    assert used["cgroup.throttled_ms"] == 7
    assert used["cgroup.throttled_periods"] == 0
    assert used["cgroup.cpu_stalled_ms"] == 30
    assert used["cgroup.io_stalled_ms"] == 30
    assert used["cgroup.memory_stalled_ms"] == 30
    assert used["cgroup.memory_mb"] == 3
    assert used["cgroup.memory_limit_mb"] == 1024


def test_no_memory_limit_is_left_out(tmp_path):
    cgroup = _cgroup(tmp_path, 0, 0)
    used = process_usage.since(process_usage.snapshot(cgroup), cgroup)

    assert used["cgroup.memory_mb"] == 1
    assert "cgroup.memory_limit_mb" not in used
