"""scripts/omnicorp_shadow_report.py: the summary of shadow-mode records."""

import json
import sys
from pathlib import Path

import pytest

sys.path.insert(0, str(Path(__file__).resolve().parents[2] / "scripts"))

import omnicorp_shadow_report as report  # noqa: E402


def _ok(response_id, pairs, lmdb_ms, csr_ms):
    return {
        "response_id": response_id,
        "pairs": pairs,
        "hits": pairs // 2,
        "lmdb_ms": lmdb_ms,
        "csr_ms": csr_ms,
        "parity": True,
        "mismatches": 0,
    }


def test_summary_of_agreeing_queries():
    records = [
        _ok("a", 100, 40.0, 4.0),
        _ok("b", 1000, 900.0, 30.0),
        _ok("c", 10, 6.0, 3.0),
    ]
    lines, agreed = report.summarise(records, slowest=2)
    text = "\n".join(lines)

    assert agreed
    assert "queries: 3" in text
    assert "3 ok, 0 FAILED, 0 CSR errors" in text
    assert "1,110 looked up, 555 with a count" in text
    assert "speedup, all lookups together: 25.6x" in text
    assert "median 10.0x, worst 2.0x, best 30.0x" in text
    # The slowest two on the LMDB, slowest first.
    assert [line[-1] for line in lines[-2:]] == ["b", "a"]


def test_summary_reports_disagreements_and_errors():
    failed = _ok("bad", 50, 5.0, 1.0) | {
        "timestamp": "t0",
        "parity": False,
        "mismatches": 2,
        "mismatch_examples": [{"pair": "1_2", "lmdb": 10, "csr": 0}],
    }
    errored = {
        "response_id": "boom",
        "pairs": 5,
        "lmdb_ms": 1.0,
        "parity": None,
        "error": "ValueError: corrupt row index",
    }
    lines, agreed = report.summarise([_ok("a", 100, 40.0, 4.0), failed, errored])
    text = "\n".join(lines)

    assert not agreed
    assert "1 ok, 1 FAILED, 1 CSR errors" in text
    assert "PARITY FAILED bad at t0: 2 of 50 pairs differ" in text
    assert "1_2: lmdb 10, csr 0" in text
    assert "CSR ERROR boom" in text and "corrupt row index" in text


def test_summary_of_nothing():
    assert report.summarise([]) == (
        ["queries: 0", "parity:  0 ok, 0 FAILED, 0 CSR errors"],
        True,
    )


def test_main_reads_files_and_exits_by_parity(tmp_path, monkeypatch, capsys):
    good = tmp_path / "good.jsonl"
    good.write_text(json.dumps(_ok("a", 100, 40.0, 4.0)) + "\n\nnot json\n")
    bad = tmp_path / "bad.jsonl"
    bad.write_text(
        json.dumps(_ok("b", 9, 4.0, 4.0) | {"parity": False, "mismatches": 1}) + "\n"
    )

    monkeypatch.setattr(sys, "argv", ["report", str(good)])
    with pytest.raises(SystemExit) as exit_info:
        report.main()
    assert exit_info.value.code == 0
    captured = capsys.readouterr()
    assert "queries: 1" in captured.out and "not JSON, skipped" in captured.err

    monkeypatch.setattr(sys, "argv", ["report", str(good), str(bad)])
    with pytest.raises(SystemExit) as exit_info:
        report.main()
    assert exit_info.value.code == 1
    assert "queries: 2" in capsys.readouterr().out
