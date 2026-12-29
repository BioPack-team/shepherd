"""Tests for ``shepherd_utils.data_download``.

Exercises the first-run LMDB download/extract helper without touching the
network by serving a locally-built ``.tar.gz`` over a ``file://`` URL.
"""

import logging
import os
import sqlite3
import tarfile
import time
import urllib.request  # noqa: F401  (patched by name in the timeout tests)
from pathlib import Path

import pytest

from shepherd_utils import data_download
from shepherd_utils.data_download import (
    ensure_lmdb_dataset,
    ensure_omnicorp_lmdb,
    ensure_pathfinder_embeddings,
    ensure_pathfinder_search_graph,
)

logger = logging.getLogger(__name__)


def _make_archive(tmp_path, names):
    """Build a .tar.gz containing ``names`` (each a small file) and return its
    ``file://`` URL."""
    payload_dir = tmp_path / "payload"
    payload_dir.mkdir()
    for name in names:
        (payload_dir / name).write_bytes(b"lmdb-bytes-for-" + name.encode())
    archive = tmp_path / "dataset.tar.gz"
    with tarfile.open(archive, "w:gz") as tar:
        for name in names:
            tar.add(payload_dir / name, arcname=name)
    return archive.as_uri()


def test_downloads_and_extracts_when_missing(tmp_path):
    url = _make_archive(tmp_path, ["curies.lmdb", "shared_counts.lmdb"])
    target = tmp_path / "omnicorp_lmdb"

    ensure_lmdb_dataset(
        name="test",
        target_dir=str(target),
        required_files=["curies.lmdb", "shared_counts.lmdb"],
        url=url,
        logger=logger,
    )

    assert (target / "curies.lmdb").read_bytes() == b"lmdb-bytes-for-curies.lmdb"
    assert (target / "shared_counts.lmdb").exists()
    # The temp archive is cleaned up -- only the extracted files remain.
    assert not any(p.name.endswith(".tar.gz") for p in target.iterdir())


def test_noop_when_already_present(tmp_path, mocker):
    target = tmp_path / "data"
    target.mkdir()
    (target / "data.mdb").write_bytes(b"already here")
    spy = mocker.patch.object(data_download, "_download")

    ensure_lmdb_dataset(
        name="test",
        target_dir=str(target),
        required_files=["data.mdb"],
        url="file:///should/not/be/used",
        logger=logger,
    )

    spy.assert_not_called()
    assert (target / "data.mdb").read_bytes() == b"already here"


def test_noop_and_warns_when_missing_without_url(tmp_path, mocker, caplog):
    target = tmp_path / "data"
    spy = mocker.patch.object(data_download, "_download")

    with caplog.at_level(logging.WARNING):
        ensure_lmdb_dataset(
            name="score_paths",
            target_dir=str(target),
            required_files=["data.mdb"],
            url="",
            logger=logger,
        )

    spy.assert_not_called()
    assert not target.exists()
    assert any("no download URL configured" in r.message for r in caplog.records)


def test_raises_when_archive_missing_expected_files(tmp_path):
    # Archive only ships one of the two required files.
    url = _make_archive(tmp_path, ["curies.lmdb"])
    target = tmp_path / "omnicorp_lmdb"

    with pytest.raises(RuntimeError, match="still missing expected files"):
        ensure_lmdb_dataset(
            name="test",
            target_dir=str(target),
            required_files=["curies.lmdb", "shared_counts.lmdb"],
            url=url,
            logger=logger,
        )


def test_rejects_path_traversal_member(tmp_path):
    # Craft an archive whose member escapes the target directory.
    archive = tmp_path / "evil.tar.gz"
    payload = tmp_path / "evil.txt"
    payload.write_bytes(b"pwned")
    with tarfile.open(archive, "w:gz") as tar:
        tar.add(payload, arcname="../escaped.txt")
    target = tmp_path / "dest"

    with pytest.raises(RuntimeError, match="unsafe path"):
        ensure_lmdb_dataset(
            name="test",
            target_dir=str(target),
            required_files=["escaped.txt"],
            url=archive.as_uri(),
            logger=logger,
        )
    assert not (tmp_path / "escaped.txt").exists()


def test_ensure_omnicorp_lmdb_wires_settings(tmp_path, mocker):
    url = _make_archive(tmp_path, ["curies.lmdb", "shared_counts.lmdb"])
    target = tmp_path / "omnicorp_lmdb"
    mocker.patch.object(
        data_download.settings,
        "omnicorp_curies_lmdb_path",
        str(target / "curies.lmdb"),
    )
    mocker.patch.object(
        data_download.settings,
        "omnicorp_shared_counts_lmdb_path",
        str(target / "shared_counts.lmdb"),
    )
    mocker.patch.object(data_download.settings, "omnicorp_lmdb_url", url)

    ensure_omnicorp_lmdb(logger)

    assert (target / "curies.lmdb").exists()
    assert (target / "shared_counts.lmdb").exists()


def test_ensure_pathfinder_embeddings_wires_settings(tmp_path, mocker):
    url = _make_archive(tmp_path, ["data.mdb", "lock.mdb"])
    target = tmp_path / "pathfinder_embeddings"
    mocker.patch.object(
        data_download.settings, "pathfinder_embeddings_dir", str(target)
    )
    mocker.patch.object(data_download.settings, "pathfinder_embeddings_url", url)

    ensure_pathfinder_embeddings(logger)

    assert (target / "data.mdb").exists()
    assert (target / "lock.mdb").exists()


def test_ensure_pathfinder_search_graph_downloads_the_csr_and_node_list(
    tmp_path, mocker
):
    files = ["offsets.npy", "neighbors.npy", "weights.npy", "nodes.txt"]
    url = _make_archive(tmp_path, files)
    target = tmp_path / "pathfinder_search_graph"
    mocker.patch.object(
        data_download.settings, "pathfinder_search_graph_dir", str(target)
    )
    mocker.patch.object(data_download.settings, "pathfinder_search_graph_url", url)

    ensure_pathfinder_search_graph(logger)

    assert all((target / name).exists() for name in files)


def test_ensure_pathfinder_search_graph_needs_every_array_and_the_node_list(
    tmp_path, mocker
):
    """An archive without nodes.txt would leave the worker unable to map its
    search graph's indices back to CURIEs: it is refused, naming the file."""
    url = _make_archive(tmp_path, ["offsets.npy", "neighbors.npy", "weights.npy"])
    target = tmp_path / "pathfinder_search_graph"
    mocker.patch.object(
        data_download.settings, "pathfinder_search_graph_dir", str(target)
    )
    mocker.patch.object(data_download.settings, "pathfinder_search_graph_url", url)

    with pytest.raises(RuntimeError, match="nodes.txt"):
        ensure_pathfinder_search_graph(logger)


# --- download timeout --------------------------------------------------------
#
# urllib defaults to no timeout, so a connection that opens and then stalls hung
# worker startup forever -- before the poll loop, before any heartbeat, and with
# no crash to point at.


def test_download_passes_configured_timeout(tmp_path, mocker):
    mocker.patch.object(data_download.settings, "dataset_download_timeout_sec", 12.5)
    urlopen = mocker.patch.object(data_download.urllib.request, "urlopen")
    urlopen.return_value.__enter__.return_value.headers.get.return_value = None
    urlopen.return_value.__enter__.return_value.read.return_value = b""

    data_download._download("http://example.invalid/x", str(tmp_path / "out"), logger)

    assert urlopen.call_args.kwargs["timeout"] == 12.5


def test_download_timeout_zero_restores_unbounded_behavior(tmp_path, mocker):
    mocker.patch.object(data_download.settings, "dataset_download_timeout_sec", 0)
    urlopen = mocker.patch.object(data_download.urllib.request, "urlopen")
    urlopen.return_value.__enter__.return_value.headers.get.return_value = None
    urlopen.return_value.__enter__.return_value.read.return_value = b""

    data_download._download("http://example.invalid/x", str(tmp_path / "out"), logger)

    assert "timeout" not in urlopen.call_args.kwargs


def test_download_reports_a_mid_transfer_stall(tmp_path, mocker):
    """A stall inside resp.read() raises TimeoutError directly rather than being
    wrapped in URLError, so it needs its own handler to get a useful message."""
    mocker.patch.object(data_download.settings, "dataset_download_timeout_sec", 30)
    urlopen = mocker.patch.object(data_download.urllib.request, "urlopen")
    resp = urlopen.return_value.__enter__.return_value
    resp.headers.get.return_value = None
    resp.read.side_effect = [b"partial", TimeoutError("timed out")]

    with pytest.raises(RuntimeError, match="transfer stalled"):
        data_download._download(
            "http://example.invalid/x", str(tmp_path / "out"), logger
        )


def test_a_download_that_was_cut_off_is_an_error(tmp_path, mocker):
    urlopen = mocker.patch.object(data_download.urllib.request, "urlopen")
    resp = urlopen.return_value.__enter__.return_value
    resp.headers.get.return_value = "10"
    resp.read.side_effect = [b"1234", b""]

    with pytest.raises(RuntimeError, match="closed after 4 of 10 bytes"):
        data_download._download(
            "http://example.invalid/x", str(tmp_path / "out"), logger
        )


# --- ARAX blocked list -------------------------------------------------------


def test_blocked_list_lives_with_the_pathfinder_sqlite_dbs(tmp_path, mocker):
    """It used to be written to the working directory -- the container's
    writable layer -- so every new pod re-fetched it from GitHub at startup."""
    mocker.patch.object(
        data_download.settings, "arax_pathfinder_dbs_dir", str(tmp_path / "dbs")
    )

    path = data_download.arax_blocked_list_path()

    assert path == str(tmp_path / "dbs" / "general_concepts.json")
    curie_ngd, _ = data_download.arax_pathfinder_sqlite_paths()
    # Same volume as the sqlite databases, which is the whole point.
    assert os.path.dirname(path) == os.path.dirname(curie_ngd)


def test_ensure_arax_blocked_list_downloads_into_the_volume(tmp_path, mocker):
    target = tmp_path / "dbs"
    source = tmp_path / "general_concepts.json"
    source.write_text('{"curies": ["CHEBI:1"], "synonyms": ["Water"]}')
    mocker.patch.object(data_download.settings, "arax_pathfinder_dbs_dir", str(target))
    mocker.patch.object(
        data_download.settings, "arax_blocked_list_url", source.as_uri()
    )

    data_download.ensure_arax_blocked_list(logger)

    assert (target / "general_concepts.json").exists()


def test_ensure_arax_blocked_list_is_a_noop_once_present(tmp_path, mocker):
    target = tmp_path / "dbs"
    target.mkdir()
    (target / "general_concepts.json").write_text('{"curies": [], "synonyms": []}')
    mocker.patch.object(data_download.settings, "arax_pathfinder_dbs_dir", str(target))
    spy = mocker.patch.object(data_download, "_download")

    data_download.ensure_arax_blocked_list(logger)

    spy.assert_not_called()


# --- ARAX port data files ----------------------------------------------------


def test_arax_db_paths_fill_the_tier_version(tmp_path, mocker):
    mocker.patch.object(data_download.settings, "arax_dbs_dir", str(tmp_path / "d"))
    mocker.patch.object(data_download.settings, "arax_tier_version", "tier0-X")

    assert data_download.arax_db_path(data_download.ARAX_CURIE_TO_PMIDS) == str(
        tmp_path / "d" / "curie_to_pmids_v1.0_tier0-X.sqlite"
    )
    assert data_download.arax_db_path(data_download.ARAX_EXPLAINABLE_DTD) == str(
        tmp_path / "d" / "ExplainableDTD_v1.1-tier0-X-all_with_paths.db"
    )
    assert data_download.arax_db_path(data_download.ARAX_AUTOCOMPLETE) == str(
        tmp_path / "d" / "autocomplete_v1.0_tier0-X.sqlite"
    )
    # Fixed names: the tier version does not apply.
    assert data_download.arax_db_path(data_download.ARAX_COHD) == str(
        tmp_path / "d" / "COHDdatabase_v1.0_KG2.8.0.db"
    )
    assert data_download.arax_db_path(data_download.ARAX_FDA_APPROVED_DRUGS) == str(
        tmp_path / "d" / "fda_approved_drugs_v1.0.pickle"
    )


def test_arax_db_url_defaults_to_base_url_and_honors_override(mocker):
    mocker.patch.object(data_download.settings, "arax_tier_version", "tier0-X")
    mocker.patch.object(
        data_download.settings, "arax_dbs_base_url", "https://host.example/tier0/"
    )
    mocker.patch.object(data_download.settings, "arax_cohd_url", "")
    mocker.patch.object(
        data_download.settings, "arax_curie_to_pmids_url", "https://elsewhere/p.sqlite"
    )

    assert (
        data_download.arax_db_url(data_download.ARAX_COHD)
        == "https://host.example/tier0/COHDdatabase_v1.0_KG2.8.0.db"
    )
    assert (
        data_download.arax_db_url(data_download.ARAX_CURIE_TO_PMIDS)
        == "https://elsewhere/p.sqlite"
    )


def test_ensure_arax_dbs_downloads_only_the_requested_files(tmp_path, mocker):
    source = tmp_path / "src"
    source.mkdir()
    (source / "COHDdatabase_v1.0_KG2.8.0.db").write_bytes(b"cohd")
    (source / "curie_to_pmids_v1.0_tier0-X.sqlite").write_bytes(b"pmids")
    target = tmp_path / "arax_dbs"
    mocker.patch.object(data_download.settings, "arax_dbs_dir", str(target))
    mocker.patch.object(data_download.settings, "arax_tier_version", "tier0-X")
    mocker.patch.object(data_download.settings, "arax_dbs_base_url", source.as_uri())
    for url_setting in (
        "arax_cohd_url",
        "arax_curie_to_pmids_url",
        "arax_explainable_dtd_url",
    ):
        mocker.patch.object(data_download.settings, url_setting, "")

    data_download.ensure_arax_dbs(
        [data_download.ARAX_COHD, data_download.ARAX_CURIE_TO_PMIDS], logger
    )

    assert sorted(p.name for p in target.iterdir()) == [
        "COHDdatabase_v1.0_KG2.8.0.db",
        "curie_to_pmids_v1.0_tier0-X.sqlite",
    ]
    assert (target / "COHDdatabase_v1.0_KG2.8.0.db").read_bytes() == b"cohd"


def test_ensure_arax_dbs_is_a_noop_once_present(tmp_path, mocker):
    target = tmp_path / "arax_dbs"
    target.mkdir()
    (target / "COHDdatabase_v1.0_KG2.8.0.db").write_bytes(b"already here")
    mocker.patch.object(data_download.settings, "arax_dbs_dir", str(target))
    spy = mocker.patch.object(data_download, "_download")

    data_download.ensure_arax_dbs([data_download.ARAX_COHD], logger)

    spy.assert_not_called()


def test_ensure_arax_dbs_replaces_an_empty_file(tmp_path, mocker):
    """A query that opens a database before it was downloaded leaves an empty file
    there (sqlite3.connect creates it), which must not count as the database."""
    mocker.patch.object(data_download.settings, "arax_dbs_dir", str(tmp_path))
    target = tmp_path / "COHDdatabase_v1.0_KG2.8.0.db"
    sqlite3.connect(target).close()
    assert target.stat().st_size == 0
    mocker.patch.object(
        data_download,
        "_download",
        side_effect=lambda url, path, logger: Path(path).write_bytes(b"cohd"),
    )

    data_download.ensure_arax_dbs([data_download.ARAX_COHD], logger)

    assert target.read_bytes() == b"cohd"


@pytest.mark.parametrize(
    "timeout, silent_sec, name, removed",
    [
        (60, 7200, "shepherd-download-abc.part", True),
        # Another container can still write to it
        (60, 1800, "shepherd-download-abc.part", False),
        (7200, 7200, "shepherd-download-abc.part", False),
        (0, 7200, "shepherd-download-abc.part", False),
        # Not ours
        (60, 7200, "tmpabc.part", False),
    ],
)
def test_only_temp_files_of_dead_downloads_are_removed(
    tmp_path, mocker, timeout, silent_sec, name, removed
):
    target = tmp_path / "dbs[1]"  # [1] is a pattern for glob
    target.mkdir()
    mocker.patch.object(data_download.settings, "arax_dbs_dir", str(target))
    mocker.patch.object(data_download.settings, "dataset_download_timeout_sec", timeout)
    cohd = target / "COHDdatabase_v1.0_KG2.8.0.db"
    part = target / name
    last_write = time.time() - silent_sec
    for path in (cohd, part):
        path.write_bytes(b"x")
        os.utime(path, (last_write, last_write))

    data_download.ensure_arax_dbs([data_download.ARAX_COHD], logger)

    assert cohd.exists()
    assert part.exists() is not removed


def test_a_temp_file_that_can_not_be_removed_is_only_a_warning(
    tmp_path, mocker, caplog
):
    mocker.patch.object(data_download.settings, "arax_dbs_dir", str(tmp_path))
    (tmp_path / "COHDdatabase_v1.0_KG2.8.0.db").write_bytes(b"cohd")
    part = tmp_path / "shepherd-download-abc.part"
    part.mkdir()  # os.remove can't delete a folder
    os.utime(part, (0, 0))

    data_download.ensure_arax_dbs([data_download.ARAX_COHD], logger)

    assert f"Could not remove {part}" in caplog.text


def test_a_killed_download_leaves_a_file_that_is_removed_later(tmp_path, mocker):
    mocker.patch.object(data_download.settings, "arax_dbs_dir", str(tmp_path))

    def killed(url, path, logger):
        two_hours_ago = time.time() - 7200
        os.utime(path, (two_hours_ago, two_hours_ago))
        raise KeyboardInterrupt  # like a kill, this skips the cleanup of errors

    mocker.patch.object(data_download, "_download", side_effect=killed)
    with pytest.raises(KeyboardInterrupt):
        data_download.ensure_arax_dbs([data_download.ARAX_COHD], logger)
    assert len(os.listdir(tmp_path)) == 1

    mocker.patch.object(
        data_download,
        "_download",
        side_effect=lambda url, path, logger: Path(path).write_bytes(b"cohd"),
    )
    data_download.ensure_arax_dbs([data_download.ARAX_COHD], logger)

    assert os.listdir(tmp_path) == ["COHDdatabase_v1.0_KG2.8.0.db"]


def test_ensure_arax_dbs_rejects_unknown_names(mocker):
    spy = mocker.patch.object(data_download, "_download")

    with pytest.raises(ValueError, match="Unknown ARAX data file"):
        data_download.ensure_arax_dbs([data_download.ARAX_COHD, "curie_ngd"], logger)
    spy.assert_not_called()


def test_ensure_arax_dbs_with_no_names_does_nothing(tmp_path, mocker):
    mocker.patch.object(data_download.settings, "arax_dbs_dir", str(tmp_path / "d"))
    spy = mocker.patch.object(data_download, "_download")

    data_download.ensure_arax_dbs([], logger)

    spy.assert_not_called()
    assert not (tmp_path / "d").exists()


# --- aragorn_graphenrich's DuckDB graph ------------------------------------------------


def _point_graphenrich_at(mocker, target, url):
    mocker.patch.object(
        data_download.settings,
        "graphenrich_duckdb_path",
        str(target / "graphenrich.duckdb"),
    )
    mocker.patch.object(data_download.settings, "graphenrich_duckdb_url", url)


def test_ensure_graphenrich_duckdb_downloads_and_extracts_the_archive(tmp_path, mocker):
    url = _make_archive(tmp_path, ["graphenrich.duckdb"])
    target = tmp_path / "graphenrich"
    _point_graphenrich_at(mocker, target, url)

    data_download.ensure_graphenrich_duckdb(logger)

    # extracted under the configured name, with the archive cleaned up
    assert (target / "graphenrich.duckdb").read_bytes() == (
        b"lmdb-bytes-for-graphenrich.duckdb"
    )
    assert os.listdir(target) == ["graphenrich.duckdb"]


def test_a_graphenrich_archive_without_the_database_is_an_error(tmp_path, mocker):
    url = _make_archive(tmp_path, ["something-else.duckdb"])
    target = tmp_path / "graphenrich"
    _point_graphenrich_at(mocker, target, url)

    with pytest.raises(RuntimeError, match="graphenrich.duckdb"):
        data_download.ensure_graphenrich_duckdb(logger)


def test_ensure_graphenrich_duckdb_is_a_noop_once_present(tmp_path, mocker):
    target = tmp_path / "graphenrich"
    target.mkdir()
    (target / "graphenrich.duckdb").write_bytes(b"mounted")
    _point_graphenrich_at(mocker, target, "https://example.org/never-fetched")
    download = mocker.patch.object(data_download, "_download")

    data_download.ensure_graphenrich_duckdb(logger)

    download.assert_not_called()
    assert (target / "graphenrich.duckdb").read_bytes() == b"mounted"


def test_ensure_graphenrich_duckdb_without_a_url_only_warns(tmp_path, mocker, caplog):
    target = tmp_path / "graphenrich"
    _point_graphenrich_at(mocker, target, "")
    download = mocker.patch.object(data_download, "_download")

    with caplog.at_level(logging.WARNING):
        data_download.ensure_graphenrich_duckdb(logger)

    download.assert_not_called()
    assert "no download URL configured" in caplog.text
    assert not (target / "graphenrich.duckdb").exists()


def test_a_failed_graphenrich_download_leaves_no_partial_file(tmp_path, mocker):
    target = tmp_path / "graphenrich"
    _point_graphenrich_at(
        mocker, target, (tmp_path / "not-published.duckdb.tar.gz").as_uri()
    )

    with pytest.raises(RuntimeError, match="download failed"):
        data_download.ensure_graphenrich_duckdb(logger)

    assert os.listdir(target) == []


def test_ensure_omnicorp_lmdb_accepts_csr_in_place_of_shared_counts_lmdb(
    tmp_path, mocker
):
    """With the shared counts shipped as the CSR file, the shared-counts LMDB
    isn't needed -- unless the worker is told to read the LMDB."""
    target = tmp_path / "omnicorp_lmdb"
    target.mkdir()
    (target / "curies.lmdb").write_bytes(b"x")
    (target / "shared_counts.csr").write_bytes(b"x")
    settings = data_download.settings
    mocker.patch.object(
        settings, "omnicorp_curies_lmdb_path", str(target / "curies.lmdb")
    )
    mocker.patch.object(
        settings, "omnicorp_shared_counts_lmdb_path", str(target / "shared_counts.lmdb")
    )
    mocker.patch.object(
        settings, "omnicorp_shared_counts_csr_path", str(target / "shared_counts.csr")
    )
    mocker.patch.object(settings, "omnicorp_lmdb_url", "")
    ensure = mocker.spy(data_download, "ensure_lmdb_dataset")

    mocker.patch.object(settings, "omnicorp_shared_counts_backend", "auto")
    ensure_omnicorp_lmdb(logger)
    assert ensure.call_args.kwargs["required_files"] == [
        "curies.lmdb",
        "shared_counts.csr",
    ]

    mocker.patch.object(settings, "omnicorp_shared_counts_backend", "lmdb")
    ensure_omnicorp_lmdb(logger)
    assert ensure.call_args.kwargs["required_files"] == [
        "curies.lmdb",
        "shared_counts.lmdb",
    ]
