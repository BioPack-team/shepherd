"""Generate golden parity fixtures by RUNNING the upstream ARS code.

This script executes inside the pinned NCATSTranslator/Relay checkout using
its own dependency set (.venv-relay -- see docs/ARS_PARITY_REGISTER.md), so
the goldens record what the original functions actually produce for the
corpus, not what we believe they produce.

Usage:
    PYTHONHASHSEED=0 .venv-relay/bin/python scripts/ars_parity/generate_goldens.py \
        [--relay /path/to/relay/checkout]

Relay speaks TRAPI 2.0 since PR #922 (the 2026-12-08 re-pin), so it runs on
the same TRAPI 2.0 corpus the port's tests use (tests/fixtures/ars_corpus/)
and writes tests/fixtures/ars_goldens/goldens.json directly. The
ranker-fusion cases also run in their TRAPI 1.5 form
(tests/fixtures/ars_corpus/trapi15/), which upstream still reads, into
``ranker_fusion_trapi15``.

Two sections are carried forward from the existing goldens.json rather than
re-recorded: ``validate`` and ``_trapi2_verdicts``. Relay's ``validate`` is
still reasoner-pydantic's TRAPI 1.5 model, and since PR #922 Relay no longer
calls it at all ("until a TRAPI 2.0 validator is available"); the port keeps
validating with TOM's 2.0 models, pinned against the verdicts of the last
TRAPI 1.5 record (goldens_trapi15.json, frozen at Relay 84a66c1). See the
register, "Golden fixtures".

NOTE: a few golden entries deliberately record what the PORT does, not what
upstream does -- the places where the port fixes an upstream bug or keeps a
TRAPI 2.0 document valid. They are listed in the file's ``_divergences``
block; this script carries that block forward and prints a warning naming
each entry it has just overwritten with upstream's output.

PYTHONHASHSEED=0 keeps the handful of set-order-dependent upstream code paths
(list(set(...)) unions) deterministic; the comparison harness additionally
falls back to order-insensitive list comparison, so the seed is belt and
braces rather than a hard requirement.
"""

import argparse
import copy
import json
import os
import pathlib
import sys
import types

REPO = pathlib.Path(__file__).resolve().parents[2]
# Relay speaks TRAPI 2.0 since PR #922: the 2.0 corpus, and the 2.0 record
CORPUS = REPO / "tests/fixtures/ars_corpus"
CORPUS_TRAPI15 = CORPUS / "trapi15"
GOLDENS = REPO / "tests/fixtures/ars_goldens"
GOLDENS_FILE = "goldens.json"
DEFAULT_RELAY = pathlib.Path("/home/user/ncatstranslator/relay")
RELAY_COMMIT = "4d38cd2e9b3e1903b2e651aba0ed611cb8371016"
# carried forward from the existing goldens.json, not re-recorded
CARRIED_SECTIONS = ("validate", "_trapi2_verdicts", "_trapi_version")


def bootstrap_django(relay: pathlib.Path):
    sys.path.insert(0, str(relay / "tr_sys"))

    # Stub packages that aren't installable here and aren't needed for the
    # pure functions under test.
    annotator_mod = types.ModuleType("biothings_annotator.annotator")

    class _Annotator:  # pragma: no cover - never called during generation
        async def annotate_curie_list(self, curies):
            raise RuntimeError("annotator stub")

    annotator_mod.Annotator = _Annotator
    pkg = types.ModuleType("biothings_annotator")
    pkg.annotator = annotator_mod
    sys.modules["biothings_annotator"] = pkg
    sys.modules["biothings_annotator.annotator"] = annotator_mod

    # status_report drags in Levenshtein + a local JSON; api.py only needs
    # the module object to import.
    sys.modules["tr_ars.status_report"] = types.ModuleType("tr_ars.status_report")

    import django
    from django.conf import settings as dj_settings

    dj_settings.configure(
        DEBUG=False,
        DATABASES={
            "default": {"ENGINE": "django.db.backends.sqlite3", "NAME": ":memory:"}
        },
        INSTALLED_APPS=["django.contrib.contenttypes", "django.contrib.auth", "tr_ars"],
        USE_CELERY=False,
        DEFAULT_HOST="http://localhost:8000",
        DEFAULT_AUTO_FIELD="django.db.models.AutoField",
        USE_TZ=True,
        CELERY_BROKER_URL="memory://",
        CELERY_RESULT_BACKEND="cache+memory://",
    )
    django.setup()


def jsonable(obj):
    """Round-trip through json with numpy/sympy floats coerced."""

    def coerce(o):
        try:
            return float(o)
        except (TypeError, ValueError):
            return str(o)

    return json.loads(json.dumps(obj, default=coerce))


def load(name, corpus=CORPUS):
    return json.loads((corpus / name).read_text())


class MesgStub:
    """Just enough of a Message for remove_blocked / phantom removal."""

    def __init__(self, pk="00000000-0000-0000-0000-00000000abcd"):
        self.id = pk
        self.saved = None

    def save_compressed_dict(self, data):
        self.saved = data

    def save(self, *a, **k):
        pass


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--relay", type=pathlib.Path, default=DEFAULT_RELAY)
    args = parser.parse_args()
    bootstrap_django(args.relay)

    from tr_ars import scoring, utils

    GOLDENS.mkdir(parents=True, exist_ok=True)
    out = {"_relay_commit": RELAY_COMMIT}

    # ---------------- mergeDicts ----------------
    md_cases = []
    for case in load("mergedicts_cases.json"):
        dc = copy.deepcopy(case["dcurrent"])
        dm = copy.deepcopy(case["dmerged"])
        try:
            result = utils.mergeDicts(dc, dm)
            md_cases.append({"name": case["name"], "output": jsonable(result)})
        except Exception as e:  # record error-parity cases
            md_cases.append({"name": case["name"], "raises": type(e).__name__})
    out["mergedicts"] = md_cases

    # ---------------- mergeMessages ----------------
    aragorn = load("response_aragorn.json")
    arax = load("response_arax.json")

    # Since PR #922 mergeMessages takes the bare message dicts and merges
    # into the last one in place
    def tmsg(resp):
        return copy.deepcopy(resp["message"])

    merged_ab = utils.mergeMessages([tmsg(aragorn), tmsg(arax)], "pk-ab")
    out["merge_ab"] = jsonable({"message": merged_ab})
    merged_ba = utils.mergeMessages([tmsg(arax), tmsg(aragorn)], "pk-ba")
    out["merge_ba"] = jsonable({"message": merged_ba})

    # decorate + normalize_scores first (what pre_merge_process did to each
    # callback until PR #898; upstream no longer calls it), then merge.
    pipe_a = copy.deepcopy(aragorn)
    pipe_b = copy.deepcopy(arax)
    for resp, infores in ((pipe_a, "infores:aragorn"), (pipe_b, "infores:arax")):
        utils.decorate_edges_with_infores(resp, infores)
        utils.normalize_scores(resp, "k", "agent")
    merged_pipe = utils.mergeMessages(
        [
            copy.deepcopy(pipe_a["message"]),
            copy.deepcopy(pipe_b["message"]),
        ],
        "pk-pipe",
    )
    out["merge_pipeline_ab"] = jsonable({"message": merged_pipe})
    out["premerged_inputs"] = {
        "aragorn": jsonable(pipe_a),
        "arax": jsonable(pipe_b),
    }
    out["get_msg_stats"] = jsonable(utils.get_msg_stats(merged_ab))

    # ---------------- decorate_edges_with_infores ----------------
    dec_cases = []
    for case in load("decorate_cases.json"):
        data = copy.deepcopy(case["data"])
        try:
            utils.decorate_edges_with_infores(data, case["inforesid"])
            dec_cases.append({"name": case["name"], "output": jsonable(data)})
        except Exception as e:
            dec_cases.append({"name": case["name"], "raises": type(e).__name__})
    out["decorate"] = dec_cases

    # ---------------- normalizeScores / ScoreStatCalc ----------------
    ns_cases = []
    for case in load("scores_cases.json"):
        entry = {"name": case["name"]}
        try:
            normalized = utils.normalizeScores(copy.deepcopy(case["results"]))
            entry["normalized"] = jsonable(normalized)
        except Exception as e:
            # e.g. IndexError: upstream pops one rank per result but only
            # ranked the results that had scores -- a mixed corpus crashes.
            entry["normalized_raises"] = type(e).__name__
        try:
            entry["stat"] = jsonable(
                utils.ScoreStatCalc(copy.deepcopy(case["results"]))
            )
        except Exception as e:
            entry["stat_raises"] = type(e).__name__
        # an ARA child's stats, over its analyses' scores (PR #922)
        try:
            entry["stat_child"] = jsonable(
                utils.ScoreStatCalc(
                    copy.deepcopy(case["results"]), use_analysis_scores=True
                )
            )
        except Exception as e:
            entry["stat_child_raises"] = type(e).__name__
        ns_cases.append(entry)
    out["scores"] = ns_cases

    # normalize_scores on a full response
    full = copy.deepcopy(aragorn)
    utils.normalize_scores(full, "key", "agent")
    out["normalize_scores_full"] = jsonable(full)

    # ---------------- appraise_confidence / get_confidence ----------------
    # Replaced the external Appraiser call in post_process (Relay PR #884).
    conf_cases = []
    for case in load("scores_cases.json"):
        entry = {"name": case["name"]}
        results = copy.deepcopy(case["results"])
        try:
            utils.appraise_confidence(results)
            entry["output"] = jsonable(results)
        except Exception as e:
            entry["raises"] = type(e).__name__
        conf_cases.append(entry)
    out["appraise_confidence"] = conf_cases

    # ---------------- ranker_fusion (weighted RRF, Relay PR #897) ----------
    # The pure fusion step post_process applies to a merged message; the
    # case's weights / c, or upstream's defaults (ARS_RRF_* unset).
    from tr_ars import ranker_fusion

    for var in ("ARS_RRF_ENABLED", "ARS_RRF_ARAGORN_WEIGHT", "ARS_RRF_C"):
        os.environ.pop(var, None)
    config = ranker_fusion.get_config()
    out["ranker_fusion_default_config"] = jsonable(config)

    def rrf(corpus):
        rrf_cases = []
        for case in load("ranker_fusion_cases.json", corpus):
            weights = case["weights"] or config["weights"]
            c_value = case["c"] if case["c"] is not None else config["c_value"]
            data = {"message": {"results": copy.deepcopy(case["results"])}}
            summary = ranker_fusion.apply_weighted_rrf(
                data, copy.deepcopy(case["rankers"]), weights, c_value
            )
            rrf_cases.append(
                {
                    "name": case["name"],
                    "summary": jsonable(summary),
                    "output": jsonable(data),
                }
            )
        return rrf_cases

    out["ranker_fusion"] = rrf(CORPUS)
    # upstream's bindings.binding_ids still reads 1.5 binding lists
    out["ranker_fusion_trapi15"] = rrf(CORPUS_TRAPI15)

    # ---------------- scoring ----------------
    oc_cases = []
    for case in load("ordering_cases.json"):
        results = copy.deepcopy(case["results"])
        ranked = scoring.compute_from_results(results)
        oc_cases.append({"name": case["name"], "output": jsonable(ranked)})
    out["compute_from_results"] = oc_cases

    sugeno_grid = []
    for conf, nov, clin in [
        (0.9, 0.2, 0.3),
        (0.1, 0.8, 0.0),
        (0.5, 0.0, 0.0),
        (0.0, 0.0, 0.0),
        (1.0, 1.0, 1.0),
        (0.3, 0.3, 0.9),
    ]:
        _, weights, sugeno = scoring.compute_sugeno(conf, nov, clin, 0)
        sugeno_grid.append(
            {
                "input": [conf, nov, clin],
                "weights": jsonable(weights),
                "sugeno": float(sugeno),
                "weighted_mean": float(
                    scoring.compute_weighted_mean(conf, nov, clin, 0)
                ),
            }
        )
    out["sugeno_grid"] = sugeno_grid

    rank_cases = []
    for scores in [[0.5, 0.5, 0.3], [0.1, 0.9, 0.5, 0.9], [1.0], [], [0.2, 0.2, 0.2]]:
        rank_cases.append(
            {
                "scores": scores,
                "rank": jsonable(scoring.compute_sugeno_rank(scores)),
            }
        )
    out["sugeno_rank"] = rank_cases

    # ---------------- remove_blocked ----------------
    blocked = load("response_blocklist.json")
    mesg = MesgStub()
    data = copy.deepcopy(blocked)
    report = utils.remove_blocked(mesg, data)
    out["remove_blocked"] = {
        "data": jsonable(data),
        "report_pk": report[0],
        "removed_node_names": jsonable([n.get("name") for n in report[1]]),
        "removed_result_count": len(report[2]),
    }

    # ---------------- remove_phantom_support_graphs ----------------
    phantom = copy.deepcopy(aragorn)
    # break the aux reference: e2 references aux1, which we delete
    del phantom["message"]["auxiliary_graphs"]["aux1"]
    utils.remove_phantom_support_graphs(phantom)
    out["remove_phantom"] = jsonable(phantom)
    intact = copy.deepcopy(aragorn)
    utils.remove_phantom_support_graphs(intact)
    out["remove_phantom_intact"] = jsonable(intact)

    path = GOLDENS / GOLDENS_FILE
    previous = {}
    if path.exists():
        previous = json.loads(path.read_text())
    for section in CARRIED_SECTIONS:
        if section in previous:
            out[section] = previous[section]
    divergences = previous.get("_divergences")
    if divergences:
        # Carry the block forward so the declaration survives, but do NOT
        # carry the values: these entries record what the PORT does, and
        # this run has just overwritten them with what upstream does. The
        # golden tests will fail until each one is re-applied deliberately.
        out["_divergences"] = divergences
        print(
            "\nWARNING: this file carries deliberate divergences from upstream.\n"
            "The entries below were just overwritten with upstream's output and\n"
            "must be re-recorded from the port (or consciously reverted to\n"
            "upstream parity) before the golden suite will pass again:\n"
        )
        for name, reason in sorted(divergences.get("entries", {}).items()):
            print(f"  - {name}\n      {reason}")
        print(
            "\nSee docs/ARS_PARITY_REGISTER.md, "
            '"Deliberate divergences from upstream".\n'
        )

    path.write_text(json.dumps(out, indent=2, sort_keys=True) + "\n")
    print(f"wrote {path} ({path.stat().st_size} bytes)")


if __name__ == "__main__":
    main()
