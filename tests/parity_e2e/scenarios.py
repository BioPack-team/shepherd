"""Scenario corpus for differential parity runs.

Each scenario arms the mockworld and defines the query submitted to BOTH
stacks. ARA responses come from the layer-1 corpus so the merge inputs are
the same TRAPI the golden tests already pin.

TRAPI versions: the mockworld's stub ARAs answer only the Relay stack (the
de-federated Shepherd ARS fans out to its own hosted ARAs over the broker),
and Relay speaks TRAPI 1.5, so they serve the TRAPI 1.5 corpus
(fixtures/ars_corpus/trapi15/). The submitted query is TRAPI 2.0, which is
what Shepherd's /submit requires; the standard query graph is the same in
both versions, so Relay reads it unchanged.
"""

import json
import pathlib

CORPUS = pathlib.Path(__file__).resolve().parents[1] / "fixtures/ars_corpus/trapi15"


def corpus(name):
    return json.loads((CORPUS / name).read_text())


STANDARD_QUERY = {
    "message": {
        "query_graph": corpus("response_aragorn.json")["message"]["query_graph"]
    }
}

PATHFINDER_QUERY = {
    "message": {
        "query_graph": {
            "nodes": {"n0": {"ids": ["MONDO:0005148"]}, "n1": {"ids": ["CHEBI:6801"]}},
            # TRAPI 2.0: no "edges": {} (minProperties 1) beside the paths
            "paths": {"p0": {"subject": "n0", "object": "n1"}},
        }
    }
}


def happy(infores, response_name, delay=0.2):
    return {
        "mode": "happy",
        "delay_sec": delay,
        "response": corpus(response_name),
    }


def _broken():
    """Survives pre-merge processing but fails TRAPI validation."""
    broken = corpus("response_aragorn.json")
    del broken["message"]["results"][0]["node_bindings"]
    return broken


SCENARIOS = {
    "single_ara_happy": {
        "query": STANDARD_QUERY,
        "aras": {"infores:aragorn": happy("infores:aragorn", "response_aragorn.json")},
    },
    "two_aras_merge": {
        "query": STANDARD_QUERY,
        "aras": {
            "infores:aragorn": happy("infores:aragorn", "response_aragorn.json"),
            "infores:arax": happy("infores:arax", "response_arax.json", delay=0.6),
        },
    },
    "two_aras_reversed_order": {
        "query": STANDARD_QUERY,
        "aras": {
            "infores:aragorn": happy(
                "infores:aragorn", "response_aragorn.json", delay=0.8
            ),
            "infores:arax": happy("infores:arax", "response_arax.json", delay=0.1),
        },
    },
    "all_empty": {
        "query": STANDARD_QUERY,
        "aras": {
            "infores:aragorn": {"mode": "empty", "delay_sec": 0.1},
            "infores:arax": {"mode": "empty", "delay_sec": 0.1},
        },
    },
    "one_errors_one_succeeds": {
        "query": STANDARD_QUERY,
        "aras": {
            "infores:aragorn": happy("infores:aragorn", "response_aragorn.json"),
            "infores:arax": {"mode": "error"},
        },
    },
    "unavailable_503": {
        "query": STANDARD_QUERY,
        "aras": {
            "infores:aragorn": happy("infores:aragorn", "response_aragorn.json"),
            "infores:arax": {"mode": "unavailable"},
        },
    },
    "garbage_response": {
        "query": STANDARD_QUERY,
        "aras": {
            "infores:aragorn": happy("infores:aragorn", "response_aragorn.json"),
            "infores:arax": {"mode": "garbage"},
        },
    },
    "silent_ara_times_out": {
        # 5-minute wait: run with --include-slow
        "query": STANDARD_QUERY,
        "slow": True,
        "aras": {
            "infores:aragorn": happy("infores:aragorn", "response_aragorn.json"),
            "infores:arax": {"mode": "silent"},
        },
    },
    "blocklist_removal": {
        "query": STANDARD_QUERY,
        "aras": {
            "infores:aragorn": happy("infores:aragorn", "response_blocklist.json"),
        },
    },
    # appraiser_down was retired when upstream removed the external
    # Appraiser call (Relay PR #884): neither stack contacts the appraiser
    # anymore, and the journal comparison would flag a stray call.
    "annotator_down": {
        "query": STANDARD_QUERY,
        "annotator": {"mode": "error"},
        "aras": {"infores:aragorn": happy("infores:aragorn", "response_aragorn.json")},
    },
    "pathfinder_shape": {
        "query": PATHFINDER_QUERY,
        "aras": {
            "infores:aragorn": {"mode": "empty", "delay_sec": 0.1},
        },
    },
    "validation_failure": {
        # validation is opt-in on the Shepherd side (ARS_VALIDATE_RESPONSES
        # defaults to false), so the query asks for it; Relay reads the same
        # top-level flag
        "query": {**STANDARD_QUERY, "validate": True},
        "aras": {
            "infores:aragorn": {
                "mode": "happy",
                "delay_sec": 0.1,
                "response": _broken(),
            },
        },
    },
}
