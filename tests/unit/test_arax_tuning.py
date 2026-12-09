"""The ARAX port's tuning switches (shepherd_utils/arax_tuning.py)."""

import gc

import pytest

from shepherd_utils import arax_tuning
from shepherd_utils.config import settings


@pytest.fixture(autouse=True)
def clean_state():
    yield
    arax_tuning._overrides.clear()
    arax_tuning._costs.clear()
    arax_tuning._remaining.clear()
    gc.enable()


def test_every_switch_has_a_boolean_setting():
    """Off by default once its answers are confirmed; xcrg_unpatched is not
    yet (docs/ARAX_TUNING.md)."""
    defaults = {
        name: type(settings).model_fields[switch.setting].default
        for name, switch in arax_tuning.SWITCHES.items()
    }
    assert defaults == {
        "smartapi_kp_list": False,
        "gc_during_query": False,
        "xcrg_unpatched": True,
        "xcrg_ngd_reverse_lookup": True,
    }


def test_a_querys_parameter_overrides_the_setting(mocker):
    mocker.patch.object(settings, "arax_smartapi_kp_list", False)
    mocker.patch.object(settings, "arax_gc_during_query", True)
    query = {"parameters": {"arax_tuning": {"smartapi_kp_list": True}}}

    assert arax_tuning.resolve(query) == {
        "smartapi_kp_list": True,
        "gc_during_query": True,
        "xcrg_unpatched": True,
        "xcrg_ngd_reverse_lookup": True,
    }
    assert arax_tuning.resolve({}) == {
        "smartapi_kp_list": False,
        "gc_during_query": True,
        "xcrg_unpatched": True,
        "xcrg_ngd_reverse_lookup": True,
    }


@pytest.mark.parametrize("value", ["true", 1, None, {"smartapi_kp_list": "yes"}])
def test_a_parameter_that_is_not_a_boolean_is_ignored(mocker, value):
    mocker.patch.object(settings, "arax_smartapi_kp_list", False)
    query = {"parameters": {"arax_tuning": value}}
    if not isinstance(value, dict):
        query = {"parameters": {"arax_tuning": {"smartapi_kp_list": value}}}

    assert arax_tuning.resolve(query)["smartapi_kp_list"] is False


def test_switches_last_for_the_query_and_costs_start_from_zero(mocker):
    mocker.patch.object(settings, "arax_smartapi_kp_list", False)
    arax_tuning.add_cost("smartapi_kp_list", 5)
    query = {"parameters": {"arax_tuning": {"smartapi_kp_list": True}}}

    with arax_tuning.query_tuning(query) as switches:
        assert switches["smartapi_kp_list"] is True
        assert arax_tuning.enabled("smartapi_kp_list") is True
        assert arax_tuning.costs_ms()["smartapi_kp_list"] == 0
        with arax_tuning.timed("smartapi_kp_list"):
            pass
        assert arax_tuning.costs_ms()["smartapi_kp_list"] > 0

    assert arax_tuning.enabled("smartapi_kp_list") is False


def _make_cycles(n=50_000):
    for _ in range(n):
        a = []
        a.append(a)


def test_gc_on_times_the_collectors_passes(mocker):
    mocker.patch.object(settings, "arax_gc_during_query", True)
    with arax_tuning.query_tuning({}):
        with arax_tuning.query_gc(own_process=True) as stats:
            assert gc.isenabled()
            _make_cycles()
        assert stats["on"] is True
        assert stats["collections"] > 0
        assert stats["pause_ms"] > 0
        assert arax_tuning.costs_ms()["gc_during_query"] == stats["pause_ms"]


def test_gc_off_disables_the_collector_for_the_block(mocker):
    mocker.patch.object(settings, "arax_gc_during_query", False)
    with arax_tuning.query_tuning({}):
        with arax_tuning.query_gc(own_process=True) as stats:
            assert not gc.isenabled()
            _make_cycles()
        assert gc.isenabled()
        assert stats == {"on": False, "collections": 0, "pause_ms": 0.0}
        assert arax_tuning.costs_ms()["gc_during_query"] == 0
    assert arax_tuning.collect_deferred() >= 0


def test_gc_stays_on_in_a_process_that_is_not_the_querys_own(mocker):
    mocker.patch.object(settings, "arax_gc_during_query", False)
    with arax_tuning.query_tuning({}):
        with arax_tuning.query_gc(own_process=False) as stats:
            assert gc.isenabled()
    assert stats["on"] is True


def test_gc_is_restored_when_the_query_raises(mocker):
    mocker.patch.object(settings, "arax_gc_during_query", False)
    callbacks = list(gc.callbacks)
    with pytest.raises(RuntimeError):
        with arax_tuning.query_gc(own_process=True):
            raise RuntimeError("boom")
    assert gc.isenabled()
    assert gc.callbacks == callbacks


def test_kp_selector_only_asks_smartapi_when_the_switch_is_on(mocker):
    import shepherd_utils.arax.Expand.kp_selector as ks

    mocker.patch.object(ks, "get_biolink_helper")
    fetch = mocker.patch.object(
        ks, "get_smartapi_kp_names", return_value={"infores:rtx-kg2"}
    )
    off = {"parameters": {"arax_tuning": {"smartapi_kp_list": False}}}
    on = {"parameters": {"arax_tuning": {"smartapi_kp_list": True}}}

    with arax_tuning.query_tuning(off):
        assert ks.KPSelector().valid_kps == {"infores:retriever"}
    fetch.assert_not_called()
    with arax_tuning.query_tuning(on):
        assert ks.KPSelector().valid_kps == {"infores:retriever", "infores:rtx-kg2"}
    fetch.assert_called_once()


def test_a_smartapi_fetch_is_the_switchs_cost(mocker):
    import shepherd_utils.arax.Expand.kp_selector as ks
    from shepherd_utils.arax.ARAX_response import ARAXResponse

    mocker.patch.object(ks, "_smartapi_kps", None)
    mocker.patch.object(ks, "_smartapi_kps_fetched_at", 0.0)
    mocker.patch(
        "shepherd_utils.arax.Expand.smartapi.SmartAPI.get_all_trapi_kp_registrations",
        return_value=[{"infores_name": "infores:spoke"}],
    )
    with arax_tuning.query_tuning({}):
        assert ks.get_smartapi_kp_names(ARAXResponse()) == {"infores:spoke"}
        first = arax_tuning.costs_ms()["smartapi_kp_list"]
        assert first > 0
        # cached: no fetch, no cost
        ks.get_smartapi_kp_names(ARAXResponse())
        assert arax_tuning.costs_ms()["smartapi_kp_list"] == first
