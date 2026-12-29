"""Shepherd's changes to ARAX's Overlay/overlay_clinical_info.py and COHDIndex.py."""

from shepherd_utils.arax.ARAX_response import ARAXResponse
from shepherd_utils.arax.Overlay.overlay_clinical_info import OverlayClinicalInfo
from shepherd_utils.config import settings


def test_a_missing_cohd_file_is_a_clear_error(monkeypatch, tmp_path):
    """The worker starts without the COHD file, so the overlay has to say that it
    is missing, and must not leave an empty file in its place."""
    monkeypatch.setattr(settings, "arax_dbs_dir", str(tmp_path))
    response = ARAXResponse()

    OverlayClinicalInfo(response, None, {})

    assert response.status == "ERROR"
    assert "The COHD database is not at" in response.show()
    assert not list(tmp_path.glob("COHD*"))
