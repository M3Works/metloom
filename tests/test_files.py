"""
Tests for CSVPointData download caching (metloom/pointdata/files.py):

* an error response is never written to the cache, and
* a cached file is reused only while the remote copy is unchanged, so an
  upstream reprocess is picked up without re-downloading every call.

CSASMet is used as a concrete CSVPointData; only the base-class ``_download``
path is exercised, with ``requests`` fully mocked (no network).
"""
import json
from pathlib import Path
from unittest.mock import MagicMock, patch

import pytest
import requests

from metloom.pointdata import CSASMet

URL = "https://example.com/data/FAKE_1hr.csv"
GET = "metloom.pointdata.files.requests.get"
HEAD = "metloom.pointdata.files.requests.head"


def _get_response(lines, headers):
    r = MagicMock()
    r.iter_lines.return_value = lines
    r.headers = headers
    r.raise_for_status.return_value = None
    r.__enter__.return_value = r
    r.__exit__.return_value = None
    return r


def _error_response():
    r = MagicMock()
    r.headers = {}
    r.raise_for_status.side_effect = requests.HTTPError("502 Server Error")
    r.__enter__.return_value = r
    r.__exit__.return_value = None
    return r


def _head_response(headers):
    h = MagicMock()
    h.headers = headers
    h.raise_for_status.return_value = None
    return h


@pytest.fixture
def station(tmp_path):
    return CSASMet("SASP", cache=tmp_path)


def test_error_response_is_not_cached(station):
    """A non-200 must raise and leave nothing (not even a .part) in the cache."""
    filename = station._cache.joinpath(Path(URL).name)
    with patch(GET, return_value=_error_response()):
        with pytest.raises(requests.HTTPError):
            station._download([URL])
    assert not filename.exists()
    assert not station._meta_path(filename).exists()
    assert not filename.with_name(filename.name + ".part").exists()


def test_download_writes_file_and_metadata(station):
    filename = station._cache.joinpath(Path(URL).name)
    headers = {"Last-Modified": "Wed, 01 Jan 2025 00:00:00 GMT",
               "Content-Length": "123"}
    with patch(GET, return_value=_get_response([b"a,b", b"1,2"], headers)):
        station._download([URL])
    assert filename.exists()
    stored = json.loads(station._meta_path(filename).read_text())
    assert stored["last_modified"] == headers["Last-Modified"]


def test_unchanged_remote_uses_cache(station):
    """Second call: HEAD matches stored validators -> no re-download."""
    headers = {"Last-Modified": "Wed, 01 Jan 2025 00:00:00 GMT"}
    with patch(GET, return_value=_get_response([b"a,b", b"1,2"], headers)) \
            as mget:
        station._download([URL])
        with patch(HEAD, return_value=_head_response(headers)) as mhead:
            station._download([URL])
    assert mget.call_count == 1
    assert mhead.call_count == 1


def test_changed_remote_redownloads(station):
    """Second call: HEAD shows a new Last-Modified -> re-download."""
    old = {"Last-Modified": "Wed, 01 Jan 2025 00:00:00 GMT"}
    new = {"Last-Modified": "Thu, 15 May 2025 00:00:00 GMT"}
    with patch(GET, return_value=_get_response([b"a,b", b"1,2"], old)) as mget:
        station._download([URL])
        with patch(HEAD, return_value=_head_response(new)):
            station._download([URL])
    assert mget.call_count == 2


def test_failed_refresh_keeps_cache(station):
    """If the freshness HEAD fails (offline), reuse the cached file."""
    headers = {"Last-Modified": "Wed, 01 Jan 2025 00:00:00 GMT"}
    with patch(GET, return_value=_get_response([b"a,b", b"1,2"], headers)) \
            as mget:
        station._download([URL])
        with patch(HEAD, side_effect=requests.ConnectionError("offline")):
            files = station._download([URL])
    assert mget.call_count == 1
    assert files[0].exists()


def test_no_validators_trusts_cache(station):
    """A host that serves no validators shouldn't re-download every call."""
    with patch(GET, return_value=_get_response([b"a,b", b"1,2"], {})) as mget:
        station._download([URL])
        with patch(HEAD, return_value=_head_response({})) as mhead:
            station._download([URL])
    assert mget.call_count == 1
    assert mhead.call_count == 1
