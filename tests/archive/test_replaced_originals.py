"""Tests for detecting original files replaced in place."""

from datetime import date
from unittest.mock import MagicMock, patch

from requests.exceptions import ConnectionError as RequestsConnectionError

from dpm_toolkit.archive import find_replaced_originals, get_versions
from dpm_toolkit.archive.versions import Source, Version

HEAD = "dpm_toolkit.archive.download.head"
URL = "https://example.com/dpm.zip"


def _version(version_id: str, size: int | None) -> Version:
    source = Source(url=URL, checksum="sha256:0")
    original = source.copy()
    if size is not None:
        original["size"] = size
    return Version(
        id=version_id,
        version="4.4",
        type="release",
        semver="4.4.0",
        date=date(2026, 1, 1),
        original=original,
        archive=source,
        converted=source,
    )


def _response(size: str | None) -> MagicMock:
    return MagicMock(headers={"Content-Length": size} if size else {})


def test_unchanged_file_is_not_reported() -> None:
    with patch(HEAD, return_value=_response("10")):
        assert find_replaced_originals([_version("a", 10)]) == {}


def test_replaced_file_is_reported() -> None:
    with patch(HEAD, return_value=_response("11")):
        assert find_replaced_originals([_version("a", 10)]) == {"4.4": {URL}}


def test_registered_replacement_is_not_reported() -> None:
    versions = [_version("a", 10), _version("b", 11)]
    with patch(HEAD, return_value=_response("11")) as head:
        assert find_replaced_originals(versions) == {}
    head.assert_called_once()


def test_unreachable_or_unsized_response_is_not_reported() -> None:
    with patch(HEAD, side_effect=RequestsConnectionError):
        assert find_replaced_originals([_version("a", 10)]) == {}
    with patch(HEAD, return_value=_response(None)):
        assert find_replaced_originals([_version("a", 10)]) == {}


def test_every_registered_url_has_a_size() -> None:
    """The newest version at each URL needs a size, or it goes unchecked."""
    newest = {v["original"]["url"]: v for v in get_versions()}
    assert [v["id"] for v in newest.values() if "size" not in v["original"]] == []
