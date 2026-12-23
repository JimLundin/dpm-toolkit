"""Module for downloading and managing Access database files."""

from __future__ import annotations

from collections import defaultdict
from hashlib import sha256
from io import BytesIO
from logging import getLogger
from typing import TYPE_CHECKING

from requests import get, head
from requests.exceptions import RequestException

if TYPE_CHECKING:
    from .versions import Source, Versions

logger = getLogger(__name__)

HEADERS = {
    "User-Agent": (
        "Mozilla/5.0 (Windows NT 10.0; Win64; x64) "
        "AppleWebKit/537.36 (KHTML, like Gecko) "
        "Chrome/96.0.4664.93 Safari/537.36"
    ),
}


def verify_checksum(data: bytes, checksum: str) -> bool:
    """Verify the checksum of the data."""
    if not checksum.startswith("sha256:"):
        logger.error("Invalid checksum format: %s", checksum)
        return False

    return checksum == f"sha256:{sha256(data).hexdigest()}"


def download_source(source: Source) -> BytesIO:
    """Download the zip file containing the DPM database."""
    response = get(source["url"], timeout=30, allow_redirects=True, headers=HEADERS)
    response.raise_for_status()

    if checksum := source.get("checksum"):
        if not verify_checksum(response.content, checksum):
            logger.warning("Checksum verification failed")
    else:
        logger.warning("No checksum provided")

    return BytesIO(response.content)


def _remote_size(url: str) -> int | None:
    """Return the size the server reports for *url*, or None if unavailable."""
    try:
        response = head(url, timeout=30, allow_redirects=True, headers=HEADERS)
        response.raise_for_status()
    except RequestException as err:
        logger.warning("Could not check %s: %s", url, err)
        return None

    size = response.headers.get("Content-Length")
    return int(size) if size else None


def find_replaced_originals(versions: Versions) -> dict[str, set[str]]:
    """Find original files that were replaced without a new URL.

    The EBA sometimes overwrites a published file in place, which a comparison
    of URLs cannot reveal. A file counts as replaced when its remote size matches
    none of the sizes recorded for that URL; several versions may share one URL
    after an earlier replacement. Returns URLs grouped by framework version.
    """
    known_sizes: dict[str, set[int]] = defaultdict(set)
    frameworks: dict[str, str] = {}
    for version in versions:
        original = version["original"]
        if size := original.get("size"):
            known_sizes[original["url"]].add(size)
            frameworks[original["url"]] = version["version"]

    replaced: dict[str, set[str]] = defaultdict(set)
    for url, sizes in known_sizes.items():
        remote_size = _remote_size(url)
        if remote_size is not None and remote_size not in sizes:
            replaced[frameworks[url]].add(url)

    return dict(replaced)
