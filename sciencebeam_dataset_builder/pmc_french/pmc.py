"""Find French-language CC BY / CC0 articles in PMC and fetch them from PMC's open data on AWS."""

import hashlib
import re
import xml.etree.ElementTree as ET
from typing import Any

import requests

ESEARCH_URL = "https://eutils.ncbi.nlm.nih.gov/entrez/eutils/esearch.fcgi"
OPEN_DATA_URL = "https://pmc-oa-opendata.s3.amazonaws.com"
OPEN_DATA_BUCKET = "s3://pmc-oa-opendata/"
FRENCH_OPEN_QUERY = 'french[la] AND ("cc by license"[filter] OR "cc0 license"[filter])'
TOOL = "sciencebeam-dataset-builder"
HEADERS = {"User-Agent": TOOL}
TIMEOUT = 120

_S3_NAMESPACE = "{http://s3.amazonaws.com/doc/2006-03-01/}"


class PmcError(RuntimeError):
    """PMC did not return what was expected."""


def search_pmcids(query: str = FRENCH_OPEN_QUERY, page_size: int = 5000) -> list[str]:
    """Every PMCID matching `query`, as `PMC<n>`."""
    pmcids: list[str] = []
    while True:
        params: dict[str, str | int] = {
            "db": "pmc",
            "term": query,
            "retmode": "json",
            "retstart": len(pmcids),
            "retmax": page_size,
            "tool": TOOL,
        }
        response = requests.get(
            ESEARCH_URL, params=params, headers=HEADERS, timeout=TIMEOUT
        )
        response.raise_for_status()
        result = response.json()["esearchresult"]
        batch = result.get("idlist", [])
        pmcids.extend(f"PMC{uid}" for uid in batch)
        if not batch or len(pmcids) >= int(result["count"]):
            return pmcids


def latest_version(pmcid: str) -> int | None:
    """The newest version of `pmcid` in the open data, or None if it is not there."""
    response = requests.get(
        OPEN_DATA_URL,
        params={"list-type": "2", "prefix": f"{pmcid}."},
        headers=HEADERS,
        timeout=TIMEOUT,
    )
    response.raise_for_status()
    key_pattern = re.compile(rf"^{re.escape(pmcid)}\.(\d+)/")
    versions = [
        int(match.group(1))
        for key in ET.fromstring(response.content).iter(f"{_S3_NAMESPACE}Key")
        if (match := key_pattern.match(key.text or ""))
    ]
    return max(versions, default=None)


def read_metadata(pmcid: str, version: int) -> dict[str, Any]:
    """The open data's JSON record for one article version."""
    name = f"{pmcid}.{version}"
    response = requests.get(
        f"{OPEN_DATA_URL}/{name}/{name}.json", headers=HEADERS, timeout=TIMEOUT
    )
    response.raise_for_status()
    metadata: dict[str, Any] = response.json()
    return metadata


def https_url(s3_url: str) -> tuple[str, str]:
    """`s3://pmc-oa-opendata/<key>?md5=<hex>` as an HTTPS URL and its expected MD5."""
    if not s3_url.startswith(OPEN_DATA_BUCKET):
        raise PmcError(f"not a PMC open data URL: {s3_url!r}")
    key, _, md5 = s3_url.removeprefix(OPEN_DATA_BUCKET).partition("?md5=")
    return f"{OPEN_DATA_URL}/{key}", md5


def download_checked(s3_url: str) -> bytes:
    """Fetch one open data file and verify it against the MD5 the record states."""
    url, md5 = https_url(s3_url)
    response = requests.get(url, headers=HEADERS, timeout=TIMEOUT)
    response.raise_for_status()
    if md5 and hashlib.md5(response.content).hexdigest() != md5:
        raise PmcError(f"MD5 mismatch for {url}")
    return response.content
