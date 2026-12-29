"""Tests for pmc_french.pmc — PMC search and the open data on AWS."""

import hashlib
from unittest.mock import MagicMock, patch

import pytest

from sciencebeam_dataset_builder.pmc_french import pmc

GET = "sciencebeam_dataset_builder.pmc_french.pmc.requests.get"


def _response(*, json=None, content=b""):
    response = MagicMock()
    response.json.return_value = json
    response.content = content
    return response


def _listing(*keys: str) -> bytes:
    contents = "".join(f"<Contents><Key>{key}</Key></Contents>" for key in keys)
    return (
        '<ListBucketResult xmlns="http://s3.amazonaws.com/doc/2006-03-01/">'
        f"{contents}</ListBucketResult>"
    ).encode()


class TestSearch:
    def test_pages_until_every_id_is_read(self):
        pages = [
            _response(json={"esearchresult": {"count": "3", "idlist": ["1", "2"]}}),
            _response(json={"esearchresult": {"count": "3", "idlist": ["3"]}}),
        ]
        with patch(GET, side_effect=pages) as get:
            assert pmc.search_pmcids(page_size=2) == ["PMC1", "PMC2", "PMC3"]
        assert get.call_args_list[1].kwargs["params"]["retstart"] == 2


class TestLatestVersion:
    def test_the_highest_version_wins(self):
        listing = _listing(
            "PMC9000001.1/PMC9000001.1.json",
            "PMC9000001.2/PMC9000001.2.json",
            "PMC9000001.2/PMC9000001.2.pdf",
        )
        with patch(GET, return_value=_response(content=listing)):
            assert pmc.latest_version("PMC9000001") == 2

    def test_an_article_missing_from_the_open_data_has_no_version(self):
        with patch(GET, return_value=_response(content=_listing())):
            assert pmc.latest_version("PMC9000001") is None


class TestDownload:
    def test_an_s3_url_becomes_https_and_its_md5(self):
        url, md5 = pmc.https_url("s3://pmc-oa-opendata/PMC1.1/PMC1.1.pdf?md5=abc")
        assert url == "https://pmc-oa-opendata.s3.amazonaws.com/PMC1.1/PMC1.1.pdf"
        assert md5 == "abc"

    def test_a_url_outside_the_bucket_is_refused(self):
        with pytest.raises(pmc.PmcError):
            pmc.https_url("s3://elsewhere/PMC1.1/PMC1.1.pdf")

    def test_matching_bytes_are_returned(self):
        content = b"%PDF-1.4"
        md5 = hashlib.md5(content).hexdigest()
        with patch(GET, return_value=_response(content=content)):
            assert (
                pmc.download_checked(f"s3://pmc-oa-opendata/k.pdf?md5={md5}") == content
            )

    def test_a_truncated_download_is_refused(self):
        with patch(GET, return_value=_response(content=b"%PDF")):
            with pytest.raises(pmc.PmcError, match="MD5 mismatch"):
                pmc.download_checked("s3://pmc-oa-opendata/k.pdf?md5=0000")
