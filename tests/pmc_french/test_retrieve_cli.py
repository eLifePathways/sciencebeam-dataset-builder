"""Tests for pmc_french.retrieve_cli — downloading articles resumably."""

import json
from unittest.mock import patch

from sciencebeam_dataset_builder.pmc_french import retrieve_cli
from sciencebeam_dataset_builder.pmc_french.retrieve_cli import (
    retrieve,
    retrieve_with_retry,
)

PMC = "sciencebeam_dataset_builder.pmc_french.retrieve_cli.pmc"
METADATA = {
    "license_code": "CC BY",
    "xml_url": "s3://pmc-oa-opendata/PMC9000001.1/PMC9000001.1.xml?md5=a",
    "pdf_url": "s3://pmc-oa-opendata/PMC9000001.1/PMC9000001.1.pdf?md5=b",
}


def _download(s3_url: str) -> bytes:
    return b"<article/>" if s3_url.endswith(".xml?md5=a") else b"%PDF-1.4"


class TestRetrieve:
    def test_writes_the_pair_and_its_record(self, tmp_path):
        with (
            patch(f"{PMC}.latest_version", return_value=1),
            patch(f"{PMC}.read_metadata", return_value=METADATA),
            patch(f"{PMC}.download_checked", side_effect=_download),
        ):
            assert retrieve("PMC9000001", tmp_path) == ""
        assert (tmp_path / "PMC9000001.xml").read_bytes() == b"<article/>"
        assert (tmp_path / "PMC9000001.pdf").read_bytes() == b"%PDF-1.4"
        record = json.loads((tmp_path / "PMC9000001.json").read_text())
        assert record["version"] == 1
        assert record["pdf_source_url"].endswith("/PMC9000001.1/PMC9000001.1.pdf")
        assert record["open_data"]["license_code"] == "CC BY"

    def test_a_finished_article_is_skipped(self, tmp_path):
        (tmp_path / "PMC9000001.json").write_text("{}")
        with patch(f"{PMC}.latest_version") as latest:
            assert retrieve("PMC9000001", tmp_path) == ""
        latest.assert_not_called()

    def test_an_article_without_a_pdf_is_reported(self, tmp_path):
        metadata = {**METADATA, "pdf_url": None}
        with (
            patch(f"{PMC}.latest_version", return_value=1),
            patch(f"{PMC}.read_metadata", return_value=metadata),
        ):
            assert retrieve("PMC9000001", tmp_path) == "no PDF in PMC open data"
        assert not list(tmp_path.iterdir())

    def test_an_article_missing_from_the_open_data_is_reported(self, tmp_path):
        with patch(f"{PMC}.latest_version", return_value=None):
            assert retrieve("PMC9000001", tmp_path) == "not in PMC open data"


class TestRetry:
    def test_gives_the_last_error_after_every_attempt_fails(self, tmp_path):
        with patch(f"{PMC}.latest_version", side_effect=OSError("reset")) as latest:
            assert retrieve_with_retry("PMC9000001", tmp_path) == "OSError: reset"
        assert latest.call_count == retrieve_cli.ATTEMPTS
