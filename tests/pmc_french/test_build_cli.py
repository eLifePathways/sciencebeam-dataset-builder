"""Tests for pmc_french.build_cli — building both tiers locally from retrieved articles."""

import csv
import json

import pyarrow.parquet as pq

from sciencebeam_dataset_builder.pmc_french.build_cli import main

from tests.pmc_french._jats import CC_BY_2, CC_BY_4, jats

OPEN_REPO = "sciencebeam-dataset-pmc-fr"
RESTRICTED_REPO = "sciencebeam-dataset-pmc-fr-restricted"


def _retrieved(output_dir, pmcid: str, xml: str) -> None:
    documents = output_dir / "documents"
    documents.mkdir(parents=True, exist_ok=True)
    (documents / f"{pmcid}.xml").write_text(xml, encoding="utf-8")
    (documents / f"{pmcid}.pdf").write_bytes(f"%PDF-1.4 {pmcid}".encode())
    record = {
        "pmcid": pmcid,
        "version": 1,
        "xml_source_url": f"https://example.org/{pmcid}.xml",
        "xml_downloaded_at": "2026-01-01T00:00:00Z",
        "pdf_source_url": f"https://example.org/{pmcid}.pdf",
        "pdf_downloaded_at": "2026-01-01T00:00:00Z",
        "open_data": {"license_code": "CC BY", "is_retracted": False},
    }
    (documents / f"{pmcid}.json").write_text(json.dumps(record), encoding="utf-8")


def _ids(repo_dir) -> list[str]:
    return sorted(
        id_value
        for shard in repo_dir.rglob("*.parquet")
        for id_value in pq.read_table(shard, columns=["id"]).column("id").to_pylist()
    )


def _report(output_dir) -> dict[str, dict[str, str]]:
    with (output_dir / "import-report.csv").open(encoding="utf-8") as f:
        return {row["id"]: row for row in csv.DictReader(f)}


def _corpus(output_dir):
    _retrieved(output_dir, "PMC9000001", jats(licence=CC_BY_4))
    _retrieved(output_dir, "PMC9000002", jats(licence=CC_BY_2))
    _retrieved(output_dir, "PMC9000003", jats(article_type="letter"))
    _retrieved(
        output_dir, "PMC9000004", jats(article_type="other", body="Image. " * 10)
    )


class TestBuild:
    def test_routes_each_article_by_its_jats_licence(self, tmp_path):
        _corpus(tmp_path)
        main([str(tmp_path)])
        releases = tmp_path / "corpus-build"
        assert _ids(releases / OPEN_REPO) == ["PMC9000001"]
        assert _ids(releases / RESTRICTED_REPO) == ["PMC9000002"]

    def test_the_report_gives_every_article_a_decision(self, tmp_path):
        _corpus(tmp_path)
        main([str(tmp_path)])
        report = _report(tmp_path)
        assert report["PMC9000001"]["tier"] == "open"
        assert report["PMC9000002"]["tier"] == "restricted"
        assert report["PMC9000002"]["reason"] == "CC BY 2.0 is not publishable"
        assert report["PMC9000003"]["reason"] == "article-type letter"
        assert report["PMC9000004"]["reason"] == "short item"
        assert {r["decision"] for r in report.values()} == {"imported", "excluded"}
        assert report["PMC9000001"]["split"] in {"train", "validation", "test"}
        assert report["PMC9000003"]["split"] == ""

    def test_each_release_carries_its_card_and_manifest(self, tmp_path):
        _corpus(tmp_path)
        main([str(tmp_path)])
        open_repo = tmp_path / "corpus-build" / OPEN_REPO
        assert (open_repo / "README.md").exists()
        assert (open_repo / "attributions.csv").exists()
        assert (open_repo / "releases" / "v1.0.0.csv").exists()
        assert not (
            tmp_path / "corpus-build" / RESTRICTED_REPO / "attributions.csv"
        ).exists()

    def test_a_rebuild_replaces_the_earlier_one(self, tmp_path):
        _corpus(tmp_path)
        main([str(tmp_path)])
        for suffix in ("json", "xml", "pdf"):
            (tmp_path / "documents" / f"PMC9000002.{suffix}").unlink()
        main([str(tmp_path)])
        assert not (tmp_path / "corpus-build" / RESTRICTED_REPO).exists()
        assert "PMC9000002" not in _report(tmp_path)
