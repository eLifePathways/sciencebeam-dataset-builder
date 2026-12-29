"""Build the French PMC corpus's open and restricted releases locally from retrieved articles.

    python -m sciencebeam_dataset_builder.pmc_french.build_cli data/output/pmc-french

Leaves out letters, editorials, errata and short items, splits the rest 20/30/50 by a hash
of `uid`, routes each article by the licence its JATS states, and writes one release per
tier under `corpus-build/`, replacing any earlier build there, plus `import-report.csv`.
Uploads nothing.
"""

import argparse
import csv
import json
import shutil
from collections import Counter
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

from sciencebeam_dataset_builder.corpus import layout
from sciencebeam_dataset_builder.corpus.build_cli import build_table
from sciencebeam_dataset_builder.corpus.layout import PAIRING_PDF_JATS, Tier
from sciencebeam_dataset_builder.corpus.publish import prepare_release
from sciencebeam_dataset_builder.corpus.registry import Corpus
from sciencebeam_dataset_builder.corpus.routing import route_licence
from sciencebeam_dataset_builder.corpus.verify import licences_are_publishable
from sciencebeam_dataset_builder.dataset.schema import make_uid
from sciencebeam_dataset_builder.dataset.split import DEFAULT_FRACTIONS, assign_split
from sciencebeam_dataset_builder.pmc_french.documents import (
    exclusion_reason,
    read_article,
)
from sciencebeam_dataset_builder.pmc_french.retrieve_cli import (
    DOCUMENTS_DIRECTORY,
    pmc_number,
)

# Not in the registry yet: it has no Hub repos, so it is built locally only.
PMC_FR = Corpus(
    name="pmc-fr",
    source="pmc_fr",
    tiers=(Tier.OPEN, Tier.RESTRICTED),
    pairings=(PAIRING_PDF_JATS,),
    legacy_config="",
    languages=("fr",),
    description="French-language CC BY and CC0 articles from PubMed Central.",
)

RELEASES_DIRECTORY = "corpus-build"
REPORT_FILENAME = "import-report.csv"
REPORT_FIELDS = (
    "id",
    "uid",
    "doi",
    "pub_date",
    "article_type",
    "language",
    "body_language",
    "body_characters",
    "licence",
    "open_data_licence",
    "retracted",
    "decision",
    "reason",
    "tier",
    "split",
)


def read_records(documents_dir: Path) -> list[dict[str, Any]]:
    """Every fully retrieved article's record, in PMCID order."""
    records = [
        json.loads(path.read_text(encoding="utf-8"))
        for path in documents_dir.glob("PMC*.json")
    ]
    return sorted(records, key=lambda record: pmc_number(record["pmcid"]))


def assess(record: dict[str, Any], documents_dir: Path) -> dict[str, str]:
    """One report row: what the article is, and whether and where it is imported."""
    pmcid = record["pmcid"]
    uid = make_uid(PMC_FR.source, pmcid)
    xml_text = (documents_dir / f"{pmcid}.xml").read_text(encoding="utf-8")
    article = read_article(xml_text)
    reason = exclusion_reason(article)
    open_data = record.get("open_data", {})
    row = {
        "id": pmcid,
        "uid": uid,
        "doi": article.doi if article else "",
        "article_type": article.article_type if article else "",
        "language": article.language if article else "",
        "body_language": article.body_language if article else "",
        "body_characters": str(article.body_characters) if article else "",
        "licence": article.licence if article else "",
        "open_data_licence": open_data.get("license_code") or "",
        "retracted": "yes" if open_data.get("is_retracted") else "no",
        "decision": "excluded" if reason else "imported",
        "reason": reason,
        "tier": "",
        "split": "",
        "pub_date": article.pub_date if article else "",
    }
    if not reason:
        verdict = route_licence(uid, row["licence"])
        row["tier"] = verdict.tier.value
        row["reason"] = verdict.reason
        row["split"] = assign_split(uid, DEFAULT_FRACTIONS)
    return row


def release_row(
    record: dict[str, Any], assessed: dict[str, str], documents_dir: Path
) -> dict[str, Any]:
    """The fields `build_table` maps onto the corpus schema."""
    pmcid = record["pmcid"]
    return {
        "id": pmcid,
        "doi": assessed["doi"],
        "version": str(record["version"]),
        "pub_date": assessed["pub_date"],
        "_licence": assessed["licence"],
        "xml_ftfy_applied": False,
        "xml_source_url": record["xml_source_url"],
        "xml_downloaded_at": record["xml_downloaded_at"],
        "pdf_source_url": record["pdf_source_url"],
        "pdf_downloaded_at": record["pdf_downloaded_at"],
        "xml": (documents_dir / f"{pmcid}.xml").read_text(encoding="utf-8"),
        "pdf": (documents_dir / f"{pmcid}.pdf").read_bytes(),
    }


def write_report(path: Path, rows: list[dict[str, str]]) -> None:
    with path.open("w", encoding="utf-8", newline="") as f:
        writer = csv.DictWriter(f, fieldnames=REPORT_FIELDS, extrasaction="ignore")
        writer.writeheader()
        writer.writerows(rows)


def build_tier(
    tier: Tier,
    records: list[dict[str, Any]],
    report: list[dict[str, str]],
    documents_dir: Path,
    releases_dir: Path,
    version: str,
) -> None:
    chosen = [
        (record, assessed)
        for record, assessed in zip(records, report)
        if assessed["tier"] == tier.value
    ]
    root = releases_dir / layout.repo_name(PMC_FR.name, tier)
    if root.exists():
        shutil.rmtree(root)
    if not chosen:
        print(f"No articles route to {tier.value}")
        return

    rows = [release_row(record, assessed, documents_dir) for record, assessed in chosen]
    if tier.public and (
        violations := licences_are_publishable(row["_licence"] for row in rows)
    ):
        raise SystemExit(f"Refusing to build {tier.value}: {violations}")

    now = datetime.now(UTC)
    release = prepare_release(
        corpus=PMC_FR,
        tier=tier,
        pairing=PAIRING_PDF_JATS,
        table=build_table(rows, now.strftime("%Y-%m-%dT%H:%M:%SZ")),
        splits={assessed["id"]: assessed["split"] for _, assessed in chosen},
        version=version,
        output_dir=releases_dir,
        pending=[],
        timestamp=now,
    )
    counts = release.counts[PAIRING_PDF_JATS]
    print(
        f"Wrote {release.root}: "
        + ", ".join(f"{split} {count}" for split, count in counts.items())
    )


def parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter
    )
    parser.add_argument(
        "output_dir", type=Path, help="The folder retrieve_cli downloaded into."
    )
    parser.add_argument("--version", default="v1.0.0")
    return parser.parse_args(argv)


def main(argv: list[str] | None = None) -> None:
    args = parse_args(argv)
    documents_dir = args.output_dir / DOCUMENTS_DIRECTORY
    records = read_records(documents_dir)
    if not records:
        raise SystemExit(f"No retrieved articles under {documents_dir}")

    report = [assess(record, documents_dir) for record in records]
    write_report(args.output_dir / REPORT_FILENAME, report)

    imported = Counter(row["tier"] for row in report if row["decision"] == "imported")
    excluded = Counter(row["reason"] for row in report if row["decision"] == "excluded")
    print(f"{len(report)} article(s): {sum(imported.values())} imported")
    for tier_name, count in sorted(imported.items()):
        print(f"  {tier_name}: {count}")
    for reason, count in excluded.most_common():
        print(f"  excluded, {reason}: {count}")

    for tier in PMC_FR.tiers:
        build_tier(
            tier,
            records,
            report,
            documents_dir,
            args.output_dir / RELEASES_DIRECTORY,
            args.version,
        )
    print(f"Report: {args.output_dir / REPORT_FILENAME}")
    print("Local build only; nothing was uploaded.")


if __name__ == "__main__":
    main()
