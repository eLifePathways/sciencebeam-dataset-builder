"""Download French CC BY / CC0 PMC articles, JATS and PDF, into a local folder.

    python -m sciencebeam_dataset_builder.pmc_french.retrieve_cli data/output/pmc-french

Each article lands in `documents/` as `<PMCID>.xml`, `.pdf` and `.json`. The JSON is
written last, so a rerun skips finished articles and redoes interrupted ones.
"""

import argparse
import csv
import functools
import json
import logging
import sys
from collections import Counter
from concurrent.futures import ThreadPoolExecutor
from datetime import UTC, datetime
from pathlib import Path

from tqdm import tqdm

from sciencebeam_dataset_builder.pmc_french import pmc

LOGGER = logging.getLogger(__name__)

DOCUMENTS_DIRECTORY = "documents"
CANDIDATES_FILENAME = "candidates.txt"
FAILURES_FILENAME = "retrieve-failures.csv"
ATTEMPTS = 3


def _now() -> str:
    return datetime.now(UTC).strftime("%Y-%m-%dT%H:%M:%SZ")


def pmc_number(pmcid: str) -> int:
    return int(pmcid.removeprefix("PMC"))


def retrieve(pmcid: str, documents_dir: Path) -> str:
    """Download one article. Returns "" when it is on disk, else why it is not."""
    record_path = documents_dir / f"{pmcid}.json"
    if record_path.exists():
        return ""
    version = pmc.latest_version(pmcid)
    if version is None:
        return "not in PMC open data"
    metadata = pmc.read_metadata(pmcid, version)
    for kind in ("xml", "pdf"):
        if not metadata.get(f"{kind}_url"):
            return f"no {kind.upper()} in PMC open data"

    xml = pmc.download_checked(metadata["xml_url"])
    xml_downloaded_at = _now()
    pdf = pmc.download_checked(metadata["pdf_url"])
    pdf_downloaded_at = _now()
    (documents_dir / f"{pmcid}.xml").write_bytes(xml)
    (documents_dir / f"{pmcid}.pdf").write_bytes(pdf)
    record = {
        "pmcid": pmcid,
        "version": version,
        "xml_source_url": pmc.https_url(metadata["xml_url"])[0],
        "xml_downloaded_at": xml_downloaded_at,
        "pdf_source_url": pmc.https_url(metadata["pdf_url"])[0],
        "pdf_downloaded_at": pdf_downloaded_at,
        "open_data": metadata,
    }
    record_path.write_text(json.dumps(record, indent=2) + "\n", encoding="utf-8")
    return ""


def retrieve_with_retry(pmcid: str, documents_dir: Path) -> str:
    error = ""
    for attempt in range(1, ATTEMPTS + 1):
        try:
            return retrieve(pmcid, documents_dir)
        except Exception as exc:
            error = f"{type(exc).__name__}: {exc}"
            LOGGER.warning(
                "%s: attempt %d/%d failed: %s", pmcid, attempt, ATTEMPTS, error
            )
    return error


def write_failures(path: Path, failures: list[tuple[str, str]]) -> None:
    with path.open("w", encoding="utf-8", newline="") as f:
        writer = csv.writer(f)
        writer.writerow(("pmcid", "reason"))
        writer.writerows(failures)


def parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter
    )
    parser.add_argument("output_dir", type=Path)
    parser.add_argument(
        "--limit",
        type=int,
        help="Retrieve only the first N candidates, for a trial run.",
    )
    parser.add_argument("--workers", type=int, default=4)
    parser.add_argument("--debug", action="store_true")
    return parser.parse_args(argv)


def main(argv: list[str] | None = None) -> None:
    args = parse_args(argv)
    logging.basicConfig(
        level=logging.DEBUG if args.debug else logging.INFO,
        format="%(asctime)s %(levelname)-8s %(message)s",
        stream=sys.stderr,
    )
    documents_dir = args.output_dir / DOCUMENTS_DIRECTORY
    documents_dir.mkdir(parents=True, exist_ok=True)

    pmcids = sorted(pmc.search_pmcids(), key=pmc_number)
    (args.output_dir / CANDIDATES_FILENAME).write_text(
        "".join(f"{pmcid}\n" for pmcid in pmcids), encoding="utf-8"
    )
    print(f"{len(pmcids)} candidate article(s)")
    if args.limit is not None:
        pmcids = pmcids[: args.limit]

    fetch = functools.partial(retrieve_with_retry, documents_dir=documents_dir)
    with ThreadPoolExecutor(max_workers=args.workers) as pool:
        outcomes = list(
            tqdm(pool.map(fetch, pmcids), total=len(pmcids), unit=" articles")
        )

    failures = [(pmcid, reason) for pmcid, reason in zip(pmcids, outcomes) if reason]
    write_failures(args.output_dir / FAILURES_FILENAME, failures)
    print(f"{len(pmcids) - len(failures)} of {len(pmcids)} article(s) on disk")
    for reason, count in Counter(reason for _, reason in failures).most_common():
        print(f"  not retrieved, {reason}: {count}")


if __name__ == "__main__":
    main()
