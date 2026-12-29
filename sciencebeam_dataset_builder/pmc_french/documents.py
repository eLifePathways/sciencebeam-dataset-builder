"""One retrieved PMC article: the fields a release needs, and whether it is left out."""

import re
import xml.etree.ElementTree as ET
from dataclasses import dataclass

from sciencebeam_dataset_builder.dataset.license.extract_license import (
    extract_licence,
    parse_xml,
)

XML_LANG = "{http://www.w3.org/XML/1998/namespace}lang"

# Letters, editorials and errata.
EXCLUDED_ARTICLE_TYPES = frozenset(
    {"letter", "reply", "editorial", "correction", "retraction"}
)
# Below this the body is a caption or a short note, e.g. "images in medicine".
MIN_BODY_CHARACTERS = 3000

_FRENCH_WORDS = frozenset(
    "le la les des du de et est une un pour dans que qui sur par au aux avec ne pas ce "
    "cette sont".split()
)
_ENGLISH_WORDS = frozenset(
    "the of and is are for in that which on by with this these not was were from an "
    "to".split()
)
_WORD = re.compile(r"[a-zàâçéèêëîïôûùüÿœ]+")
_MIN_LANGUAGE_WORDS = 20

# Electronic publication date first, then print, then the issue's.
_PUB_DATE_ORDER = ("epub", "ppub", "collection")


@dataclass(frozen=True)
class Article:
    doi: str
    pub_date: str
    article_type: str
    language: str
    body_characters: int
    body_language: str
    licence: str


def read_article(xml_text: str) -> Article | None:
    """The article's fields, or None if its XML cannot be parsed."""
    root = parse_xml(xml_text)
    if root is None:
        return None
    meta = root.find("front/article-meta")
    body = _text(root.find("body"))
    return Article(
        doi=_doi(meta),
        pub_date=_pub_date(meta),
        article_type=root.get("article-type", ""),
        language=root.get(XML_LANG, ""),
        body_characters=len(body),
        body_language=guess_language(body),
        licence=extract_licence(xml_text).label,
    )


def exclusion_reason(article: Article | None) -> str:
    """Why the article is left out, or "" if it is imported."""
    if article is None:
        return "XML not well-formed"
    if article.article_type in EXCLUDED_ARTICLE_TYPES:
        return f"article-type {article.article_type}"
    if article.body_characters < MIN_BODY_CHARACTERS:
        return "short item"
    return ""


def guess_language(text: str) -> str:
    """`fr`, `en`, `mixed` or `too little text`, from common function words."""
    words = _WORD.findall(text.lower())
    french = sum(word in _FRENCH_WORDS for word in words)
    english = sum(word in _ENGLISH_WORDS for word in words)
    if french + english < _MIN_LANGUAGE_WORDS:
        return "too little text"
    if french > 2 * english:
        return "fr"
    if english > 2 * french:
        return "en"
    return "mixed"


def _text(element: ET.Element | None) -> str:
    return " ".join(" ".join(element.itertext()).split()) if element is not None else ""


def _doi(meta: ET.Element | None) -> str:
    if meta is None:
        return ""
    for article_id in meta.findall("article-id"):
        if article_id.get("pub-id-type") == "doi":
            return (article_id.text or "").strip()
    return ""


def _pub_date_kind(pub_date: ET.Element) -> str:
    if kind := pub_date.get("pub-type"):
        return kind
    date_type = pub_date.get("date-type", "")
    if date_type == "pub":
        return "ppub" if pub_date.get("publication-format") == "print" else "epub"
    return date_type


def _pub_date(meta: ET.Element | None) -> str:
    if meta is None:
        return ""
    dates = {_pub_date_kind(d): d for d in reversed(meta.findall("pub-date"))}
    chosen = next((dates[k] for k in _PUB_DATE_ORDER if k in dates), None)
    if chosen is None:
        chosen = meta.find("pub-date")
    if chosen is None:
        return ""
    year = (chosen.findtext("year") or "").strip()
    month = (chosen.findtext("month") or "").strip()
    day = (chosen.findtext("day") or "").strip()
    if not year:
        return ""
    parts = [year]
    if month:
        parts.append(month.zfill(2))
        if day:
            parts.append(day.zfill(2))
    return "-".join(parts)
