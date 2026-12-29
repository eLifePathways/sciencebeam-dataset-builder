"""Tests for pmc_french.documents — reading a PMC article and deciding whether it is left out."""

from sciencebeam_dataset_builder.pmc_french.documents import (
    exclusion_reason,
    guess_language,
    read_article,
)

from tests.pmc_french._jats import CC_BY_2, ENGLISH_BODY, jats


class TestReadArticle:
    def test_reads_the_fields_a_release_needs(self):
        article = read_article(jats())
        assert article is not None
        assert article.doi == "10.0000/test.1"
        assert article.pub_date == "2019-03-05"
        assert article.article_type == "research-article"
        assert article.language == "fr"
        assert article.body_language == "fr"
        assert article.licence == "CC BY 4.0"

    def test_the_licence_version_comes_from_the_jats(self):
        article = read_article(jats(licence=CC_BY_2))
        assert article is not None
        assert article.licence == "CC BY 2.0"

    def test_prefers_the_electronic_date_in_newer_jats(self):
        article = read_article(
            jats(
                pub_dates=(
                    '<pub-date publication-format="print" date-type="pub"><year>2020</year></pub-date>'
                    '<pub-date publication-format="electronic" date-type="pub">'
                    "<month>7</month><year>2019</year></pub-date>"
                )
            )
        )
        assert article is not None
        assert article.pub_date == "2019-07"

    def test_a_day_without_a_month_is_dropped(self):
        article = read_article(
            jats(
                pub_dates='<pub-date pub-type="epub"><day>5</day><year>2019</year></pub-date>'
            )
        )
        assert article is not None
        assert article.pub_date == "2019"

    def test_unparseable_xml_reads_as_none(self):
        assert read_article("<article><body>") is None


class TestExclusionReason:
    def test_a_research_article_is_imported(self):
        assert exclusion_reason(read_article(jats())) == ""

    def test_letters_editorials_and_errata_are_left_out(self):
        for article_type in (
            "letter",
            "reply",
            "editorial",
            "correction",
            "retraction",
        ):
            article = read_article(jats(article_type=article_type))
            assert exclusion_reason(article) == f"article-type {article_type}"

    def test_a_short_item_is_left_out(self):
        article = read_article(jats(article_type="other", body="Image clinique. " * 20))
        assert exclusion_reason(article) == "short item"

    def test_an_english_body_is_reported_but_not_left_out(self):
        article = read_article(jats(body=ENGLISH_BODY))
        assert article is not None
        assert article.body_language == "en"
        assert exclusion_reason(article) == ""

    def test_unparseable_xml_is_left_out(self):
        assert exclusion_reason(None) == "XML not well-formed"


class TestGuessLanguage:
    def test_too_few_function_words_is_not_guessed(self):
        assert guess_language("Figure 1") == "too little text"

    def test_a_bilingual_text_is_mixed(self):
        english = "The patient is in the room and the doctors are with the family. "
        french = "Le patient est dans la salle et les médecins sont avec une famille. "
        assert guess_language((english + french) * 10) == "mixed"
