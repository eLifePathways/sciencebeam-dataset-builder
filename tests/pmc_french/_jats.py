"""Synthetic PMC JATS for the pmc_french tests."""

CC_BY_4 = "https://creativecommons.org/licenses/by/4.0/"
CC_BY_2 = "https://creativecommons.org/licenses/by/2.0/"

FRENCH_BODY = (
    "Le patient est dans la salle et les médecins sont avec une famille. " * 60
)
ENGLISH_BODY = "The patient is in the room and the doctors are with the family. " * 60


def jats(
    *,
    article_type: str = "research-article",
    lang: str = "fr",
    body: str = FRENCH_BODY,
    licence: str = CC_BY_4,
    doi: str = "10.0000/test.1",
    pub_dates: str = (
        '<pub-date pub-type="collection"><year>2019</year></pub-date>'
        '<pub-date pub-type="epub"><day>5</day><month>3</month><year>2019</year></pub-date>'
    ),
) -> str:
    return f"""<?xml version="1.0" encoding="UTF-8"?>
<article xmlns:xlink="http://www.w3.org/1999/xlink" article-type="{article_type}" xml:lang="{lang}">
<front><article-meta>
<article-id pub-id-type="pmcid">PMC9000001</article-id>
<article-id pub-id-type="doi">{doi}</article-id>
<title-group><article-title>Titre de test</article-title></title-group>
<contrib-group><contrib contrib-type="author"><name><surname>Auteur</surname><given-names>Test</given-names></name></contrib></contrib-group>
{pub_dates}
<permissions><license xlink:href="{licence}"><license-p>Licence.</license-p></license></permissions>
</article-meta></front>
<body><sec><p>{body}</p></sec></body>
</article>
"""
