"""Word rules for the tone of FOMC texts, and patterns to split them into sentences.

Hawkish means worried about inflation and leaning towards higher rates; dovish
means worried about growth or jobs and leaning towards lower rates.

The rules were written with the help of the training sentences of Shah et al.
2023, "Trillion Dollar Words" (CC BY-NC 4.0), and are measured on its test
sentences by ``tests/test_tone_benchmark.py``. Do not change them to fit the test
sentences: the result would no longer say how good they are. They moved here
from de-fomc-media-stocks-dagster unchanged, with the same result.

Spark runs the patterns with Java regular expressions. ``(?U)`` makes ``\\b``,
``\\w`` and case work on Unicode text, as in Python.
"""

# Scores closer to zero than this are neutral.
NEUTRAL_BELOW = 0.2


def _near(topic: str, direction: str) -> str:
    gap = r"\b(?:\W+\w+){0,6}?\W+\b"
    return rf"(?:(?:{topic}){gap}(?:{direction})|(?:{direction}){gap}(?:{topic}))"


# A topic moving up or down, at most six words apart in either order.
UP_IS_HAWKISH = r"inflation|prices?|wages?|growth|activity|gdp|employment|payrolls?|job gains|labor market|demand|spending"
UP_IS_DOVISH = r"unemployment|slack"
UP = r"rise|rises|risen|rising|rose|increase\w*|increasing\w*|higher|elevated|high|strong\w*|robust|solid|tight\w*|upside|accelerat\w+|picked up|moved up|edged up|rebound\w*|rapid\w*|expand\w+"
DOWN = r"fall|falls|fallen|falling|fell|declin\w+|decrease\w*|decreasing\w*|lower|low|weak\w*|slow\w*|soft\w*|subdued|muted|downside|moderat\w+|eased|contract\w+|below|down"

HAWKISH = (
    _near(UP_IS_HAWKISH, UP),
    _near(UP_IS_DOVISH, DOWN),
    r"(policy|further|additional) (firming|tightening)",
    r"restrictive",
    r"price stability",
    r"(remove|removing|removal of|reduce|reducing) (\w+ )?accommodation",
    r"reducing (its|the) (holdings|balance sheet)",
)
DOVISH = (
    _near(UP_IS_HAWKISH, DOWN),
    _near(UP_IS_DOVISH, UP),
    r"accommodative",
    r"(policy|monetary) (easing|accommodation|stimulus)",
    r"(asset|securities) purchases",
    r"support the (economy|recovery|flow of credit)",
    r"maximum employment",
)

PARAGRAPH_BREAK = "\n\n"
# Footnote marks, as in "9:00 a.m.1", "Jane Doe,2", "Operations."3 or "(SOMA).1".
FOOTNOTE_MARK = (
    r"(?<=[a-z][.,;:\"\u201d\u2019)]{0,2}|[A-Z][.,;:\"\u201d\u2019)]{1,2})"
    r"\d{1,2}(?=[\s,.;:]|$)"
)
# Text ends like a sentence. Names, headings and titles do not.
SENTENCE_PARAGRAPH = r"[.!?][\"\u201d\u2019)]?$"
# Footnotes, votes and the press office line.
BOILERPLATE = r"^(?:\d+\. |Voting (?:for|against)|For media inquiries)"
# A paragraph break, or a space after a sentence end before a capital letter,
# except after an initial, "U.S.", a title or a list number such as "ii.".
SENTENCE_BREAK = (
    r"\n\n|(?<=[.!?][\"\u201d\u2019)]?)(?<!\b(?:[A-Z]|[ivx]{1,4}|Mr|Ms|Mrs|Dr)\.)"
    r"\s+(?=[\"\u201c(]?[A-Z])"
)
