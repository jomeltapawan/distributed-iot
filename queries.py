import re

SUPPORTED_QUERIES = {
    1: "Whats the average moisture inside our kitchen fridges in the past hours, week and month?",
    2: "Whats the average water consumption per cycle across our smart dishwashers in the past hour, week and month?",
    3: "Which house consumed more electricity in the past 24 hours, and by how much?",
}

REJECTION_MESSAGE = "Sorry, this query cant be processed. Please try one of the supported queries."


def _normalize(text):
    text = re.sub(r"\s+", " ", text.strip().lower())
    return text.rstrip("?").strip()


_LOOKUP = {_normalize(q): qid for qid, q in SUPPORTED_QUERIES.items()}
_LOOKUP[_normalize(SUPPORTED_QUERIES[1].replace("past hours", "past hour"))] = 1


def match_query(text):
    if not isinstance(text, str):
        return None
    return _LOOKUP.get(_normalize(text))
