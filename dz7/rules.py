import re
import unicodedata
from html.parser import HTMLParser


class PlainText(HTMLParser):
    def __init__(self):
        super().__init__(convert_charrefs=True)
        self.parts = []

    def handle_data(self, data):
        self.parts.append(data)

    def handle_starttag(self, tag, attrs):
        if tag in {"p", "li", "br", "div", "ul", "ol"}:
            self.parts.append(" ")

    def handle_endtag(self, tag):
        if tag in {"p", "li", "div"}:
            self.parts.append(" ")


def normalize(text):
    parser = PlainText()
    parser.feed(text)
    parser.close()
    plain = unicodedata.normalize("NFKC", "".join(parser.parts))
    return " ".join(plain.casefold().replace("ё", "е").split())


GRADE = {
    "lead": re.compile(r"\b(?:lead|team[ -]?lead|tech[ -]?lead|тим[ -]?лид\w*|тех[ -]?лид\w*|лид(?:а|ом|у)?|"
                       r"ведущ(?:ий|его|ему|им|ая|ей)|руководител\w* +команд\w*)\b"),
    "senior": re.compile(r"\b(?:senior|sr\.?|с[еь]+ньор\w*|сениор\w*|синьор\w*|старш(?:ий|его|ему|им|ая|ей))\b"),
    "middle": re.compile(r"\b(?:middle|mid(?:[ -]level)?|мидл\w*|миддл\w*|средн(?:ий|его|ему|им) +уров\w*)\b"),
    "junior": re.compile(r"\b(?:junior|jr\.?|джун\w*|джуниор\w*|младш(?:ий|его|ему|им|ая|ей)|"
                         r"начинающ(?:ий|его|ему|им|ая|ей)|стаж[её]р\w*)\b"),
}

REMOTE = (
    r"(?:удаленн(?:о|к\w*|ый формат|ая работа|ой работ\w*|ый режим|ый график)|удаленк\w*|"
    r"дистанционн(?:о|ая работ\w*|ый формат|ый режим)|"
    r"remote(?: work(?:ing)?)?|work from home|работ(?:а|ать) из дома)"
)
HYBRID = r"(?:гибрид(?:н\w*)?|hybrid(?: work(?:ing)?)?)"
OFFICE = r"(?:офис\w*|on[ -]site|in[ -]office)"

NEGATED_MODE = re.compile(
    rf"\b(?:(?:не|без|no|not) (?:только )?(?:{REMOTE}|{HYBRID})|"
    rf"(?:{REMOTE}|{HYBRID}) (?:не (?:предусмотрен\w*|доступ\w*|возмож\w*|рассматрива\w*)|"
    r"недоступ\w*|невозмож\w*|исключен\w*)|без возможности работать удаленно)\b"
)
OFFICE_SCHEDULE = re.compile(
    rf"\b(?:работ\w* (?:только )?(?:в|из) {OFFICE}|(?:в|из) {OFFICE} (?:компании|полный день)|"
    rf"(?:формат|режим|график)(?: работы)?\s*[:\-]?\s*(?:в )?{OFFICE}|"
    rf"{OFFICE} (?:или гибрид|5/2)|офисн\w+ (?:формат|график|работ\w*)|"
    rf"только (?:в )?{OFFICE}|on[ -]site|in[ -]office)\b"
)
OFFICE_LABEL = re.compile(r"\b(?:у нас |наш |комфортн\w+ |современн\w+ )?офис (?:в|на|рядом|находится)\b")
MIXED_SCHEDULE = re.compile(
    r"\b\d+\s*(?:дня|дней|день)\s+(?:в\s+офисе|из\s+офиса)\b.{0,55}\b(?:из дома|дома|удаленно|удаленк\w*)\b"
    r"|\b(?:офис\s*\+\s*удален\w*|удален\w*\s*\+\s*офис)\b"
)


def detect_grade(title, description):
    for text in (title, description):
        matches = [(match.start(), grade) for grade, pattern in GRADE.items()
                   if (match := pattern.search(text))]
        if matches:
            return min(matches)[1]
    return "unknown"


def detect_work_format(text):
    eligible = NEGATED_MODE.sub(" ", text)
    if re.search(rf"\b{HYBRID}\b", eligible) or MIXED_SCHEDULE.search(eligible):
        return "гибрид"
    if re.search(rf"\b{REMOTE}\b", eligible):
        return "удалённо"
    if OFFICE_SCHEDULE.search(eligible) or OFFICE_LABEL.search(eligible) or eligible.strip() == "офис":
        return "офис"
    return "не указано"


def classify(name, description):
    title = normalize(name)
    body = normalize(description)
    return detect_grade(title, body), detect_work_format(f"{title} {body}")
