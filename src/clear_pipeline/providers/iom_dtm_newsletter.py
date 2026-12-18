import re
from dataclasses import dataclass
from datetime import date, datetime, timedelta
from email import policy
from email.parser import BytesHeaderParser
from typing import Literal

from pydantic import BaseModel, Field

from clear_pipeline.providers import inso
from clear_pipeline.providers.llm import make_llm_provider
from clear_pipeline.providers.prompts.iom_dtm_newsletter import NEWSLETTER_PROMPT_VERSION, NEWSLETTER_SYSTEM_PROMPT

__all__ = [
    "COUNTRY",
    "ID_PREFIX",
    "NEWSLETTER_PROMPT_VERSION",
    "Displacement",
    "Newsletter",
    "NewsletterAnswer",
    "NewsletterError",
    "build_signal_inputs",
    "parse",
    "read_newsletter",
]


ID_PREFIX = "iom_dtm_newsletter:"
COUNTRY = "Sudan"
ARCHIVE_URL = "https://us4.campaign-archive.com/?u={account}&id={campaign}"

_CAMPAIGN = re.compile(r"mailchimp([0-9a-f]+)\.([0-9a-f]+)")
_OLDEST_DISPLACEMENT = timedelta(days=180)
_MONTHS = [
    "january", "february", "march", "april", "may", "june",
    "july", "august", "september", "october", "november", "december",
]
_MONTH = (
    r"(?:january|february|march|april|may|june|july|august|september|october|november|december"
    r"|jan|feb|mar|apr|jun|jul|aug|sept|sep|oct|nov|dec)\.?"
)
_DAY = r"\d{1,2}(?:st|nd|rd|th)?"
_DAY_LIST = rf"{_DAY}(?:\s*(?:,\s*and|,|and|to|-|–)\s*{_DAY})*"
_YEAR = r"(?:,?\s+(\d{4}))?"
_DATES = re.compile(
    rf"(?<![\d,.])\b({_DAY_LIST})\s+({_MONTH})(?![a-z]){_YEAR}|\b({_MONTH})\s+({_DAY_LIST})\b{_YEAR}",
    re.IGNORECASE,
)
_INDIVIDUALS = {
    "individual", "individuals", "people", "person", "persons", "idps", "residents", "civilians",
    "returnees", "refugees", "children", "women",
}
_HOUSEHOLDS = {"household", "households", "family", "families"}
_NUMBER_WORDS = {
    "zero", "one", "two", "three", "four", "five", "six", "seven", "eight", "nine", "ten", "eleven", "twelve",
    "thirteen", "fourteen", "fifteen", "sixteen", "seventeen", "eighteen", "nineteen", "twenty", "thirty", "forty", "fifty", "sixty", "seventy", "eighty", "ninety", "hundred", "hundreds",
    "thousand", "thousands", "million", "millions", "dozen", "dozens", "several", "few",
}
_WORDS_BEFORE_A_NOUN = 4

class NewsletterError(ValueError):
    ...


@dataclass(frozen=True)
class Newsletter:
    campaign_id: str
    url: str
    message_id: str | None
    subject: str
    published_at: str
    text: str


class Displacement(BaseModel):
    start_date: date | None = Field(None, description="First day of the displacement; null if not stated.")
    end_date: date | None = Field(None, description="Last day, when it spans several days; else null.")
    individuals: int | None = Field(None, ge=0, description="People displaced; null if not stated.")
    households: int | None = Field(None, ge=0, description="Households displaced; null if not stated.")
    is_additional: bool = Field(False, description="True when the number comes on top of an earlier one.")
    origin: str = Field(description="The places the people left, copied exactly.")
    destinations: list[str] = Field(default_factory=list, description="The places they went to, copied exactly.")
    causes: list[str] = Field(default_factory=list, description="Each reason they left, copied exactly.")
    source_text: str = Field(description="Every sentence about this displacement, copied exactly and in order.")


class NewsletterAnswer(BaseModel):
    email_type: Literal["EARLY_WARNING", "FOCUSED", "OTHER"]
    displacements: list[Displacement] = Field(default_factory=list)


def parse(raw: bytes) -> Newsletter:
    try:
        email = inso.parse(raw)
    except inso.InsoParseError as e:
        raise NewsletterError(str(e)) from e
    header = str(BytesHeaderParser(policy=policy.default).parsebytes(raw).get("X-Campaign", ""))
    campaign = _CAMPAIGN.fullmatch(header.strip())
    if campaign is None:
        raise NewsletterError(f"X-Campaign header {header!r} holds no Mailchimp campaign id")
    account, campaign_id = campaign.groups()
    return Newsletter(
        campaign_id=campaign_id,
        url=ARCHIVE_URL.format(account=account, campaign=campaign_id),
        message_id=email.message_id,
        subject=email.subject,
        published_at=email.sent_at.isoformat(),
        text=email.text,
    )


def read_newsletter(newsletter: Newsletter) -> NewsletterAnswer:
    subject = newsletter.subject.casefold()
    if "flash alert" not in subject:
        raise NewsletterError("email type OTHER is not handled")
    if "focused" in subject:
        raise NewsletterError("email type FOCUSED is not handled")
    answer = make_llm_provider("extraction").complete_structured(
        system=NEWSLETTER_SYSTEM_PROMPT,
        user=f"<email>\nSubject: {newsletter.subject}\n\n{newsletter.text}\n</email>",
        schema=NewsletterAnswer,
        max_tokens=4096,
        cache_key=NEWSLETTER_PROMPT_VERSION,
    )
    _check_answer(newsletter, answer)
    return answer


def _check_answer(newsletter: Newsletter, answer: NewsletterAnswer) -> None:
    if answer.email_type == "OTHER":
        raise NewsletterError("email type OTHER is not handled")
    if answer.email_type != "EARLY_WARNING":
        raise NewsletterError(f"read as {answer.email_type}, but the subject is {newsletter.subject!r}")
    if len(answer.displacements) != 1:
        raise NewsletterError(f"expected one displacement, got {len(answer.displacements)}")
    _check_displacement(newsletter, answer.displacements[0])


def _check_displacement(newsletter: Newsletter, displacement: Displacement) -> None:
    text = inso.squash(newsletter.text)
    span = inso.squash(displacement.source_text)
    if not span or not _in_order(_sentences(span), text):
        raise NewsletterError("source_text is not verbatim from the email")
    quotes = {"origin": [displacement.origin], "causes": displacement.causes, "destinations": displacement.destinations}
    for name, values in quotes.items():
        for value in values:
            if inso.squash(value) not in span:
                raise NewsletterError(f"{name} {value!r} is not in source_text")
    if not displacement.origin.strip():
        raise NewsletterError("no origin")
    _check_figures(displacement, text)
    _check_dates(displacement, text, datetime.fromisoformat(newsletter.published_at).date())


def _sentences(text: str) -> list[str]:
    return re.split(r"(?<=[.!?])\s+", text)


def _in_order(sentences: list[str], text: str) -> bool:
    start = 0
    for sentence in sentences:
        found = text.find(sentence, start)
        if found < 0:
            return False
        start = found + len(sentence)
    return True


def _stated_figures(text: str, nouns: set[str]) -> list[int | str]:
    words = text.split()
    stated: list[int | str] = []
    for i, word in enumerate(words):
        if _bare(word) not in nouns:
            continue
        for before in reversed(words[max(0, i - _WORDS_BEFORE_A_NOUN):i]):
            bare = _bare(before)
            if before[-1] in ",.;:" or (before[-1] == ")" and not before.startswith("(")) or bare in _INDIVIDUALS | _HOUSEHOLDS or re.fullmatch(_MONTH, bare):
                break
            for part in re.split(r"[-–]", bare):
                if re.fullmatch(r"\d+(?:,\d{3})*", part):
                    stated.append(int(part.replace(",", "")))
                elif part in _NUMBER_WORDS:
                    stated.append(part)
            if before.startswith("("):
                break
    return stated


def _bare(word: str) -> str:
    return word.strip("()[],.;:!?\"'").casefold()


def _check_figures(displacement: Displacement, text: str) -> None:
    if displacement.individuals is None and displacement.households is None:
        raise NewsletterError("no number of people or households")
    for name, figure, nouns in (
        ("individuals", displacement.individuals, _INDIVIDUALS),
        ("households", displacement.households, _HOUSEHOLDS),
    ):
        stated = _stated_figures(text, nouns)
        if stated != ([] if figure is None else [figure]):
            shown = sorted(stated, key=lambda x: (isinstance(x, str), str(x).zfill(12)))
            raise NewsletterError(f"{name} {figure}, but the email states [{', '.join(map(str, shown))}]")


def _stated_dates(text: str) -> set[tuple[int, int, int | None]]:
    current = " ".join(re.split(r"\bprevious", s, maxsplit=1, flags=re.IGNORECASE)[0] for s in _sentences(text))
    stated = set()
    for days_first, month_after, year_a, month_first, days_after, year_b in _DATES.findall(current):
        month = _MONTHS.index(next(m for m in _MONTHS if m.startswith((month_after or month_first).casefold()[:3]))) + 1
        year = int(year_a or year_b) if year_a or year_b else None
        for day in re.findall(r"\d{1,2}", days_first or days_after):
            stated.add((int(day), month, year))
    return stated


def _check_dates(displacement: Displacement, text: str, sent: date) -> None:
    start, end = displacement.start_date, displacement.end_date
    if start is None and end is not None:
        raise NewsletterError(f"end date {end} has no start date")
    if start and end and end < start:
        raise NewsletterError(f"displacement ends ({end}) before it starts ({start})")
    days = [day for day in (start, end) if day]
    for day in days:
        if not sent - _OLDEST_DISPLACEMENT <= day <= sent:
            raise NewsletterError(f"date {day} does not fit an email sent on {sent}")
    stated = _stated_dates(text)
    if not _dates_agree(stated, days):
        shown = sorted(stated, key=str)
        raise NewsletterError(f"dates {start} to {end}, but the email states {shown} (day, month, year)")


def _dates_agree(stated: set[tuple[int, int, int | None]], days: list[date]) -> bool:
    if not days:
        return not stated
    first, last = days[0], days[-1]
    covered = {first + timedelta(days=n) for n in range((last - first).days + 1)}
    matches = {
        mention: {d for d in covered if (d.day, d.month) == mention[:2] and mention[2] in (None, d.year)}
        for mention in stated
    }
    found = set().union(*matches.values()) if matches else set()
    return all(matches.values()) and first in found and last in found


def build_signal_inputs(
    newsletter: Newsletter, answer: NewsletterAnswer, source_id: str, country_id: str,
) -> list[dict]:
    (displacement,) = answer.displacements
    signal: dict = {
        "sourceId": source_id,
        "externalId": f"{ID_PREFIX}{newsletter.campaign_id}:1",
        "publishedAt": newsletter.published_at,
        "url": newsletter.url,
        "title": newsletter.subject,
        "description": inso.squash(displacement.source_text),
        "severity": None,
        "rawData": {
            "campaign_id": newsletter.campaign_id,
            "message_id": newsletter.message_id,
            "subject": newsletter.subject,
            "displacement": displacement.model_dump(mode="json"),
        },
        "countryIds": [country_id],
    }
    if displacement.start_date:
        signal |= {"startDate": displacement.start_date.isoformat(), "startDateAccuracy": "DAY"}
    if displacement.end_date:
        signal |= {"endDate": displacement.end_date.isoformat(), "endDateAccuracy": "DAY"}
    return [signal]
