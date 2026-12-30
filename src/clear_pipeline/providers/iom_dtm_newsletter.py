import re
from dataclasses import dataclass
from datetime import date, datetime, timedelta
from email import policy
from email.parser import BytesHeaderParser
from typing import Literal

from pydantic import BaseModel, Field

from clear_pipeline.providers import mailbox_source
from clear_pipeline.providers.mailbox_source import squash
from clear_pipeline.providers.signal import signal_dates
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
_MONTH = (
    r"(?:january|february|march|april|may|june|july|august|september|october|november|december"
    r"|jan|feb|mar|apr|jun|jul|aug|sept|sep|oct|nov|dec)\.?"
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
    source_text: str = Field(description="Every sentence about this displacement, copied exactly and in order.")


class NewsletterAnswer(BaseModel):
    email_type: Literal["EARLY_WARNING", "FOCUSED", "OTHER"]
    displacements: list[Displacement] = Field(default_factory=list)


def parse(raw: bytes) -> Newsletter:
    try:
        email = mailbox_source.parse(raw)
    except mailbox_source.EmailError as e:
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
    return mailbox_source.read_answer(
        newsletter,
        system=NEWSLETTER_SYSTEM_PROMPT,
        schema=NewsletterAnswer,
        max_tokens=4096,
        cache_key=NEWSLETTER_PROMPT_VERSION,
        check=_check_answer,
    )


def _check_answer(newsletter: Newsletter, answer: NewsletterAnswer) -> None:
    if answer.email_type == "OTHER":
        raise NewsletterError("email type OTHER is not handled")
    if answer.email_type != "EARLY_WARNING":
        raise NewsletterError(f"read as {answer.email_type}, but the subject is {newsletter.subject!r}")
    if len(answer.displacements) != 1:
        raise NewsletterError(f"expected one displacement, got {len(answer.displacements)}")
    _check_displacement(newsletter, answer.displacements[0])


def _check_displacement(newsletter: Newsletter, displacement: Displacement) -> None:
    text = squash(newsletter.text)
    span = squash(displacement.source_text)
    if not span or not _in_order(_sentences(span), text):
        raise NewsletterError("source_text is not verbatim from the email")
    _check_figures(displacement, text)
    _check_dates(displacement, datetime.fromisoformat(newsletter.published_at).date())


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


def _stated_figures(text: str, nouns: set[str]) -> list[int | str | tuple[int, int]]:
    words = text.split()
    stated: list[int | str | tuple[int, int]] = []
    for i, word in enumerate(words):
        if _bare(word) not in nouns:
            continue
        for before in reversed(words[max(0, i - _WORDS_BEFORE_A_NOUN):i]):
            bare = _bare(before)
            if before[-1] in ",.;:" or (before[-1] == ")" and not before.startswith("(")) or bare in _INDIVIDUALS | _HOUSEHOLDS or re.fullmatch(_MONTH, bare):
                break
            parts = re.split(r"[-–]", bare)
            values: list[int | str | None] = [
                int(part.replace(",", "")) if re.fullmatch(r"\d+(?:,\d{3})*", part)
                else part if part in _NUMBER_WORDS
                else None
                for part in parts
            ]
            ints = [v for v in values if isinstance(v, int)]
            if len(parts) >= 2 and len(ints) == len(parts):
                stated.append((min(ints), max(ints)))
            else:
                stated.extend(v for v in values if v is not None)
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
        if not _figure_matches(figure, stated):
            shown = sorted(stated, key=lambda x: (isinstance(x, str), str(x[0] if isinstance(x, tuple) else x).zfill(12)))
            parts = (f"{v[0]}–{v[1]}" if isinstance(v, tuple) else str(v) for v in shown)
            raise NewsletterError(f"{name} {figure}, but the email states [{', '.join(parts)}]")


def _figure_matches(figure: int | None, stated: list[int | str | tuple[int, int]]) -> bool:
    if figure is None:
        return not stated
    if len(stated) != 1:
        return False
    only = stated[0]
    if isinstance(only, tuple):
        return only[0] <= figure <= only[1]
    return only == figure


def _check_dates(displacement: Displacement, sent: date) -> None:
    start, end = displacement.start_date, displacement.end_date
    if start is None and end is not None:
        raise NewsletterError(f"end date {end} has no start date")
    if start and end and end < start:
        raise NewsletterError(f"displacement ends ({end}) before it starts ({start})")
    days = [day for day in (start, end) if day]
    for day in days:
        if not sent - _OLDEST_DISPLACEMENT <= day <= sent:
            raise NewsletterError(f"date {day} does not fit an email sent on {sent}")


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
        "description": squash(displacement.source_text),
        "severity": None,
        "rawData": {
            "campaign_id": newsletter.campaign_id,
            "message_id": newsletter.message_id,
            "subject": newsletter.subject,
            "displacement": displacement.model_dump(mode="json"),
        },
        "countryIds": [country_id],
        **signal_dates(displacement.start_date, displacement.end_date),
    }
    return [signal]
