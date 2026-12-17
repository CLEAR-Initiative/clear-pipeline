import logging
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

logger = logging.getLogger(__name__)

ID_PREFIX = "iom_dtm_newsletter:"
COUNTRY = "Sudan"
ARCHIVE_URL = "https://us4.campaign-archive.com/?u={account}&id={campaign}"

_CAMPAIGN = re.compile(r"mailchimp([0-9a-f]+)\.([0-9a-f]+)")
_NUMBER = re.compile(r"\d+(?:,\d{3})*")
_OLDEST_DISPLACEMENT = timedelta(days=365)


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
    cause: str | None = Field(None, description="Why they left, copied exactly; null if not stated.")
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
        published_at=email.published_at,
        text=email.text,
    )


def read_newsletter(newsletter: Newsletter) -> NewsletterAnswer:
    answer = make_llm_provider("extraction").complete_structured(
        system=NEWSLETTER_SYSTEM_PROMPT,
        user=f"<email>\nSubject: {newsletter.subject}\n\n{newsletter.text}\n</email>",
        schema=NewsletterAnswer,
        max_tokens=4096,
        cache_key=NEWSLETTER_PROMPT_VERSION,
    )
    _check_answer(newsletter, answer)
    return answer


def _squash(text: str) -> str:
    return " ".join(text.split())


def _check_answer(newsletter: Newsletter, answer: NewsletterAnswer) -> None:
    if answer.email_type == "FOCUSED":
        if "focused" not in newsletter.subject.casefold():
            raise NewsletterError(f"read as a Focused Flash Alert, but the subject is {newsletter.subject!r}")
        return
    if answer.email_type != "EARLY_WARNING":
        raise NewsletterError(f"email type {answer.email_type} is not handled")
    if len(answer.displacements) != 1:
        raise NewsletterError(f"expected one displacement, got {len(answer.displacements)}")
    _check_displacement(newsletter, answer.displacements[0])


def _check_displacement(newsletter: Newsletter, displacement: Displacement) -> None:
    span = _squash(displacement.source_text)
    if not span or span not in _squash(newsletter.text):
        raise NewsletterError("source_text is not verbatim from the email")
    quotes = {"origin": [displacement.origin], "cause": [displacement.cause or ""], "destinations": displacement.destinations}
    for name, values in quotes.items():
        for value in values:
            if _squash(value) not in span:
                raise NewsletterError(f"{name} {value!r} is not in source_text")
    if not displacement.origin.strip():
        raise NewsletterError("no origin")
    _check_figures(displacement, span)
    _check_dates(displacement, span, datetime.fromisoformat(newsletter.published_at).date())


def _check_figures(displacement: Displacement, span: str) -> None:
    figures = {"individuals": displacement.individuals, "households": displacement.households}
    stated = {int(number.replace(",", "")) for number in _NUMBER.findall(span)}
    if all(figure is None for figure in figures.values()):
        raise NewsletterError("no number of people or households")
    for name, figure in figures.items():
        if figure is not None and figure not in stated:
            raise NewsletterError(f"{name} {figure} is not in source_text")


def _check_dates(displacement: Displacement, span: str, sent: date) -> None:
    start, end = displacement.start_date, displacement.end_date
    if start is None and end is not None:
        raise NewsletterError(f"end date {end} has no start date")
    if start and end and end < start:
        raise NewsletterError(f"displacement ends ({end}) before it starts ({start})")
    for day in filter(None, (start, end)):
        if not sent - _OLDEST_DISPLACEMENT <= day <= sent:
            raise NewsletterError(f"date {day} does not fit an email sent on {sent}")
        if re.search(rf"(?<!\d)0?{day.day}(?!\d)", span) is None:
            raise NewsletterError(f"date {day} is not in source_text")


def build_signal_inputs(
    newsletter: Newsletter, answer: NewsletterAnswer, source_id: str, country_id: str,
) -> list[dict]:
    if answer.email_type == "FOCUSED":
        logger.info("[iom_dtm_newsletter] %s skipped: Focused Flash Alert", newsletter.campaign_id)
        return []
    (displacement,) = answer.displacements
    signal: dict = {
        "sourceId": source_id,
        "externalId": f"{ID_PREFIX}{newsletter.campaign_id}:1",
        "publishedAt": newsletter.published_at,
        "url": newsletter.url,
        "title": newsletter.subject,
        "description": _squash(displacement.source_text),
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
