"""Bulk translation of large entities (#1382).

One call used to translate a whole situation analysis into every locale. It ran
12-21 minutes, hit the output-token cap and came back as unparseable JSON, the
6-minute lock expired under it (so 3-4 drains translated the same analysis at
once), and the queue rows were cleared, so the analysis was never translated.

A later incident (clear C-1609) found the one shape that split cannot help: a
single long field in a single locale. Prod cut off an event's `ar` description
while `fr` and `es` translated the identical source, so the cap — sized from
the source text, blind to the target language — was the thing at fault, and it
is now raised before the field is given up on.

Covered here: a cut-off reply is reported as truncation and never parsed; a
large entity is split into per-locale calls sized by `_CALL_BUDGET_CHARS`; a
field that cannot be split is retried at a bigger cap; a
locale is written once, when it is finished, so its queue row is never deleted
while work remains; a failed locale is retried a bounded number of times; the
lock is renewed for as long as the work runs. clear-api / the LLM / Redis are
mocked.
"""

import json
import logging
import threading
import time
from contextlib import contextmanager
from types import SimpleNamespace
from unittest.mock import MagicMock, patch

import pytest

from clear_pipeline.defs.signals import stages
from clear_pipeline.providers import redis_lock as rl
from clear_pipeline.providers import translate as tp
from clear_pipeline.providers.llm import (
    STOP_LENGTH,
    AnthropicProvider,
    EmptyResponseError,
    FallbackProvider,
    OpenAICompatibleProvider,
    UnusableResponseError,
)
from clear_pipeline.providers.translation_hash import HASH_FIELDS, compute_source_hashes

FIELDS = list(HASH_FIELDS["analysis"])
EVENT = {"title": "Flood in Kassala", "description": "The Gash river burst its banks."}
# The C-1609 shape: one field far too long to come back inside a cap sized for
# a Latin-script target, in an entity whose other field is short.
LONG_EVENT = {
    "title": "Flood in Kassala",
    "description": "The Gash river burst its banks overnight. " * 300,
}


def _echo_text(locales, fields, canonical):
    """`_echo` for an entity whose fields are plain strings (an event)."""
    return {loc: {f: f"[{loc}] {canonical[f]}" for f in fields} for loc in locales}


def _analysis(chars_per_field: int = 5_000) -> dict:
    """A prose projection whose 8 components are each ~`chars_per_field` long."""
    return {field: {"text": f"{field} " + "x" * chars_per_field} for field in FIELDS}


def _echo(locales, fields, canonical):
    """A model reply that 'translates' every requested field for every locale."""
    return {loc: {f: {"text": f"[{loc}] {f}"} for f in fields} for loc in locales}


@contextmanager
def _env(*, stored=None, redis=None, locales=("ar", "fr", "es")):
    """Patch everything translate_and_upsert touches except the model call.
    Yields the mocks, plus the lock's call arguments."""
    lock_calls: list[dict] = []

    @contextmanager
    def lock(key, **kwargs):
        lock_calls.append({"key": key, **kwargs})
        yield True

    with (
        patch.object(tp, "redis_lock", lock),
        patch.object(tp, "shared_client", return_value=redis if redis is not None else MagicMock()),
        patch.object(tp, "configured_target_locales", return_value=list(locales)),
        patch.object(tp.clear_api, "get_translations", return_value=stored or []),
        patch.object(tp.clear_api, "upsert_translations") as upsert,
        patch.object(tp.clear_api, "mark_translated") as mark,
        patch.object(tp.clear_api, "enqueue_translation") as enqueue,
    ):
        yield SimpleNamespace(upsert=upsert, mark=mark, enqueue=enqueue, lock_calls=lock_calls)


def _final_rows(upsert) -> dict[str, dict]:
    """The last row written per locale (each write carries the merged row)."""
    rows: dict[str, dict] = {}
    for call in upsert.call_args_list:
        for row in call.args[2]:
            rows[row["locale"]] = row
    return rows


# ── _translate_call: truncation is named, not reported as a parse failure ────

def _llm(reply: str, *, stop=None, output_tokens=None):
    llm = MagicMock()
    llm.complete_text.return_value = reply
    llm.last_stop_reason = stop
    llm.last_usage = None if output_tokens is None else {"input_tokens": 10, "output_tokens": output_tokens}
    llm.model = "qwen/test"
    return llm


def test_cut_off_reply_is_reported_as_truncation_and_not_parsed(caplog):
    # A balanced JSON object is returned on purpose: the stop reason alone must
    # decide, because a cut-off reply can still contain a parseable prefix.
    llm = _llm('{"fr": {"title": "Inondation"}}', stop=STOP_LENGTH, output_tokens=8192)
    with (
        patch.object(tp, "make_llm_provider", return_value=llm),
        caplog.at_level(logging.WARNING, logger=tp.logger.name),
    ):
        out, truncated = tp._translate_call("event", EVENT, ["fr"], ["title"], entity_id="e1")

    assert (out, truncated) == (None, True)
    assert "reply cut off at max_tokens=8192" in caplog.text
    assert "output_tokens=8192" in caplog.text and "model=qwen/test" in caplog.text
    assert "could not parse" not in caplog.text


def test_unparseable_reply_logs_the_stop_reason_and_token_count(caplog):
    llm = _llm("I cannot help with that", stop="stop", output_tokens=7)
    with (
        patch.object(tp, "make_llm_provider", return_value=llm),
        caplog.at_level(logging.WARNING, logger=tp.logger.name),
    ):
        out, truncated = tp._translate_call("event", EVENT, ["fr"], ["title"], entity_id="e1")

    assert (out, truncated) == (None, False)
    assert "could not parse model JSON (1 locales × 1 fields; stop=stop output_tokens=7" in caplog.text


def test_token_cap_is_sized_to_the_payload():
    llm = _llm(json.dumps({"fr": {"title": "x"}}))
    with patch.object(tp, "make_llm_provider", return_value=llm):
        tp._translate_call("event", EVENT, ["fr"], ["title"])
        small = llm.complete_text.call_args.kwargs["max_tokens"]
        tp._translate_call("analysis", _analysis(40_000), ["ar"], FIELDS)
        huge = llm.complete_text.call_args.kwargs["max_tokens"]

    assert small == tp._MIN_CALL_MAX_TOKENS  # a runaway on a short entity stops early
    assert huge == tp._TRANSLATE_MAX_TOKENS  # never above the ceiling


def test_an_explicit_cap_overrides_the_one_sized_from_the_payload():
    """`_retry_at_a_bigger_cap` passes a cap in; nothing else does."""
    llm = _llm(json.dumps({"fr": {"title": "Inondation"}}))
    with patch.object(tp, "make_llm_provider", return_value=llm):
        tp._translate_call("event", EVENT, ["fr"], ["title"], max_tokens=12_345)

    assert llm.complete_text.call_args.kwargs["max_tokens"] == 12_345


def _ladder(payload_chars: int, locale_count: int = 1) -> list[int]:
    """Every cap a cut-off call would be queued again at, in order."""
    caps: list[int] = []
    cap = None
    while (cap := tp._next_cap(payload_chars, locale_count, cap)) is not None:
        caps.append(cap)
    return caps


def test_next_cap_doubles_the_sized_cap_up_to_the_ceiling():
    # A short payload is capped at the floor, so it has two retries in it.
    assert _ladder(10) == [2 * tp._MIN_CALL_MAX_TOKENS, tp._TRANSLATE_MAX_TOKENS]
    # Sized above the floor: doubled, then clamped — never above the ceiling.
    assert _ladder(6_000) == [24_000, tp._TRANSLATE_MAX_TOKENS]
    # Already at the ceiling: no retry, because nothing would come out
    # differently — and the ladder always terminates.
    assert tp._next_cap(40_000, 1, None) is None
    assert tp._next_cap(10, 1, tp._TRANSLATE_MAX_TOKENS) is None
    assert _ladder(1, 8) and all(cap <= tp._TRANSLATE_MAX_TOKENS for cap in _ladder(1, 8))


def test_translate_entity_keeps_its_single_call_contract():
    llm = _llm(json.dumps({"fr": {"title": "Inondation"}, "ar": "not an object"}))
    with patch.object(tp, "make_llm_provider", return_value=llm):
        assert tp.translate_entity("event", EVENT, ["en", "fr", "ar"], ["title"]) == {
            "fr": {"title": "Inondation"},
        }
        assert tp.translate_entity("event", EVENT, ["en"], ["title"]) is None
    assert llm.complete_text.call_count == 1


# ── planning ──────────────────────────────────────────────────────────────────

def test_small_entity_is_one_call_for_every_locale():
    stale = {"ar": ["title", "description"], "fr": ["title"]}
    assert tp._plan_calls(EVENT, stale) == [(["ar", "fr"], ["description", "title"])]


def test_large_entity_is_one_locale_per_call_within_the_budget():
    canonical = _analysis(5_000)
    calls = tp._plan_calls(canonical, {"ar": list(FIELDS), "fr": list(FIELDS)})

    assert {tuple(locales) for locales, _ in calls} == {("ar",), ("fr",)}
    for locale in ("ar", "fr"):
        groups = [fields for locales, fields in calls if locales == [locale]]
        assert sorted(f for group in groups for f in group) == sorted(FIELDS)  # nothing lost
        assert len(groups) > 1
        assert all(tp._payload_chars(canonical, g) <= tp._CALL_BUDGET_CHARS for g in groups)


def test_a_field_over_the_budget_gets_a_call_of_its_own():
    canonical = {"a": "x" * 100, "big": "y" * (tp._CALL_BUDGET_CHARS + 1), "c": "z" * 100}
    assert tp._pack_fields(canonical, ["a", "big", "c"]) == [["a"], ["big"], ["c"]]


def test_split_call_goes_per_locale_then_halves_the_fields():
    assert tp._split_call(["ar", "fr"], ["a", "b"]) == [(["ar"], ["a", "b"]), (["fr"], ["a", "b"])]
    assert tp._split_call(["ar"], ["a", "b", "c"]) == [(["ar"], ["a"]), (["ar"], ["b", "c"])]
    assert tp._split_call(["ar"], ["a"]) == []


# ── translate_and_upsert: small entities are unchanged ───────────────────────

def test_small_entity_one_call_one_write_and_a_renewed_lock():
    call = MagicMock(side_effect=lambda et, canonical, locales, fields, entity_id=None, max_tokens=None: (
        _echo(locales, fields, canonical), False,
    ))
    with _env(locales=("ar", "fr")) as env, patch.object(tp, "_translate_call", call):
        outcome = tp.translate_and_upsert("event", "e1", EVENT)

    assert outcome == tp.TRANSLATED
    assert call.call_count == 1
    hashes = compute_source_hashes("event", EVENT)
    env.upsert.assert_called_once()
    assert {row["locale"]: row["sourceHashes"] for row in env.upsert.call_args.args[2]} == {
        "ar": hashes, "fr": hashes,
    }
    env.enqueue.assert_not_called()
    # The lock must outlast the call: it is renewed while the work runs.
    assert env.lock_calls == [{
        "key": "translate:event:e1", "ttl_seconds": tp._TRANSLATE_LOCK_TTL_SECONDS,
        "wait_seconds": 0, "renew": True,
    }]


# ── translate_and_upsert: large entities ─────────────────────────────────────

def test_large_analysis_is_translated_in_small_calls_and_fully_written():
    canonical = _analysis()
    seen: list[tuple[list[str], list[str]]] = []

    def call(et, canon, locales, fields, entity_id=None, max_tokens=None):
        seen.append((locales, fields))
        return _echo(locales, fields, canon), False

    with _env() as env, patch.object(tp, "_translate_call", side_effect=call):
        outcome = tp.translate_and_upsert("analysis", "a1", canonical)

    assert outcome == tp.TRANSLATED
    assert all(len(locales) == 1 for locales, _ in seen)  # never 3 locales × 8 fields again
    assert all(tp._payload_chars(canonical, fields) <= tp._CALL_BUDGET_CHARS for _, fields in seen)
    # One write per locale, when the locale is finished: clear-api deletes the
    # locale's queue row on every write, so there must be no earlier one.
    # (The locales run at the same time, so the order of the writes varies.)
    assert sorted([row["locale"] for row in c.args[2]] for c in env.upsert.call_args_list) == [
        ["ar"], ["es"], ["fr"],
    ]
    env.mark.assert_not_called()
    rows = _final_rows(env.upsert)
    assert set(rows) == {"ar", "fr", "es"}
    for locale, row in rows.items():
        assert row["sourceHashes"] == compute_source_hashes("analysis", canonical)
        assert row["data"] == {f: {"text": f"[{locale}] {f}"} for f in FIELDS}


def test_cut_off_call_is_split_and_retried_smaller():
    canonical = _analysis()
    seen: list[list[str]] = []

    def call(et, canon, locales, fields, entity_id=None, max_tokens=None):
        seen.append(fields)
        if len(fields) > 1:
            return None, True  # cut off at the token cap
        return _echo(locales, fields, canon), False

    with _env(locales=("ar",)) as env, patch.object(tp, "_translate_call", side_effect=call):
        outcome = tp.translate_and_upsert("analysis", "a1", canonical)

    assert outcome == tp.TRANSLATED
    assert sorted(f for fields in seen if len(fields) == 1 for f in fields) == sorted(FIELDS)
    assert _final_rows(env.upsert)["ar"]["sourceHashes"] == compute_source_hashes("analysis", canonical)


@pytest.mark.parametrize(
    "entity_type, canonical, field, echo",
    [
        pytest.param("event", LONG_EVENT, "description", _echo_text, id="event-description"),
        pytest.param("analysis", _analysis(), "sectors", _echo, id="analysis-sectors"),
    ],
)
def test_a_cut_off_field_that_cannot_be_split_is_retried_at_a_bigger_cap(
    entity_type, canonical, field, echo, fake_redis,
):
    """clear C-1609. The field is alone in its call, so there is nothing left to
    split: the cap is raised instead of the field being given up on. Covered for
    an event field and an analysis field because the code is shared."""
    caps: list[int | None] = []

    def call(et, canon, locales, fields, entity_id=None, max_tokens=None):
        caps.append(max_tokens)
        # Cut off at the cap sized from the source; fine once it is raised.
        if field in fields and max_tokens is None:
            return None, True
        return echo(locales, fields, canon), False

    with (
        _env(redis=fake_redis, locales=("ar",)) as env,
        patch.object(tp, "_translate_call", side_effect=call),
    ):
        outcome = tp.translate_and_upsert(entity_type, "e1", canonical)

    assert outcome == tp.TRANSLATED
    # Exactly one retry, at the first raised cap — not a scattergun.
    first_raised = _ladder(tp._payload_chars(canonical, [field]))[0]
    assert [cap for cap in caps if cap is not None] == [first_raised]
    row = _final_rows(env.upsert)["ar"]
    assert field in row["data"]
    assert row["sourceHashes"] == compute_source_hashes(entity_type, canonical)


def test_unfinished_locale_is_not_written_so_its_queue_row_survives(fake_redis, caplog):
    canonical = _analysis()

    def call(et, canon, locales, fields, entity_id=None, max_tokens=None):
        if locales == ["ar"] and "sectors" in fields:
            return None, False  # malformed JSON for this one call
        return _echo(locales, fields, canon), False

    with (
        _env(redis=fake_redis, locales=("ar", "fr")) as env,
        patch.object(tp, "_translate_call", side_effect=call),
        caplog.at_level(logging.WARNING, logger=tp.logger.name),
    ):
        outcome = tp.translate_and_upsert("analysis", "a1", canonical)

    assert outcome == tp.RETRY
    # fr finished and is written. ar is NOT written: a write would delete its
    # queue row while fields are still untranslated.
    rows = _final_rows(env.upsert)
    assert set(rows) == {"fr"}
    assert rows["fr"]["sourceHashes"] == compute_source_hashes("analysis", canonical)
    # ar still has a queue row (made sure of below), and nothing removed it.
    assert ("analysis", "a1", "ar") in [c.args for c in env.enqueue.call_args_list]
    env.mark.assert_not_called()
    assert fake_redis.store["translate:attempts:analysis:a1"] == 1
    assert "attempt 1 of 3, left queued" in caplog.text
    assert "sectors (no usable reply)" in caplog.text
    assert not [r for r in caplog.records if r.levelno >= logging.ERROR]  # no GlitchTip issue yet


def test_a_locale_left_for_retry_gets_a_queue_row_even_if_it_never_had_one(fake_redis):
    # Only ar was queued (fr's enqueue failed earlier), but both are translated.
    # The reply has ar and no fr: ar is written, fr must end up queued.
    def call(et, canon, locales, fields, entity_id=None, max_tokens=None):
        return {"ar": {f: f"[ar] {f}" for f in fields}}, False

    with _env(redis=fake_redis, locales=("ar", "fr")) as env, patch.object(tp, "_translate_call", side_effect=call):
        outcome = tp.translate_and_upsert("event", "e1", EVENT)

    assert outcome == tp.RETRY
    assert [row["locale"] for row in env.upsert.call_args.args[2]] == ["ar"]
    env.enqueue.assert_called_once_with("event", "e1", "fr")


def test_a_retry_that_cannot_be_queued_is_an_error_not_a_silent_loss(fake_redis):
    # The locale was never queued (its enqueue failed earlier) and clear-api
    # refuses the row now. Reporting RETRY would promise a retry nobody runs.
    with (
        _env(redis=fake_redis, locales=("ar",)) as env,
        patch.object(tp, "_translate_call", return_value=(None, False)),
    ):
        env.enqueue.side_effect = RuntimeError("clear-api request failed after 3 attempts")
        with pytest.raises(RuntimeError):
            tp.translate_and_upsert("event", "e1", EVENT)

    env.upsert.assert_not_called()
    env.mark.assert_not_called()  # a row that does exist is left in place


def test_a_run_that_dies_part_way_leaves_every_unfinished_locale_queued():
    canonical = _analysis()
    events: list[str] = []

    def call(et, canon, locales, fields, entity_id=None, max_tokens=None):
        events.append(f"call {locales[0]}")
        if locales == ["fr"]:
            raise ConnectionError("provider went away")  # transport errors propagate
        return _echo(locales, fields, canon), False

    with _env(locales=("ar", "fr")) as env, patch.object(tp, "_translate_call", side_effect=call):
        env.enqueue.side_effect = lambda et, eid, locale: events.append(f"queue {locale}")
        env.upsert.side_effect = lambda et, eid, rows: events.append(
            "write " + ",".join(row["locale"] for row in rows),
        )
        with pytest.raises(ConnectionError):
            tp.translate_and_upsert("analysis", "a1", canonical)

    # Both locales get a queue row BEFORE any model call: fr may never have
    # been queued (every configured locale is translated, queued or not).
    assert events[:2] == ["queue ar", "queue fr"]
    # fr's error did not stop ar: ar finished and was written. fr was never
    # written, so nothing deleted its queue row and the next drain translates it.
    assert [e for e in events if e.startswith("write")] == ["write ar"]
    assert events.count("call fr") == 1  # fr stopped at its failed call
    env.mark.assert_not_called()


def test_a_small_entity_is_not_queued_up_front():
    # One call: if it fails nothing was written, so the queued rows are still
    # there. No extra clear-api request per event.
    call = MagicMock(side_effect=ConnectionError("provider went away"))
    with _env(locales=("ar", "fr")) as env, patch.object(tp, "_translate_call", call):
        with pytest.raises(ConnectionError):
            tp.translate_and_upsert("event", "e1", EVENT)
    env.enqueue.assert_not_called()
    env.upsert.assert_not_called()


# ── locales of a large entity are translated at the same time ────────────────

def test_locales_of_a_large_entity_run_at_the_same_time_each_in_order():
    # One after another, three locales took ~33 minutes on dev and the run was
    # killed at its 30-minute limit.
    canonical = _analysis()
    together = threading.Barrier(3, timeout=5)  # breaks unless 3 calls overlap
    order: dict[str, list[list[str]]] = {"ar": [], "fr": [], "es": []}

    def call(et, canon, locales, fields, entity_id=None, max_tokens=None):
        (locale,) = locales
        if not order[locale]:
            together.wait()  # every locale's FIRST call is in flight at once
        order[locale].append(fields)
        return _echo(locales, fields, canon), False

    with _env() as env, patch.object(tp, "_translate_call", side_effect=call):
        outcome = tp.translate_and_upsert("analysis", "a1", canonical)

    assert outcome == tp.TRANSLATED
    expected = tp._pack_fields(canonical, sorted(FIELDS))
    assert order == {"ar": expected, "fr": expected, "es": expected}  # in order within a locale
    rows = _final_rows(env.upsert)
    assert {loc: row["sourceHashes"] for loc, row in rows.items()} == dict.fromkeys(
        ("ar", "fr", "es"), compute_source_hashes("analysis", canonical),
    )


def test_a_small_entity_stays_one_call_on_the_calling_thread():
    threads: list[str] = []

    def call(et, canon, locales, fields, entity_id=None, max_tokens=None):
        threads.append(threading.current_thread().name)
        return _echo(locales, fields, canon), False

    with _env(locales=("ar", "fr", "es")), patch.object(tp, "_translate_call", side_effect=call):
        assert tp.translate_and_upsert("event", "e1", EVENT) == tp.TRANSLATED
    assert threads == [threading.current_thread().name]


def test_two_locales_failing_at_once_count_as_one_attempt(fake_redis):
    canonical = _analysis()
    with (
        _env(redis=fake_redis, locales=("ar", "fr", "es")) as env,
        patch.object(tp, "_translate_call", return_value=(None, False)),
    ):
        outcome = tp.translate_and_upsert("analysis", "a1", canonical)

    assert outcome == tp.RETRY
    assert fake_redis.store["translate:attempts:analysis:a1"] == 1  # per entity, not per locale
    env.upsert.assert_not_called()


class _RunStopped(BaseException):
    """Stands in for Dagster interrupting the run (its time limit, a deploy)."""


def test_a_stopped_run_ends_after_the_calls_in_flight_and_writes_nothing_unfinished():
    canonical = _analysis()
    in_flight = threading.Barrier(3, timeout=5)
    all_in_flight = threading.Event()
    release = threading.Event()
    calls: list[str] = []

    def call(et, canon, locales, fields, entity_id=None, max_tokens=None):
        calls.append(locales[0])
        in_flight.wait()  # returns once all three locales are inside a call
        all_in_flight.set()
        release.wait(timeout=5)  # the call is still running when the run is stopped
        return _echo(locales, fields, canon), False

    def stopped(futures):
        # Stop the run only once every worker is inside its first call. Stopped
        # earlier, a worker that had not started yet would skip its call.
        assert all_in_flight.wait(timeout=5)
        threading.Timer(0.2, release.set).start()  # the calls in flight return a moment later
        raise _RunStopped

    with (
        _env() as env,
        patch.object(tp, "_translate_call", side_effect=call),
        patch.object(tp, "wait", side_effect=stopped),
    ):
        with pytest.raises(_RunStopped):
            tp.translate_and_upsert("analysis", "a1", canonical)

    assert sorted(calls) == ["ar", "es", "fr"]  # no worker started another call
    env.upsert.assert_not_called()  # no locale was finished, so none was written
    env.mark.assert_not_called()  # and every one is still queued


def test_a_stopped_run_does_not_climb_the_ladder():
    """A retry at a bigger cap is queued, not made on the spot, so `run`'s stop
    check sits in front of it (Greptile P1 on #235). Torn down mid-ladder, a
    worker ends after the call it is in rather than paying for the rest of the
    ladder while the entity lock is held — and the locale is left unwritten, so
    its queue row survives for the next drain."""
    # One field, sized under the ceiling, so a retry IS available: what stops
    # the second call is the cancellation, not the ladder running out.
    canonical = {"sectors": {"text": "x" * 6_000}}
    assert _ladder(tp._payload_chars(canonical, ["sectors"]))  # a retry was on offer
    in_flight = threading.Barrier(3, timeout=5)
    all_in_flight = threading.Event()
    release = threading.Event()
    caps: list[int | None] = []

    def call(et, canon, locales, fields, entity_id=None, max_tokens=None):
        caps.append(max_tokens)
        in_flight.wait()  # returns once all three locales are inside a call
        all_in_flight.set()
        release.wait(timeout=5)
        return None, True  # cut off, and already one locale × one field

    def stopped(futures):
        assert all_in_flight.wait(timeout=5)
        threading.Timer(0.2, release.set).start()
        raise _RunStopped

    with (
        _env() as env,
        patch.object(tp, "_translate_call", side_effect=call),
        patch.object(tp, "wait", side_effect=stopped),
    ):
        with pytest.raises(_RunStopped):
            tp.translate_and_upsert("analysis", "a1", canonical)

    # One call per locale, each at the cap sized from the payload: no worker
    # made the retry it had already queued.
    assert caps == [None, None, None]
    env.upsert.assert_not_called()  # nothing finished, so nothing written
    env.mark.assert_not_called()  # and no locale was dropped from the queue


def test_each_locale_logs_when_it_is_done(caplog):
    canonical = _analysis()
    call = MagicMock(side_effect=lambda et, canon, locales, fields, entity_id=None, max_tokens=None: (
        _echo(locales, fields, canon), False,
    ))
    with (
        _env(locales=("ar", "fr")),
        patch.object(tp, "_translate_call", call),
        caplog.at_level(logging.INFO, logger=tp.logger.name),
    ):
        tp.translate_and_upsert("analysis", "a1", canonical)

    per_locale = len(tp._pack_fields(canonical, sorted(FIELDS)))
    for locale in ("ar", "fr"):
        assert f"analysis a1: {locale} translated after {per_locale} call(s)" in caplog.text
    assert f"wrote 2 locale(s) in {2 * per_locale} call(s)" in caplog.text


def test_next_attempt_translates_only_what_is_still_stale():
    canonical = _analysis()
    fresh = compute_source_hashes("analysis", canonical)
    done = [f for f in FIELDS if f != "sectors"]
    stored = [{
        "locale": "ar",
        "data": {f: {"text": f"[ar] {f}"} for f in done},
        "sourceHashes": {f: fresh[f] for f in done},
    }]
    call = MagicMock(side_effect=lambda et, canon, locales, fields, entity_id=None, max_tokens=None: (
        _echo(locales, fields, canon), False,
    ))
    with _env(stored=stored, locales=("ar",)) as env, patch.object(tp, "_translate_call", call):
        outcome = tp.translate_and_upsert("analysis", "a1", canonical)

    assert outcome == tp.TRANSLATED
    assert [c.args[3] for c in call.call_args_list] == [["sectors"]]
    row = _final_rows(env.upsert)["ar"]
    assert row["sourceHashes"] == fresh
    assert set(row["data"]) == set(FIELDS)  # earlier translations kept


def test_gives_up_after_the_attempt_limit_and_keeps_what_translated(fake_redis, caplog):
    canonical = _analysis()
    fake_redis.store["translate:attempts:analysis:a1"] = tp._MAX_ATTEMPTS - 1

    def call(et, canon, locales, fields, entity_id=None, max_tokens=None):
        if "sectors" in fields:
            return None, False  # malformed again on the last attempt
        return _echo(locales, fields, canon), False

    with (
        _env(redis=fake_redis, locales=("ar",)) as env,
        patch.object(tp, "_translate_call", side_effect=call),
        caplog.at_level(logging.WARNING, logger=tp.logger.name),
    ):
        outcome = tp.translate_and_upsert("analysis", "a1", canonical)

    assert outcome == tp.UNPARSEABLE
    # What translated is written now; the failed call's fields carry no hash,
    # so they are translated when the entity is next enqueued.
    row = _final_rows(env.upsert)["ar"]
    fresh = compute_source_hashes("analysis", canonical)
    assert "sectors" not in row["sourceHashes"] and set(row["sourceHashes"]) < set(fresh)
    # Dropped, cannot re-bill: the row made sure of before the first call is
    # removed by the write, and cleared again explicitly.
    env.mark.assert_called_once_with("analysis", "a1", "ar")
    assert "translate:attempts:analysis:a1" not in fake_redis.store  # a re-enqueue starts fresh
    errors = [r.getMessage() for r in caplog.records if r.levelno >= logging.ERROR]
    assert len(errors) == 1
    assert "gave up" in errors[0] and "sectors (no usable reply)" in errors[0]
    assert "attempt 3 of 3" in errors[0]


def test_a_reply_cut_off_at_every_cap_is_given_up_on_and_named(fake_redis, caplog):
    """Was `..._for_one_field_is_given_up_at_once_and_named`: a field cut off
    on its own used to be dropped immediately, on the reasoning that another
    attempt would be cut off again. That holds only for another attempt at the
    SAME cap — C-1609 was a cap too small for Arabic, not a payload too long —
    so the ladder is climbed first. Giving up is still the end of it: at the
    ceiling there is nothing left to change, and a later drain would be cut off
    identically, so this is not counted as a retryable attempt."""
    canonical = _analysis()
    caps: list[int | None] = []

    def call(et, canon, locales, fields, entity_id=None, max_tokens=None):
        caps.append(max_tokens)
        if "sectors" in fields:
            return None, True  # cut off at every cap, alone in the call
        return _echo(locales, fields, canon), False

    with (
        _env(redis=fake_redis, locales=("ar",)) as env,
        patch.object(tp, "_translate_call", side_effect=call) as model,
        caplog.at_level(logging.WARNING, logger=tp.logger.name),
    ):
        outcome = tp.translate_and_upsert("analysis", "a1", canonical)

    assert outcome == tp.UNPARSEABLE  # no later drain: it would be cut off again
    assert ["sectors"] in [c.args[3] for c in model.call_args_list]  # split down to one field first
    # Every cap up to the ceiling was tried before giving up, and no more.
    assert [cap for cap in caps if cap is not None] == _ladder(
        tp._payload_chars(canonical, ["sectors"]),
    )
    row = _final_rows(env.upsert)["ar"]
    assert set(row["sourceHashes"]) == set(FIELDS) - {"sectors"}  # the rest is kept
    env.mark.assert_called_once_with("analysis", "a1", "ar")
    assert fake_redis.store == {}  # not counted as a retryable attempt
    errors = [r.getMessage() for r in caplog.records if r.levelno >= logging.ERROR]
    # The error names truncation; it is not reported as a JSON parse failure.
    assert len(errors) == 1 and "sectors (reply cut off at the token cap)" in errors[0]
    assert "could not parse" not in errors[0]


def test_nothing_translated_and_attempts_used_up_clears_the_queue(fake_redis):
    fake_redis.store["translate:attempts:event:e1"] = tp._MAX_ATTEMPTS - 1
    with (
        _env(redis=fake_redis, locales=("ar",)) as env,
        patch.object(tp, "_translate_call", return_value=(None, False)),
    ):
        outcome = tp.translate_and_upsert("event", "e1", EVENT)

    assert outcome == tp.UNPARSEABLE
    env.upsert.assert_not_called()  # nothing to write
    env.mark.assert_called_once_with("event", "e1", "ar")


def test_success_clears_the_attempt_counter(fake_redis):
    fake_redis.store["translate:attempts:event:e1"] = 2
    call = MagicMock(side_effect=lambda et, canon, locales, fields, entity_id=None, max_tokens=None: (
        _echo(locales, fields, canon), False,
    ))
    with _env(redis=fake_redis, locales=("ar",)), patch.object(tp, "_translate_call", call):
        assert tp.translate_and_upsert("event", "e1", EVENT) == tp.TRANSLATED
    assert "translate:attempts:event:e1" not in fake_redis.store


def test_redis_down_means_give_up_not_an_unbounded_retry_loop():
    broken = MagicMock()
    broken.incr.side_effect = ConnectionError("redis down")
    with (
        _env(redis=broken, locales=("ar",)) as env,
        patch.object(tp, "_translate_call", return_value=(None, False)),
    ):
        outcome = tp.translate_and_upsert("event", "e1", EVENT)

    assert outcome == tp.UNPARSEABLE
    env.mark.assert_called_once_with("event", "e1", "ar")


def test_a_field_the_model_left_out_is_not_marked_current(fake_redis):
    def call(et, canon, locales, fields, entity_id=None, max_tokens=None):
        return {"ar": {"title": "فيضان"}}, False  # description missing

    with _env(redis=fake_redis, locales=("ar",)) as env, patch.object(tp, "_translate_call", side_effect=call):
        assert tp.translate_and_upsert("event", "e1", EVENT) == tp.RETRY
        env.upsert.assert_not_called()  # incomplete: left queued, not written

        fake_redis.store["translate:attempts:event:e1"] = tp._MAX_ATTEMPTS - 1
        assert tp.translate_and_upsert("event", "e1", EVENT) == tp.UNPARSEABLE

    row = _final_rows(env.upsert)["ar"]
    assert row["data"] == {"title": "فيضان"}
    assert set(row["sourceHashes"]) == {"title"}  # description stays stale


def test_fields_with_no_text_are_recorded_without_a_model_call():
    canonical = {"title": "Flood in Kassala", "summary": None, "scenarios": [], "needs": {"wash": ""}}
    call = MagicMock(side_effect=lambda et, canon, locales, fields, entity_id=None, max_tokens=None: (
        {loc: {f: f"[{loc}] {f}" for f in fields} for loc in locales}, False,
    ))
    with _env(locales=("ar",)) as env, patch.object(tp, "_translate_call", call):
        outcome = tp.translate_and_upsert("crisis", "c1", canonical)

    assert outcome == tp.TRANSLATED
    assert [c.args[3] for c in call.call_args_list] == [["title"]]  # only the field with text
    env.upsert.assert_called_once()
    row = env.upsert.call_args.args[2][0]
    # null, not the empty canonical value: clear-api shows canonical for a null overlay.
    assert row["data"] == {"title": "[ar] title", "summary": None, "scenarios": None, "needs": None}
    assert row["sourceHashes"] == compute_source_hashes("crisis", canonical)


def test_entity_with_no_text_at_all_is_written_without_any_call():
    canonical = {field: {} for field in FIELDS}
    call = MagicMock()
    with _env(locales=("ar", "fr")) as env, patch.object(tp, "_translate_call", call):
        outcome = tp.translate_and_upsert("analysis", "a1", canonical)

    assert outcome == tp.TRANSLATED
    call.assert_not_called()
    env.upsert.assert_called_once()
    assert [row["locale"] for row in env.upsert.call_args.args[2]] == ["ar", "fr"]
    assert all(row["data"] == dict.fromkeys(FIELDS) for row in env.upsert.call_args.args[2])
    env.enqueue.assert_not_called()


# ── stage: RETRY leaves the rows queued ──────────────────────────────────────

def test_stage_counts_a_retry_as_requeued_and_invokes_it_once_per_run():
    calls = {"n": 0}

    def fake_tu(entity_type, entity_id, canonical, requested_locales=None):
        calls["n"] += 1
        return tp.RETRY

    row = {"entityType": "analysis", "entityId": "a1", "locale": "ar"}
    with (
        patch.object(stages, "pending_translations",
                     side_effect=lambda first, entity_type=None: [] if entity_type else [row]),
        patch.dict(stages._CANONICAL_FETCH, {"analysis": lambda aid: _analysis(10)}),
        patch.object(stages, "translate_and_upsert", side_effect=fake_tu),
    ):
        result = stages._drain_translations(MagicMock())

    assert calls["n"] == 1  # the still-queued row is not re-invoked in the same run
    assert result.metadata["requeued"] == 1
    assert result.metadata["cleared"] == 0 and result.metadata["translated"] == 0


# ── redis_lock(renew=True) ────────────────────────────────────────────────────

class _LockRedis:
    """Just enough Redis for redis_lock — SET NX EX plus the two Lua scripts —
    with keys that really expire, so a lock that is not renewed is lost."""

    def __init__(self):
        self.token = None
        self.expires_at = 0.0
        self.extends = 0

    def _current(self):
        if self.token is not None and time.monotonic() >= self.expires_at:
            self.token = None
        return self.token

    def set(self, key, token, nx=False, ex=None):
        if self._current() is not None:
            return False
        self.token, self.expires_at = token, time.monotonic() + ex
        return True

    def eval(self, script, numkeys, key, token, *args):
        if self._current() != token:
            return 0
        if script == rl._EXTEND_SCRIPT:
            self.expires_at = time.monotonic() + float(args[0])
            self.extends += 1
        else:
            self.token = None
        return 1


_TTL = 0.6  # seconds; the renewer ticks every _TTL / 3 (wide margin for a slow CI runner)


def _held_by_a_peer(client) -> bool:
    """True when a second holder cannot take the lock right now."""
    with rl.redis_lock("k", ttl_seconds=_TTL, wait_seconds=0) as acquired:
        return not acquired


def test_renewed_lock_stays_held_past_its_ttl_and_is_released_after():
    client = _LockRedis()
    with patch.object(rl, "_client", return_value=client):
        with rl.redis_lock("k", ttl_seconds=_TTL, wait_seconds=0, renew=True) as acquired:
            assert acquired
            deadline = time.monotonic() + 3 * _TTL  # well past the original expiry
            while time.monotonic() < deadline:
                assert _held_by_a_peer(client)  # a second drain cannot take it
                time.sleep(_TTL / 6)
        assert client.extends >= 3
        assert not _held_by_a_peer(client)  # released on exit, not left to expire


def test_without_renewal_the_lock_expires_under_long_work():
    # The bug: a 6-minute lock under a 12-21 minute call.
    client = _LockRedis()
    with patch.object(rl, "_client", return_value=client):
        with rl.redis_lock("k", ttl_seconds=_TTL, wait_seconds=0) as acquired:
            assert acquired
            time.sleep(2 * _TTL)
            assert not _held_by_a_peer(client)  # a second drain takes the same entity
    assert client.extends == 0


def test_renewal_stops_once_the_lock_is_lost(caplog):
    client = _LockRedis()
    with patch.object(rl, "_client", return_value=client), caplog.at_level(logging.WARNING, logger=rl.logger.name):
        with rl.redis_lock("k", ttl_seconds=_TTL, wait_seconds=0, renew=True):
            client.token = "taken-by-a-peer"  # e.g. Redis lost the key and a peer set it
            client.expires_at = time.monotonic() + 60
            deadline = time.monotonic() + 2
            while "Lost k" not in caplog.text and time.monotonic() < deadline:
                time.sleep(0.01)
            extends_when_lost = client.extends
            time.sleep(_TTL)
    assert "Lost k" in caplog.text
    assert client.extends == extends_when_lost  # never extends a peer's lock
    assert client.token == "taken-by-a-peer"  # and never releases it


def test_no_renewer_thread_by_default_or_when_not_acquired():
    client = _LockRedis()
    with patch.object(rl, "_client", return_value=client), patch.object(rl.threading, "Thread") as thread:
        with rl.redis_lock("k", ttl_seconds=_TTL, wait_seconds=0) as acquired:
            assert acquired
        client.token, client.expires_at = "held-by-a-peer", time.monotonic() + 60
        with rl.redis_lock("k", ttl_seconds=_TTL, wait_seconds=0, renew=True) as acquired:
            assert not acquired
    thread.assert_not_called()


# ── an unusable reply is a provider failure, so the fallback serves it ───────
#
# clear C-1635. Prod returned FOUR output tokens and a natural stop where a
# translation should have been (`stop=stop output_tokens=4`), on the same model
# that translated the other four groups of the same analysis in the same run.
# Four tokens is not empty, so `complete_text` handed it back as a success: the
# FallbackProvider never saw it, deepseek was never asked, and the drain spent
# three attempts and ~15 calls before dropping two components.

# A reply that is non-empty and holds no JSON object. The first is the prod
# shape (short prose); the second is JSON that was never finished, which the
# brace matcher cannot recover either.
NO_JSON = ("No translation needed.", '{"es": {')


def _openai(content: str, *, stop: str = "stop") -> OpenAICompatibleProvider:
    p = OpenAICompatibleProvider(role="translate", model="m", base_url="http://x", api_key="k")
    p._client = MagicMock()
    p._client.chat.completions.create.return_value = SimpleNamespace(
        choices=[SimpleNamespace(message=SimpleNamespace(content=content), finish_reason=stop)],
        usage=SimpleNamespace(prompt_tokens=40, completion_tokens=4),
    )
    return p


def _anthropic(content: str, *, stop: str = "end_turn") -> AnthropicProvider:
    p = AnthropicProvider(role="translate", model="claude-haiku-4-5", api_key="k")
    p._client = MagicMock()
    p._client.messages.create.return_value = SimpleNamespace(
        content=[SimpleNamespace(type="text", text=content)],
        usage=SimpleNamespace(input_tokens=40, output_tokens=4),
        stop_reason=stop,
    )
    return p


# A reply cut off mid-JSON — unparseable, but because it was TRUNCATED. The
# caller has its own recovery for that (split the call, raise the cap: clear
# #1609), so the JSON guard must not turn it into a dropped field.
CUT_OFF_JSON = '{"es": {"title": "Ho'
# `length` is the OpenAI finish_reason, `max_tokens` the Anthropic stop_reason;
# both normalise to STOP_LENGTH.
CUT_OFF = [
    pytest.param(_openai, "length", id="openai_compat"),
    pytest.param(_anthropic, "max_tokens", id="anthropic"),
]


@pytest.mark.parametrize("build", [_openai, _anthropic], ids=["openai_compat", "anthropic"])
@pytest.mark.parametrize("content", NO_JSON, ids=["prose", "unfinished_json"])
def test_a_reply_holding_no_json_raises_only_when_json_was_asked_for(build, content):
    assert build(content).complete_text(system="s", user="u") == content  # free-text: untouched
    with pytest.raises(UnusableResponseError):
        build(content).complete_text(system="s", user="u", expects_json=True)


USABLE = [
    ('{"es": {"title": "Hola"}}', '{"es": {"title": "Hola"}}'),
    # A fence is unwrapped by the provider before the caller (or this check)
    # ever sees it, so what comes back is the bare body.
    ('```json\n{"es": {"title": "Hola"}}\n```', '{"es": {"title": "Hola"}}'),
    # Recovered from a preamble by the brace matcher, and returned verbatim —
    # `_parse_json` does the extraction again on the caller's side.
    ('Here you go:\n{"es": {"title": "Hola"}}\nthanks', 'Here you go:\n{"es": {"title": "Hola"}}\nthanks'),
]


@pytest.mark.parametrize("build", [_openai, _anthropic], ids=["openai_compat", "anthropic"])
@pytest.mark.parametrize(("content", "expected"), USABLE, ids=["bare", "fenced", "wrapped_in_prose"])
def test_a_usable_reply_is_returned_when_json_is_asked_for(build, content, expected):
    # Exactly what `_parse_json` would accept — the provider applies the same
    # test, so it never rejects a body the caller could have used.
    assert build(content).complete_text(system="s", user="u", expects_json=True) == expected


@pytest.mark.parametrize("build", [_openai, _anthropic], ids=["openai_compat", "anthropic"])
@pytest.mark.parametrize("expects_json", [True, False], ids=["json", "free_text"])
def test_a_blank_reply_is_an_empty_response_error_whatever_was_asked_for(build, expects_json):
    """A whitespace-only body used to come back as a successful "   ": the reply
    is trimmed before the emptiness check, so it now reads as empty — which is
    what the check always said it was. Not an `UnusableResponseError`: there is
    no content to judge, and the fallback already handles an empty reply."""
    with pytest.raises(EmptyResponseError):
        build("  \n\t ").complete_text(system="s", user="u", expects_json=expects_json)


@pytest.mark.parametrize("build", [_openai, _anthropic], ids=["openai_compat", "anthropic"])
def test_the_reply_is_trimmed_as_the_contract_says(build):
    # `complete_text` promises "the raw text response (stripped)", but
    # `_strip_code_fence` only stripped the fenced branch — so an unfenced body
    # came back with its whitespace on, and enrich.py strips again at the call
    # site to compensate.
    assert build("  spacious  ").complete_text(system="s", user="u") == "spacious"


def test_the_fallback_serves_a_primary_whose_reply_held_no_json():
    """The point of the whole change: this call used to be served as a success."""
    primary = _openai("No translation needed.")
    fallback = _anthropic('{"es": {"title": "Hola"}}')
    fb = FallbackProvider(primary, fallback)

    assert fb.complete_text(system="s", user="u", expects_json=True) == '{"es": {"title": "Hola"}}'
    assert fb.model == fallback.model  # provenance names who actually answered
    # ... and without `expects_json` the junk is still a success, so no other
    # role's behaviour changed.
    assert FallbackProvider(_openai("prose"), fallback).complete_text(system="s", user="u") == "prose"


def test_the_translator_asks_for_json():
    """Without this the rest of C-1635 is inert, so pin it."""
    llm = _llm(json.dumps({"fr": {"title": "Inondation"}}))
    with patch.object(tp, "make_llm_provider", return_value=llm):
        tp._translate_call("event", EVENT, ["fr"], ["title"], entity_id="e1")
        assert llm.complete_text.call_args.kwargs["expects_json"] is True

        tp.translate_ground_message({"text": "مرحبا", "language": "ar"}, ["en"], entity_id="g1")
    assert llm.complete_text.call_args.kwargs["expects_json"] is True


def test_no_json_from_the_model_or_its_fallback_is_reported_not_raised(caplog):
    """When the fallback ALSO returns junk the error reaches the caller. It must
    read as an unusable reply — retried by a later drain, bounded by
    `_MAX_ATTEMPTS` — not escape and fail the entity's whole stage."""
    llm = MagicMock()
    llm.complete_text.side_effect = UnusableResponseError("no JSON object in the 4-character …")
    llm.last_stop_reason, llm.last_usage, llm.model = "stop", {"output_tokens": 4}, "qwen/test"
    with (
        patch.object(tp, "make_llm_provider", return_value=llm),
        caplog.at_level(logging.WARNING, logger=tp.logger.name),
    ):
        out, truncated = tp._translate_call("event", EVENT, ["fr"], ["title"], entity_id="e1")

    assert (out, truncated) == (None, False)  # == _NO_USABLE_REPLY, so it is retried
    assert "no JSON from the model or its fallback" in caplog.text
    assert "output_tokens=4" in caplog.text and "model=qwen/test" in caplog.text


def test_the_hotline_path_reports_no_json_from_the_fallback_too(caplog):
    llm = MagicMock()
    llm.complete_text.side_effect = UnusableResponseError("no JSON object in the 4-character …")
    with (
        patch.object(tp, "make_llm_provider", return_value=llm),
        caplog.at_level(logging.ERROR, logger=tp.logger.name),
    ):
        assert tp.translate_ground_message({"text": "مرحبا", "language": "ar"}, ["en"]) is None
    assert "no JSON from the model or its fallback" in caplog.text


# ── a cut-off reply is NOT an unusable one ───────────────────────────────────
#
# Greptile P1 on #237, and it was right: with a REAL provider, a reply cut off
# mid-JSON is unparseable, so the new guard raised before `_translate_call`
# could read STOP_LENGTH. That returned `(None, False)` instead of
# `(None, True)`, `_split_call` and `_next_cap` never ran, and yesterday's
# #1609 fix was silently reverted. The truncation tests above patch
# `make_llm_provider` with a MagicMock, so they never executed the guard —
# every test here uses a real provider instead.

@pytest.mark.parametrize(("build", "stop"), CUT_OFF)
def test_a_cut_off_reply_is_returned_so_the_caller_can_recover(build, stop):
    provider = build(CUT_OFF_JSON, stop=stop)

    # No raise: the body holds no parseable JSON, but the stop reason says why.
    assert provider.complete_text(system="s", user="u", expects_json=True) == CUT_OFF_JSON
    assert provider.last_stop_reason == STOP_LENGTH


def test_the_fallback_is_not_paid_for_a_cut_off_reply():
    # It would be given the same max_tokens and cut off in the same place.
    primary = _openai(CUT_OFF_JSON, stop="length")
    fallback = _anthropic('{"es": {"title": "Hola"}}')
    fb = FallbackProvider(primary, fallback)

    assert fb.complete_text(system="s", user="u", expects_json=True) == CUT_OFF_JSON
    fallback._client.messages.create.assert_not_called()
    assert fb.model == primary.model


def test_truncation_reaches_the_translator_through_a_real_provider(caplog):
    """The integration the mocked truncation tests cannot cover: a real provider
    with a cut-off body must still reach `run()` as `_CUT_OFF`, or the #1609
    ladder is unreachable."""
    provider = _openai(CUT_OFF_JSON, stop="length")
    with (
        patch.object(tp, "make_llm_provider", return_value=provider),
        caplog.at_level(logging.WARNING, logger=tp.logger.name),
    ):
        out, truncated = tp._translate_call("event", EVENT, ["fr"], ["title"], entity_id="e1")

    assert (out, truncated) == (None, True)  # == _CUT_OFF: split, or raise the cap
    assert "reply cut off at max_tokens" in caplog.text
    assert "no JSON from the model or its fallback" not in caplog.text


# ── providers record why the reply stopped ───────────────────────────────────

@pytest.mark.parametrize(("finish_reason", "expected"), [
    ("length", STOP_LENGTH), ("stop", "stop"), (None, None),
])
def test_openai_compatible_records_the_stop_reason(finish_reason, expected):
    p = OpenAICompatibleProvider(role="translate", model="m", base_url="http://x", api_key="k")
    p._client = MagicMock()
    p._client.chat.completions.create.return_value = SimpleNamespace(
        choices=[SimpleNamespace(message=SimpleNamespace(content="hi"), finish_reason=finish_reason)],
        usage=SimpleNamespace(prompt_tokens=4, completion_tokens=2),
    )
    assert p.last_stop_reason is None
    assert p.complete_text(system="s", user="u") == "hi"  # recorded, never raised
    assert p.last_stop_reason == expected


def test_anthropic_max_tokens_is_normalised_to_stop_length():
    p = AnthropicProvider(role="translate", model="claude-haiku-4-5", api_key="k")
    p._client = MagicMock()
    p._client.messages.create.return_value = SimpleNamespace(
        content=[SimpleNamespace(type="text", text="hello")],
        usage=SimpleNamespace(input_tokens=5, output_tokens=2),
        stop_reason="max_tokens",
    )
    assert p.complete_text(system="s", user="u") == "hello"
    assert p.last_stop_reason == STOP_LENGTH


def test_fallback_reports_the_stop_reason_of_the_provider_that_served():
    import openai

    primary = MagicMock(model="primary", provider_name="p", role="translate", last_stop_reason="stop")
    primary.complete_text.side_effect = openai.APIConnectionError(request=MagicMock())
    fallback = MagicMock(model="fallback", provider_name="f", role="translate", last_stop_reason=STOP_LENGTH)
    fallback.complete_text.return_value = "cut off"
    p = FallbackProvider(primary, fallback)

    assert p.last_stop_reason == "stop"  # nothing served yet: the primary's
    assert p.complete_text(system="s", user="u") == "cut off"
    assert p.last_stop_reason == STOP_LENGTH
