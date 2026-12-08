"""The rewrite prompt reads the event's figures from the signals' text: it asks
for casualties, people affected and people displaced, and shows enough of each
signal for a figure late in the text to reach the model."""

from clear_pipeline.providers.prompts import rewrite


def _signal(title="", description=""):
    return {"title": title, "description": description, "source": {"name": "acled"},
            "publishedAt": "2026-09-01T00:00:00Z"}


def test_the_prompt_asks_for_each_figure():
    prompt = rewrite.build_rewrite_prompt("El Fasher", "battles", [_signal("Clash")])
    for field in ('"casualties"', '"population_affected"', '"population_displaced"'):
        assert field in prompt
    assert "never add up counts from different signals" in prompt


def test_a_figure_within_the_limits_reaches_the_prompt():
    description = "x" * (rewrite.SIGNAL_DESCRIPTION_MAX_CHARS - 20) + " 40 killed"
    prompt = rewrite.build_rewrite_prompt("El Fasher", "battles", [_signal("Clash", description)])
    assert "40 killed" in prompt


def test_signal_text_is_cut_at_the_limits():
    title = "t" * (rewrite.SIGNAL_TITLE_MAX_CHARS + 50)
    description = "d" * (rewrite.SIGNAL_DESCRIPTION_MAX_CHARS + 50)
    prompt = rewrite.build_rewrite_prompt("El Fasher", "battles", [_signal(title, description)])
    assert "t" * rewrite.SIGNAL_TITLE_MAX_CHARS in prompt
    assert "t" * (rewrite.SIGNAL_TITLE_MAX_CHARS + 1) not in prompt
    assert "d" * rewrite.SIGNAL_DESCRIPTION_MAX_CHARS in prompt
    assert "d" * (rewrite.SIGNAL_DESCRIPTION_MAX_CHARS + 1) not in prompt
    assert (rewrite.SIGNAL_TITLE_MAX_CHARS, rewrite.SIGNAL_DESCRIPTION_MAX_CHARS) == (500, 2000)
