import pandas as pd

_EVENTS_COLUMNS = [
    "eventId", "version", "effectiveFrom", "effectiveTo", "isCurrent", "contentHash",
    "districtKey", "eventType", "glideCode", "title", "description", "severity",
    "casualties", "signalIds", "startedAt", "firstSignalCreatedAt", "lastSignalCreatedAt",
]


def get_events_table(source: str):
    return None


def current_event(table, event_id: str) -> dict | None:
    return None


def current_events_df(table) -> pd.DataFrame:
    return pd.DataFrame(columns=_EVENTS_COLUMNS)


def merge_event(table, event: dict) -> dict:
    return {
        **event, "version": 1, "effectiveFrom": None, "effectiveTo": None,
        "isCurrent": True, "contentHash": None,
    }
