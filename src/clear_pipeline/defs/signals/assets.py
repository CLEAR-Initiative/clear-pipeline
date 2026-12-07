from clear_pipeline.defs.signals.connectors import CONNECTORS
from clear_pipeline.defs.signals.factory import build_source_assets

_INGEST_DEFS = [d for connector in CONNECTORS for d in build_source_assets(connector)]

for _i, _def in enumerate(_INGEST_DEFS):
    globals()[f"signal_ingest_def_{_i}"] = _def

del _i, _def
