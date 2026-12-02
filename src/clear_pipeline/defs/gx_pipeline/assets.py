from clear_pipeline.defs.gx_pipeline.factory import build_gx_source_assets
from clear_pipeline.defs.gx_pipeline.sources import GX_SOURCES

_GX_DEFS = [d for source in GX_SOURCES for d in build_gx_source_assets(source)]

for _i, _def in enumerate(_GX_DEFS):
    globals()[f"gx_pipeline_def_{_i}"] = _def

del _i, _def
