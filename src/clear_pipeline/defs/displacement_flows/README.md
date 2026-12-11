# displacement_flows

`displacement_flows_job` runs the whole group, from the flash alerts and IDMC's IDUs to the push tables:

```mermaid
flowchart TD
    up[("S3 silver/iom_dtm_flash_alerts/<br/>upstream, owned by iom_dtm_flash_alerts_gx: never delete here")]
    ext["iom_dtm_flash_alerts_displacement_flows_extracted<br/>LLM, one answer per flash alert"]
    ok[("S3 extracted/iom_dtm_flash_alerts_displacement_flows/<br/>&lt;logic_version&gt;/&lt;external_id&gt;.json")]
    quar[("S3 quarantine/iom_dtm_flash_alerts_displacement_flows/<br/>&lt;logic_version&gt;/&lt;external_id&gt;.json")]
    src["iom_dtm_flash_alerts_displacement_flows_silver"]
    srcT[("silver.iom_dtm_flash_alerts_displacement_flows")]
    idu[("S3 raw/idmc/<br/>upstream, owned by idmc_gx: never delete here")]
    iduQ[("S3 quarantine/idmc/<br/>upstream, owned by idmc_gx")]
    idmc["idmc_displacement_flows_silver<br/>no LLM, one row per IDU revision"]
    idmcT[("silver.idmc_displacement_flows")]
    sil["displacement_flows_silver"]
    silT[("silver.displacement_flows")]
    gold["displacement_flows_gold"]
    goldT[("gold.displacement_flows")]
    loc["displacement_flow_locations_push"]
    locT[("push.displacement_flow_locations")]
    flows["displacement_flows_push"]
    flowsT[("push.displacement_flows")]

    up --> ext
    ext -->|passes checks| ok
    ext -->|fails checks| quar
    ok --> src --> srcT --> sil --> silT --> gold --> goldT
    idu --> idmc --> idmcT --> sil
    iduQ -.->|revisions to skip| idmc
    goldT --> loc --> locT
    goldT --> flows --> flowsT
    loc -.->|runs first| flows
```

S3 prefixes are relative to the pipeline bucket. Iceberg tables live under `s3://<bucket>/gold-iceberg/<namespace>.db/<table>/`.

Gold holds the latest flows with the evidence behind each figure (`EXTRACTION_FIELDS` in `schemas.py`); push sends clear-api only the flows. The `is_latest` flags (`SELECTION_FIELDS`) stay in silver.

## What survives a rerun

- **Iceberg tables:** every asset rewrites its table in full, so a rerun refreshes all six. A column removed from a schema stays in the table, empty: `ensure_table` never drops a column.
- **LLM answers:** extraction skips a flash alert that already has an answer under the current logic version. The logic version is a hash of the model, prompts, answer schema and `max_tokens`, so changing any of them re-asks every flash alert, in a new folder, with no deletion.
- **Quarantined answers:** retried on every run; the quarantine folder is only a record.
- **Old logic versions:** silver reads every version folder and flags the current one in `uses_latest_extractor`; only current rows can be `is_latest`, the flag gold keeps.
- **IDU revisions:** IDMC silver reads every revision idmc_gx stored, minus the ones it quarantined, and sets `is_latest` by IDMC's rule: each IDU's last stored revision, then `providers/idmc.py` `resolve_group` over its `event_id`, the same function the Signals use (Recommended figures if any, otherwise the latest `created_at` of each place; an IDU without an `event_id` counts on its own). Nothing here deletes a revision.

## Reset recipes

Local runs use MinIO and the `mc` CLI. Dev uses Infomaniak OpenStack Object Storage, bucket `clear-dev-media`, through the `openstack` CLI with your project's RC file sourced.

| Goal | Delete in S3 | Iceberg | Then |
|---|---|---|---|
| Refresh every table from the saved answers | nothing | nothing | run the job |
| Remove a column dropped from a schema | nothing | purge that table | run the job |
| Rebuild every table from scratch | nothing | purge all six | run the job |
| Shrink silver to the current logic version | `extracted/…/<old_version>/` | nothing | run the job |
| Re-ask the LLM with unchanged logic | `extracted/…/<current_version>/` | nothing | run the job (costs one LLM call per flash alert) |
| Clear the quarantine record | `quarantine/iom_dtm_flash_alerts_displacement_flows/` | nothing | nothing |

### Purge Iceberg tables

Purge Iceberg tables with PyIceberg, never by deleting their S3 folder: the catalog would still point at the deleted metadata and every load of the table would fail. `purge_table` drops the table from the catalog and deletes its files.

The block runs locally as written. On dev, swap in the commented `RUN`. Trim the list to purge fewer tables.

```bash
# Local, from the repo root
RUN="uv run python -"
# Dev, on the dev-dagster VM in /srv/app, inside dagster-code, which holds dev's catalog and bucket settings
# RUN="sudo docker compose exec -T dagster-code python -"

$RUN <<'PY'
from clear_pipeline.defs.iceberg_catalog import catalog
for t in ['silver.iom_dtm_flash_alerts_displacement_flows', 'silver.idmc_displacement_flows', 'silver.displacement_flows',
          'gold.displacement_flows', 'push.displacement_flow_locations', 'push.displacement_flows']:
    catalog().purge_table(t)
PY
```

### Local

```bash
# List the logic versions, each with its _logic_version.json manifest
mc ls <alias>/<bucket>/extracted/iom_dtm_flash_alerts_displacement_flows/

# Delete one logic version's answers
mc rm --recursive --force <alias>/<bucket>/extracted/iom_dtm_flash_alerts_displacement_flows/<logic_version>/

# Delete the quarantine record
mc rm --recursive --force <alias>/<bucket>/quarantine/iom_dtm_flash_alerts_displacement_flows/

# Run the job
uv run dg launch --job displacement_flows_job
```

### Dev

Delete S3 objects from your machine. Object Storage has no folders, so list a prefix and delete what it returns:

```bash
# List the logic versions
openstack object list clear-dev-media --prefix extracted/iom_dtm_flash_alerts_displacement_flows/ -f value -c Name \
  | cut -d/ -f3 | sort -u

# Delete one logic version's answers
openstack object list clear-dev-media --prefix extracted/iom_dtm_flash_alerts_displacement_flows/<logic_version>/ \
  -f value -c Name | xargs openstack object delete clear-dev-media

# Delete the quarantine record
openstack object list clear-dev-media --prefix quarantine/iom_dtm_flash_alerts_displacement_flows/ \
  -f value -c Name | xargs openstack object delete clear-dev-media
```

Run the job from the Dagster UI at `https://dev-dagster.clearinitiative.io`: Jobs › `displacement_flows_job` › Materialize all.
