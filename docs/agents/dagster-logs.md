# Dagster logs from the CLI

`scripts/dagster-logs` reads prod and dev Dagster run logs without opening the
UI, so an incident can be investigated — or handed to a coding agent — by
piping and grepping rather than by copying lines out of a browser.

## What it reads, and why that source

The Dagster webserver's GraphQL API (`runsOrError`, `logsForRun`). That is the
same **event log** the UI's run page renders: structured records the run wrote,
stored in the `dagster` Postgres database on the stateful VM. Every
`[TRANSLATE] …`, `[LLM] …` and `[translate] translated=…` line this repo logs
ends up there.

Two other sources exist and are usually the wrong one:

| Source | When it's right |
|---|---|
| `docker compose logs dagster-code` on the Dagster VM | container-level problems: the code server failing to import, OOM kills. It is *not* the per-run event log, and per-step compute logs live in the `dagster_runs` volume, which is **not backed up** |
| OpenObserve (`observe.clearinitiative.io`) | one time window across every service at once. Needs its own token |

## Setup

Needs `jq` and `curl` (both present on macOS 15+; `brew install jq` otherwise).

Authentication is one line per environment in `~/.netrc`, mode `600`:

```
machine dagster.clearinitiative.io     login <user> password <plaintext>
machine dev-dagster.clearinitiative.io login <user> password <plaintext>
```

The user and password are the `clear-infra/<env>/dagster_ui_basic_auth_cred`
Vaultwarden item — **but the password field in that item is a bcrypt hash, and
the hash will not authenticate.** Caddy stores the hash and compares it against
the plaintext a client sends (`clear-infrastructure/components/app-vm/files/Caddyfile.tftpl`),
so `~/.netrc` needs the plaintext you would type at the browser prompt. If it
isn't saved anywhere, `security find-internet-password -s dagster.clearinitiative.io -w`
reads it back from the macOS Keychain when a browser stored it.

Do not rotate the prod credential just to get CLI access: it is rendered into
the app VM's Caddyfile through cloud-init, so changing it **replaces the prod
app VM** (clear-api, clear-mvp, Caddy) on the next apply.

`curl -n` reads `~/.netrc` itself, so no secret is passed on the command line
or through the environment.

## Usage

```bash
scripts/dagster-logs runs [-e prod|dev] [-j <job>] [-s FAILURE,SUCCESS,…] [-n 20]
scripts/dagster-logs logs <run-id> [-e prod|dev] [-l WARNING] [-g <regex>]
scripts/dagster-logs tail [-e prod|dev] [-j <job>] [-l WARNING] [-g <regex>]
```

| flag | meaning |
|---|---|
| `-e` | environment, `prod` (default) or `dev` |
| `-j` | job name, e.g. `translate_job`, `kb_ingest_job` |
| `-s` | run statuses, comma-separated: `FAILURE`, `SUCCESS`, `STARTED`, `CANCELED`, … |
| `-n` | how many runs to list (default 20) |
| `-l` | minimum log level: `DEBUG` (default), `INFO`, `WARNING`, `ERROR`, `CRITICAL` |
| `-g` | keep only messages matching this regex |
| `-t` | transport, `https` (default) or `ssh` — see below |

`runs` prints `started  duration  status  job  run-id`, tab-separated.
`logs` and `tail` print `time  level  step  message`, oldest first, with
newlines in a message folded to `⏎` so one event stays one line.

### Working an incident

```bash
# what failed recently, and when
scripts/dagster-logs runs -e prod -j translate_job -s FAILURE -n 10

# the warnings and errors of one run, without the per-entity noise
scripts/dagster-logs logs 2ece7e35-f49b-4e61-96c4-6dda820056c5 -e prod -l WARNING

# follow one subsystem through the newest run
scripts/dagster-logs tail -e dev -j translate_job -g 'TRANSLATE|LLM'
```

It pages with the cursor the server returns, so a long run prints whole instead
of stopping at the page size.

## Transports

`https` (default) goes through Caddy and needs the `~/.netrc` line above.

`-t ssh` instead runs `curl` on the app VM, which reaches the Dagster
webserver directly at `10.10.0.30:3000` over `sg-internal`. The webserver has
no authentication of its own, so this path needs **no password** — only an SSH
key listed in `additional_ssh_public_keys` for that environment (see
`clear-infrastructure/docs/ssh-access.md`). It is the better route when the
basic-auth plaintext is unavailable, and it behaves identically in both
environments. The app VM floating IPs are hardcoded in the script; if one is
recreated, update it there.

## Troubleshooting

| symptom | cause |
|---|---|
| `401 from <host> — add a 'machine …' line to ~/.netrc` | no entry for that host, or the bcrypt hash was used instead of the plaintext |
| `GraphQL errors: … RunNotFoundError` | the run id belongs to the other environment |
| empty output from `tail` | the newest run has only just started and hasn't logged yet; `runs` shows its status as `STARTING` |

## See also

- `clear-infrastructure/docs/dagster.md` — the deployment: three containers, the Caddy route, what is and isn't backed up
- `clear-infrastructure/docs/ssh-access.md` — keys, jump hosts and current IPs
