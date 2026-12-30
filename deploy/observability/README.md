# Observability: Prometheus and Grafana

This folder is the deployment of the core's observability: Prometheus scrapes each core's metrics
endpoint and evaluates the alert rules, Alertmanager routes the alerts, and Grafana shows the
dashboard **Exchange core**.

| File | What it is |
|---|---|
| `docker-compose.yml` | Prometheus, Alertmanager, Grafana, and a node exporter (profile `host`); images pinned by tag and digest |
| `prometheus/prometheus.yml` | what is scraped, every 5 s |
| `prometheus/targets/oeme.yml` | the cores: `host:port` of each one's `MetricsServer`; read again every 30 s |
| `prometheus/targets/node.yml` | node exporters on the cores' hosts |
| `prometheus/rules/oeme.yml` | recording rules for the dashboard, and the alerts; each alert's annotation `runbook` names the runbook section that handles it |
| `prometheus/alertmanager.yml` | where alerts go: a template to fill with the venue's receivers |
| `prometheus/tests/oeme.test.yml` | unit tests of a few alerts, for `promtool test rules` (`check.sh`, and `ci.sh`'s `observability` step where promtool is on PATH) |
| `grafana/provisioning/` | the data source and the dashboard folder, provisioned at start |
| `grafana/make_dashboard.py` | makes `grafana/dashboards/oeme.json`; change the dashboard here, not in Grafana |
| `up.sh`, `down.sh`, `check.sh` | bring it up after a check, take it down, check without bringing it up; `check.sh` also runs the rules' unit tests and `tools/ci/metric_names.py`, which finds every metric name the rules and the dashboard use among those the node's sources emit |

## Before the first start

Grafana's admin password has no default, and the stack does not start without one. Set it in the
environment, or write it into a file `.env` in this folder, which `docker compose` reads and git
ignores:

```sh
umask 077
printf 'GRAFANA_ADMIN_PASSWORD=%s\n' "$(openssl rand -base64 24)" > deploy/observability/.env
```

Grafana reads it only when it first creates its database (the volume `grafana-data`): to change it
later, run `docker compose exec grafana grafana cli admin reset-admin-password NEW` in this folder,
or start over with `./down.sh --volumes`. Anonymous access, sign-up and new organisations are off.

Every port is published on 127.0.0.1 only. Prometheus and Alertmanager have no authentication, and
anyone who reaches them can read every metric and silence alerts. From another machine, use an SSH
tunnel:

```sh
ssh -L 3000:127.0.0.1:3000 -L 9090:127.0.0.1:9090 HOST
```

To expose a service deliberately, replace its `127.0.0.1` in `docker-compose.yml` with the address
to listen on, and put authentication and TLS in front of it. Prometheus runs without
`--web.enable-lifecycle`, so its HTTP API cannot stop it or reload it; after a change to its
configuration, `docker compose kill -s SIGHUP prometheus` reads it again (`prometheus/targets/` is
read again every 30 s without that).

## Watching a benchmark

The benchmark serves the running core's metrics with `--metrics-port`; `--duration` makes a run long
enough to watch. Metrics listen on loopback unless `metrics.address` says otherwise; in the
development container, listen on every address there and publish the port with `DEV_PUBLISH`:

```sh
./deploy/observability/up.sh
DEV_PUBLISH=9464:9464 ./dev.sh build/gcc-release/bench/oeme_bench \
    --venue --rate 1000000 --duration 600 --metrics-port 9464 --set metrics.address=0.0.0.0 \
    --stage-busy
```

Then open Grafana at http://127.0.0.1:3000 (user `admin`, the password you set) and the dashboard
**Exchange core**. Prometheus is at http://127.0.0.1:9090: `/targets` says whether the core is
reached, `/alerts` what fires. The default target, `host.docker.internal:9464`, is the Docker host: a core on another
machine goes in `prometheus/targets/oeme.yml` by its address.

`--stage-busy` makes each stage time its work, which the panel *Stage load* needs; it costs two
reads of the time-stamp counter a batch. `--latency-sample S` records one command in 2^S
(default 6); 0 records every command.

## Watching a core in production

The process that embeds the core serves `primary_metrics(core)` (and a standby
`standby_metrics(standby)`) with a `MetricsServer`:

```cpp
oeme::core::MetricsServer metrics{9464,
    [&] { return oeme::core::primary_metrics(core); },
    [&] { return core.running() && !core.failed(); }};
```

`GET /metrics` is the exposition, `GET /healthz` 200 while the core is well and 503 when not. Run a
node exporter on the same host (port 9100) and list both in `prometheus/targets/`. The examples'
replication port is 9500, not the node exporter's 9100: a standby binds it only when promoted, and
another program on that port would make the promotion fail; `oeme-node FILE --host-check` fails
on a port the node will bind that another program holds. The node exporter's view of the isolated
cores -- context switches, interrupts -- is often where a tail latency comes from.

## The alerts

| Alert | When |
|---|---|
| `OemeTargetDown` | the endpoint does not answer for 30 s |
| `OemeCoreFailed` | a stage failed; the core answers nothing more |
| `OemeStageStalled` | commands wait and the results stage has not moved for 30 s |
| `OemeBacklogHigh` | more than 100 000 commands wait for an answer for a minute |
| `OemeAnswerLatencyHigh` | the time in the core's p99 is over 1 ms for 2 minutes |
| `OemeRejectionsHigh` | more than half the answers are refusals for 2 minutes |
| `OemeJournalSyncSlow` | a journal sync's p99 is over 10 ms for 5 minutes |
| `OemeReplicationDegraded` | the primary answers without its standby |
| `OemeReplicationDisconnected` | no standby for 30 s |
| `OemeReplicationLagHigh` | the standby is more than 100 000 commands behind for a minute |
| `OemeStandbyStateMismatch` | a standby's state hash disagreed with the primary's |
| `OemeClockSkew` | a standby's clock is more than 100 ms off its primary's for 5 minutes |
| `OemeFailover` | the epoch changed |
| `OemeConfigMismatch` | nodes of one line report different fingerprints of the settings that change answers |
| `OemeEventPoolGrew` | a matching shard's event pool overflowed its ring and allocated more |
| `OemeSnapshotFailed` | a snapshot failed in the last hour |
| `OemeSnapshotOld` | the last whole snapshot is more than 3 hours old |
| `OemeHostPauses` | the jitter thread's longest gap of an interval is over 100 us for a minute |
| `OemeGatewayLoginsRefused` | more than 10 logins refused in 5 minutes: a wrong key, an unknown or a disabled session |
| `OemeGatewaySlowClientsDropped` | a session was dropped for not reading its answers |
| `OemeGatewayCancelsUnsent` | a cancel of the gateway's own (on disconnect, or of an absent session) never reached the core |
| `OemeGatewayAnswersSpilled` | the gateway's answer queue overflowed its ring for 5 minutes: its thread falls behind |
| `OemeGatewayAnswersBehind` | more than `gateway.answer_spill_limit` answers waited behind the gateway's answer ring, and it refused orders for it |
| `OemeFeedHoldsBackAnswers` | the results stage waited for the feed's queue |
| `OemeFeedSubscribersDropped` | a feed subscriber was dropped for not reading |
| `OemeJournalDiskLow`, `OemeJournalDiskFull` | less than 15 % (5 %) of the journal directory's disk is free |
| `OemeArchiveFailing` | `journal.archive_command` kept failing for 10 minutes |
| `OemeArchiveBehind` | a closed journal file has waited more than 30 minutes to be archived |
| `OemeDescriptorsNearLimit` | more than 80 % of the process's descriptor limit is open |
| `OemeMemoryGrowing` | resident memory has grown by more than a tenth a day for six hours |
| `OemeBalanceBroken` | a currency's parts do not sum to 0 |
| `OemeBalanceReportOld` | the last balance report is three of its intervals old, and at least 10 minutes |
| `OemeAdminMoneyAction` | an operator's request on the admin socket moved money (info: each is told, so that a second person sees it) |
| `OemeInsuranceFundNegative` | the futures insurance fund is below zero |
| `OemeFuturesCandidatesStuck` | positions have stayed below maintenance for 5 minutes |
| `OemeFuturesDeskBlind` | the futures desk got no risk report from the core |
| `OemeReplicaDisconnected` | no asynchronous replica has followed the journal for 5 minutes |
| `OemeReplicaLagHigh` | the asynchronous replica is more than 1 000 000 answered commands behind for 5 minutes |
| `OemeWitnessesDisagree` | a line's witnesses have named different epochs for 10 minutes |

The budgets are examples: set them for the venue. Each alert's annotation `runbook` names the
section of the operator's runbook that handles it (`standby-lost`, `journal-disk-full`, ...), for a
receiver's template to turn into a link to the venue's own runbooks. Where alerts go is the
operator's: fill `prometheus/alertmanager.yml` with the venue's receivers; until then this
deployment evaluates them and shows them at `/alerts`.
