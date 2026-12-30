# SPDX-License-Identifier: Apache-2.0
"""Writes grafana/dashboards/oeme.json, the exchange core's dashboard.

The dashboard is made here rather than edited in Grafana, so that a change to it is a change to
this file, reviewed like any other. Run from anywhere:

    python3 deploy/observability/grafana/make_dashboard.py

Every query selects `instance=~"$instance"`; the variable lists the cores that report
`oeme_core_running`.
"""

import json
import pathlib

DATASOURCE = {"type": "prometheus", "uid": "prometheus"}
SEL = 'instance=~"$instance"'
REFUSED = 'result!~"SUCCESS|ACCEPTED|NEW|VALID_FOR_MATCHING_ENGINE"'

_panels = []
_next_id = [1]
_y = [0]


def _id():
    value = _next_id[0]
    _next_id[0] += 1
    return value


def row(title):
    _panels.append({"type": "row", "title": title, "id": _id(), "collapsed": False,
                    "gridPos": {"h": 1, "w": 24, "x": 0, "y": _y[0]}, "panels": []})
    _y[0] += 1


def _targets(queries):
    return [{"datasource": DATASOURCE, "expr": expr, "legendFormat": legend, "refId": chr(ord("A") + i),
             "range": True, "instant": False}
            for i, (expr, legend) in enumerate(queries)]


def place(panels, height):
    """Lays `panels` side by side on one line of the grid, sharing its 24 columns."""
    x = 0
    width = 24 // len(panels)
    for panel in panels:
        panel["gridPos"] = {"h": height, "w": width, "x": x, "y": _y[0]}
        panel["id"] = _id()
        _panels.append(panel)
        x += width
    _y[0] += height


def stat(title, expr, unit="short", mappings=None, thresholds=None, description=""):
    steps = thresholds or [{"color": "green", "value": None}]
    return {"type": "stat", "title": title, "description": description, "datasource": DATASOURCE,
            "targets": _targets([(expr, "")]),
            "fieldConfig": {"defaults": {"unit": unit, "mappings": mappings or [],
                                         "thresholds": {"mode": "absolute", "steps": steps},
                                         "color": {"mode": "thresholds"}}, "overrides": []},
            "options": {"reduceOptions": {"calcs": ["lastNotNull"], "fields": "", "values": False},
                        "colorMode": "background", "graphMode": "none", "textMode": "auto", "justifyMode": "auto"}}


def series(title, queries, unit="short", description="", stack=False, log=False):
    custom = {"drawStyle": "line", "lineWidth": 1, "fillOpacity": 10 if stack else 0, "showPoints": "never",
              "spanNulls": False, "stacking": {"mode": "normal" if stack else "none", "group": "A"}}
    if log:
        custom["scaleDistribution"] = {"type": "log", "log": 10}
    return {"type": "timeseries", "title": title, "description": description, "datasource": DATASOURCE,
            "targets": _targets(queries),
            "fieldConfig": {"defaults": {"unit": unit, "custom": custom, "color": {"mode": "palette-classic"}},
                            "overrides": []},
            "options": {"legend": {"displayMode": "list", "placement": "bottom", "showLegend": True},
                        "tooltip": {"mode": "multi", "sort": "desc"}}}


def heatmap(title, expr, description=""):
    target = _targets([(expr, "{{le}}")])
    target[0]["format"] = "heatmap"
    return {"type": "heatmap", "title": title, "description": description, "datasource": DATASOURCE,
            "targets": target,
            "options": {"calculate": False, "yAxis": {"unit": "s"}, "cellGap": 1,
                        "color": {"mode": "scheme", "scheme": "Oranges", "steps": 64},
                        "tooltip": {"show": True, "yHistogram": True}, "legend": {"show": False}},
            "fieldConfig": {"defaults": {}, "overrides": []}}


def info_table(title, expr, description=""):
    """The labels of an info metric (always 1), one row a node, without the value and the time."""
    target = _targets([(expr, "")])
    target[0].update({"format": "table", "instant": True, "range": False})
    return {"type": "table", "title": title, "description": description, "datasource": DATASOURCE,
            "targets": target,
            "transformations": [{"id": "organize", "options": {
                "excludeByName": {"Time": True, "Value": True, "__name__": True, "job": True}}}],
            "fieldConfig": {"defaults": {}, "overrides": []},
            "options": {"showHeader": True, "cellHeight": "sm"}}


def quantiles(metric, extra=""):
    labels = SEL + extra
    return [(f"histogram_quantile({q}, sum by (le) (rate({metric}_bucket{{{labels}}}[$__rate_interval])))", name)
            for q, name in (("0.5", "p50"), ("0.99", "p99"), ("0.999", "p99.9"))]


def state(on_text, off_text, on_colour, off_colour):
    return [{"type": "value", "options": {
        "1": {"text": on_text, "color": on_colour, "index": 0},
        "0": {"text": off_text, "color": off_colour, "index": 1}}}]


def build():
    row("Overview")
    place([
        stat("Core", f"max(oeme_core_running{{{SEL}}})", mappings=state("running", "stopped", "green", "red"),
             description="oeme_core_running: whether the core's stages run."),
        stat("Stages", f"max(oeme_core_failed{{{SEL}}})", mappings=state("FAILED", "ok", "red", "green"),
             description="oeme_core_failed: a stage failed and the core answers nothing more."),
        stat("Answers / s", f"sum(rate(oeme_answers_total{{{SEL}}}[$__rate_interval]))", unit="cps"),
        stat("Time in core, p99",
             f"histogram_quantile(0.99, sum by (le) (rate(oeme_answer_latency_seconds_bucket{{{SEL}}}[$__rate_interval])))",
             unit="s", thresholds=[{"color": "green", "value": None}, {"color": "orange", "value": 0.0001},
                                   {"color": "red", "value": 0.001}]),
        stat("Waiting for an answer", f"max(oeme_backlog_commands{{stage=\"results\",{SEL}}})",
             thresholds=[{"color": "green", "value": None}, {"color": "orange", "value": 10000},
                         {"color": "red", "value": 100000}]),
        stat("Standby", f"max(oeme_replication_connected{{{SEL}}})",
             mappings=state("connected", "none", "green", "red"),
             description="Empty for a core that does not replicate."),
    ], 4)

    row("Build and configuration")
    place([
        info_table("Build", f"oeme_build_info{{{SEL}}}",
                   description="oeme_build_info: version, compiler, build type and PGO mode."),
        info_table("Fingerprint of the settings that change answers",
                   f"oeme_config_fingerprint_info{{{SEL}}}",
                   description="A primary and its standby must show the same; "
                               "the alert OemeConfigMismatch says when they do not."),
    ], 5)
    place([
        info_table("Configuration", f"oeme_config_info{{{SEL}}}",
                   description="oeme_config_info: the settings the core was built with."),
    ], 5)

    row("Throughput")
    place([
        series("Answers by command", [(f"sum by (command) (rate(oeme_answers_total{{{SEL}}}[$__rate_interval]))",
                                       "{{command}}")], unit="cps", stack=True),
        series("Refusals by reason",
               [(f"sum by (result) (rate(oeme_answers_total{{{REFUSED},{SEL}}}[$__rate_interval]))", "{{result}}")],
               unit="cps", stack=True, description="Every answer whose result is not a success."),
    ], 8)
    place([
        series("Trades", [(f"sum(rate(oeme_trades_total{{{SEL}}}[$__rate_interval]))", "trades / s"),
                          (f"sum(rate(oeme_traded_size_total{{{SEL}}}[$__rate_interval]))", "lots / s")],
               unit="short"),
        series("Commands claimed", [(f"sum(rate(oeme_sequence{{stage=\"claimed\",{SEL}}}[$__rate_interval]))",
                                     "claimed / s")], unit="cps"),
    ], 8)

    row("Latency")
    place([
        series("Time in the core", quantiles("oeme_answer_latency_seconds"), unit="s", log=True,
               description="From a command's claim to its answer, one command in 2^latency_sample_shift."),
        heatmap("Time in the core, distribution",
                f"sum by (le) (increase(oeme_answer_latency_seconds_bucket{{{SEL}}}[$__rate_interval]))"),
    ], 9)
    place([
        series("Journal sync", quantiles("oeme_journal_sync_duration_seconds"), unit="s", log=True),
        series("Standby acknowledgement", quantiles("oeme_replication_ack_duration_seconds"), unit="s", log=True,
               description="From a frame's send to its acknowledgement, sampled a frame at a time."),
    ], 8)

    row("Pipeline")
    place([
        series("Waiting behind each stage", [(f"max by (stage) (oeme_backlog_commands{{{SEL}}})", "{{stage}}")],
               description="Commands claimed and not yet past the stage."),
        series("Mean batch by stage",
               [(f"sum by (stage, shard) (rate(oeme_stage_commands_total{{{SEL}}}[$__rate_interval]))"
                 f" / sum by (stage, shard) (rate(oeme_stage_batches_total{{{SEL}}}[$__rate_interval]))",
                 "{{stage}} {{shard}}")],
               description="Near one: the stage waits for work. Large: work waits for the stage."),
    ], 8)
    place([
        series("Stage load", [(f"sum by (stage, shard) (rate(oeme_stage_busy_seconds_total{{{SEL}}}[$__rate_interval]))",
                               "{{stage}} {{shard}}")], unit="percentunit",
               description="Time from pickups to releases over time; only with measure_stage_busy (--stage-busy)."),
        series("Groups formed", [(f"sum(rate(oeme_groups_total{{{SEL}}}[$__rate_interval]))", "groups / s")]),
    ], 8)

    row("Replication")
    place([
        series("Standby behind", [(f"max(oeme_replication_lag_commands{{{SEL}}})", "commands")]),
        series("Link traffic", [(f"sum(rate(oeme_replication_frames_total{{{SEL}}}[$__rate_interval]))", "frames / s"),
                                (f"sum(rate(oeme_replication_bytes_total{{{SEL}}}[$__rate_interval]))", "bytes / s")]),
        series("Link events", [(f"sum(increase(oeme_replication_{name}_total{{{SEL}}}[$__rate_interval]))", name)
                               for name in ("degradations", "connections", "broken", "stalls", "resent", "evicted")]),
    ], 8)

    row("Capacity and pauses")
    place([
        series("Resting orders by shard", [(f"sum by (shard) (oeme_resting_orders{{{SEL}}})", "shard {{shard}}")],
               description="As each matching shard read them at the scrape."),
        series("Event nodes", [(f"sum(oeme_event_nodes_allocated{{{SEL}}})", "allocated"),
                               (f"sum(oeme_event_nodes_in_use{{{SEL}}})", "in use outside the rings")],
               description="A rise in allocated is a pool that overflowed its ring and grew."),
        series("Memory and profiles", [(f"max(process_resident_memory_bytes{{{SEL}}})", "resident bytes"),
                                       (f"sum(oeme_profiles{{{SEL}}})", "profiles")]),
    ], 8)
    place([
        series("Host pauses", [(f"sum(rate(oeme_pause_duration_seconds_count{{{SEL}}}[$__rate_interval]))", "pauses / s"),
                               (f"max(oeme_pause_interval_max_seconds{{{SEL}}})", "longest gap, s")],
               description="From the jitter thread (metrics.jitter); none without one."),
        series("Snapshots", [(f"max(oeme_snapshot_age_seconds{{{SEL}}})", "age, s"),
                             (f"max(oeme_snapshot_last_duration_seconds{{{SEL}}})", "last took, s")]),
        stat("Snapshot size", f"max(oeme_snapshot_last_bytes{{{SEL}}})", unit="bytes"),
    ], 8)
    place([
        series("Busiest symbols",
               [(f"topk(8, max by (symbol) (oeme_symbol_commands_per_second{{{SEL}}}))", "symbol {{symbol}}")],
               description="Each matching shard names its 8 busiest symbols at a scrape, "
                           "in commands a second since the scrape before; the 8 busiest of those."),
        series("Busiest symbol by shard",
               [(f"max by (shard) (oeme_symbol_commands_per_second{{{SEL}}})", "shard {{shard}}")],
               description="One symbol far above the rest of its shard is a hot symbol; "
                           "a shard far above the others is a candidate for MOVE_SYMBOL."),
    ], 8)

    row("Gateway and feed")
    place([
        stat("Sessions logged in", f"sum(oeme_gateway_sessions_logged_in{{{SEL}}})",
             description="Out of oeme_gateway_sessions_configured."),
        stat("Connections", f"sum(oeme_gateway_connections{{{SEL}}})"),
        stat("Feed subscribers", f"sum(oeme_feed_subscribers{{{SEL}}})"),
        stat("Unsent to sessions", f"sum(oeme_gateway_send_buffer_bytes{{{SEL}}})", unit="bytes"),
    ], 4)
    place([
        series("Order entry", [(f"sum(rate(oeme_gateway_commands_total{{{SEL}}}[$__rate_interval]))", "commands / s"),
                               (f"sum(rate(oeme_gateway_messages_total{{{SEL}}}[$__rate_interval]))", "messages / s"),
                               (f"sum(rate(oeme_gateway_messages_resent_total{{{SEL}}}[$__rate_interval]))", "sent again / s")],
               unit="cps", description="Commands submitted to the core; numbered messages to sessions."),
        series("The gateway's refusals by reason",
               [(f"sum by (reason) (rate(oeme_gateway_commands_refused_total{{{SEL}}}[$__rate_interval]))", "{{reason}}"),
                (f"sum by (reason) (rate(oeme_gateway_logins_refused_total{{{SEL}}}[$__rate_interval]))", "login {{reason}}")],
               unit="cps", stack=True, description="Answered by the gateway itself, before the core."),
    ], 8)
    place([
        series("Sessions' events", [(f"sum(increase(oeme_gateway_{name}_total{{{SEL}}}[$__rate_interval]))", name)
                                    for name in ("logins", "disconnects", "dropped_slow", "cancels_on_disconnect",
                                                 "resend_requests", "answers_spilled")]),
        series("Feed", [(f"sum(rate(oeme_feed_batches_total{{{SEL}}}[$__rate_interval]))", "batches / s"),
                        (f"sum(rate(oeme_feed_bytes_total{{{SEL}}}[$__rate_interval]))", "bytes / s"),
                        (f"sum(increase(oeme_feed_queue_waits_total{{{SEL}}}[$__rate_interval]))", "results stage waits"),
                        (f"sum(increase(oeme_feed_dropped_slow_total{{{SEL}}}[$__rate_interval]))", "subscribers dropped")],
               description="A wait is the results stage held back by the feed's queue."),
    ], 8)

    row("Host")
    place([
        series("CPU busy by core",
               [('1 - avg by (instance, cpu) (rate(node_cpu_seconds_total{mode="idle"}[$__rate_interval]))',
                 "{{instance}} cpu {{cpu}}")], unit="percentunit",
               description="From a node exporter on the core's host (job node)."),
        series("Context switches and interrupts",
               [("sum by (instance) (rate(node_context_switches_total[$__rate_interval]))", "{{instance}} switches / s"),
                ("sum by (instance) (rate(node_intr_total[$__rate_interval]))", "{{instance}} interrupts / s")]),
    ], 8)

    return {
        "uid": "oeme",
        "title": "Exchange core",
        "description": "What an exchange core says about itself while it runs.",
        "tags": ["oeme"],
        "timezone": "browser",
        "editable": True,
        "graphTooltip": 1,
        "refresh": "5s",
        "schemaVersion": 39,
        "time": {"from": "now-15m", "to": "now"},
        "templating": {"list": [{
            "name": "instance", "label": "Core", "type": "query", "datasource": DATASOURCE,
            "definition": "label_values(oeme_core_running, instance)",
            "query": {"query": "label_values(oeme_core_running, instance)", "refId": "instance"},
            "refresh": 2, "includeAll": True, "multi": True, "allValue": ".*",
            "current": {"selected": True, "text": ["All"], "value": ["$__all"]}, "sort": 1}]},
        "annotations": {"list": []},
        "panels": _panels,
    }


def main():
    out = pathlib.Path(__file__).resolve().parent / "dashboards" / "oeme.json"
    out.write_bytes((json.dumps(build(), indent=2) + "\n").encode("utf-8"))  # "\n" on every system
    print(f"wrote {out}")


if __name__ == "__main__":
    main()
