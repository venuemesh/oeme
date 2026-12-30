#!/usr/bin/env python3
# SPDX-License-Identifier: Apache-2.0
"""The scenario console's tests. In the development container, from the repository root:

    ./dev.sh python3 -m unittest discover -s tools/console -p 'test_*.py'

The host is a fake: no unit is started and no program run. With OEME_BENCH set to a built
oeme_bench, the settings and the check use the real one.
"""

import http.client
import json
import os
import shutil
import sys
import tempfile
import threading
import tomllib
import unittest
from pathlib import Path

HERE = Path(__file__).resolve().parent
REPO = HERE.parent.parent
sys.path.insert(0, str(HERE))

import console  # noqa: E402

SETTINGS = {
    "settings": [
        {"path": "run.rate", "table": "bench", "class": "restart", "kind": "integer", "min": 0,
         "max": 1000000000, "takes": "0 to 1000000000", "default": "1000000", "description": "rate"},
    ],
    "timeline": [], "criteria": [], "measures": [],
}


class FakeHost:
    """Records what the console asks; units are active until stopped."""

    def __init__(self, root):
        self.root = Path(root)
        self.calls = []
        self.active_units = set()
        self.printed = None  # what --print-config prints; the scenario itself when None
        self.print_error = None

    def run(self, argv, env=None, timeout=60):
        self.calls.append((list(argv), dict(env or {})))
        program = Path(argv[0]).name
        if program == "oeme_bench" and "--settings-json" in argv:
            bench = os.environ.get("OEME_BENCH")
            if bench:
                return console.Host().run([bench, "--settings-json"])
            return 0, json.dumps(SETTINGS), ""
        if program == "oeme_bench" and "--print-config" in argv:
            if self.print_error:
                return 2, "", self.print_error
            text = Path(argv[argv.index("--scenario") + 1]).read_text()
            return 0, self.printed if self.printed is not None else text, ""
        if program == "soak.sh" and argv[1] == "start":
            folder = Path(env["SOAK_ROOT"]) / argv[2]
            folder.mkdir()
            self.active_units.add(f"oeme-soak@{argv[2]}")
            return 0, "started", ""
        return 0, "", ""

    def active(self, unit):
        return unit in self.active_units

    def stop(self, unit):
        self.calls.append((["systemctl", "stop", unit], {}))
        self.active_units.discard(unit)
        return 0, "", ""

    def start_transient(self, unit, workdir, script, cpus):
        self.calls.append((["systemd-run", unit, str(workdir), str(script), cpus], {}))
        self.active_units.add(unit)
        return 0, "", ""


def make_console(tmp, **config_over):
    tree = Path(tmp) / "tree"
    shutil.copytree(REPO / "bench" / "scenarios", tree / "bench" / "scenarios")
    config = console.load_config(None)
    config["console"].update({"root": str(Path(tmp) / "root"), "tree": str(tree), "bin": str(Path(tmp) / "bin"),
                              "listen": "127.0.0.1"})
    config["hosts"].update({"h1": "u@192.0.2.1", "h2": "u@192.0.2.2", "d1": "198.51.100.1",
                            "d2": "198.51.100.2", "w1": "192.0.2.1", "w2": "192.0.2.2"})
    config["prometheus"]["targets"] = str(Path(tmp) / "targets" / "oeme-console.yml")
    config["grafana"]["url"] = "http://192.0.2.1:3000"
    for section, values in config_over.items():
        config[section].update(values)
    host = FakeHost(tmp)
    return console.Console(config, host), host


class Literals(unittest.TestCase):
    def test_values_are_written_as_toml_reads_them(self):
        for value in [True, False, 0, -7, 1000000, 1.5, 3.0, 1e-07, 2.5e10, "W3", 'a "quoted" \\ word',
                      "é", [8, 9, 10], []]:
            self.assertEqual(console.parse_literal(console.literal(value)), value, value)
        self.assertEqual(console.literal(3.0), "3.0")
        self.assertEqual(console.literal(1e16), "1e+16")

    def test_a_literal_is_one_value_and_nothing_else(self):
        for bad in ["1\n[x]", "1\nw = 2", "", "[1, ", "\"open", "1 2", "1\r\n[x]"]:
            with self.assertRaises(ValueError, msg=bad):
                console.parse_literal(bad)
        self.assertEqual(console.parse_literal("1 # a note"), 1)

    def test_cpus_take_ranges(self):
        self.assertEqual(console.cpus_literal("8-11,7"), "[8, 9, 10, 11, 7]")
        self.assertEqual(console.cpus_literal("[1, 2]"), "[1, 2]")
        self.assertEqual(console.cpus_literal(""), "[]")


class Scenarios(unittest.TestCase):
    def test_every_scenario_of_the_library_is_written_back_the_same(self):
        files = sorted((REPO / "bench" / "scenarios").glob("*.toml"))
        self.assertGreater(len(files), 15)
        for path in files:
            text = path.read_text()
            model = console.model_of(text)
            again = console.write_scenario(model, console.header_of(text))
            self.assertEqual(tomllib.loads(again), tomllib.loads(text), path.name)
            self.assertTrue(again.startswith(console.header_of(text)), path.name)

    def test_a_model_with_a_bad_name_or_value_is_refused(self):
        good = {"sections": {"run": {"rate": "1000"}}, "timeline": [], "criteria": []}
        console.check_model(good)
        for bad in [
            {"sections": {"run]\n[x": {"rate": "1"}}},
            {"sections": {"run": {"rate = 1\n[x]\ny": "1"}}},
            {"sections": {"run": {"rate": "1\n[evil]"}}},
            {"sections": {"criteria": {"measure": '"x"'}}},
            {"sections": {"run": "rate"}},
            {"sections": {}, "criteria": [{"measure": "nonsense words"}]},
            {"sections": {}, "criteria": "x"},
            {"sections": {}, "timeline": [{"at = 1\n[x]\ny": "1"}]},
        ]:
            with self.assertRaises(ValueError, msg=bad):
                console.write_scenario(bad)

    def test_differences_name_each_change(self):
        a = {"sections": {"run": {"rate": "1000", "duration": "60"}}, "criteria": [], "timeline": []}
        b = {"sections": {"run": {"rate": "500", "messages": "10"}}, "criteria": [{"measure": '"x"'}],
             "timeline": []}
        self.assertEqual(console.differences(a, b), [
            "run.duration: 60 -> (default)", "run.messages: (default) -> 10", "run.rate: 1000 -> 500",
            "[[criteria]] changed"])

    def test_the_catalogue_and_a_saved_variant(self):
        with tempfile.TemporaryDirectory() as tmp:
            c, _ = make_console(tmp)
            listed = {s["id"]: s for s in c.scenarios()}
            self.assertIn("repo:steady", listed)
            self.assertEqual(listed["repo:d-day"]["runner"], "oeme_load")
            self.assertTrue(listed["repo:soak-t1"]["tape"])
            model = c.scenario("repo:steady")["model"]
            model["sections"]["run"]["rate"] = "500000"
            self.assertEqual(c.save("repo:steady", model, "steady-half"), {"id": "mine:steady-half"})
            saved = c.scenario("mine:steady-half")
            self.assertEqual(saved["model"]["sections"]["run"]["rate"], "500000")
            self.assertIn("run.rate: 1000000 -> 500000", saved["text"])
            with self.assertRaises(ValueError):
                c.save("repo:steady", model, "../escape")
            with self.assertRaises(ValueError):
                c.delete("repo:steady")
            c.delete("mine:steady-half")
            with self.assertRaises(ValueError):
                c.scenario("mine:steady-half")
            for bad in ["repo:../../etc/passwd", "elsewhere:steady", "repo:"]:
                with self.assertRaises(ValueError):
                    c.scenario(bad)


class Drives(unittest.TestCase):
    """The drive limits: a run of a day writes nothing to the drive."""

    def estimate(self, sid, **sections):
        with tempfile.TemporaryDirectory() as tmp:
            c, _ = make_console(tmp)
            model = c.scenario(sid)["model"]
            for path, lit in sections.items():
                section, key = path.split("__")
                model["sections"].setdefault(section, {})[key] = lit
            return c.estimate(model)

    def test_a_day_without_the_journal_writes_nothing(self):
        e = self.estimate("repo:soak-t1")
        self.assertFalse(e["journaled"])
        self.assertEqual(e["written_gb"], 0)
        self.assertIsNone(e["refused"])

    def test_a_journaled_day_is_refused(self):
        e = self.estimate("repo:soak-t3")
        self.assertTrue(e["journaled"])
        self.assertIn("a run of a day writes nothing to the drive", e["refused"])

    def test_d_day_runs_an_hour_and_a_half_not_a_day(self):
        e = self.estimate("repo:d-day")
        self.assertTrue(e["journaled"])
        self.assertTrue(e["replicated"])
        self.assertEqual(e["hosts"], 2)
        self.assertIsNone(e["refused"])
        self.assertAlmostEqual(e["written_gb"], 300000 * 5400 * 140 / 1e9, delta=0.1)
        self.assertIsNotNone(self.estimate("repo:d-day", run__duration="86400")["refused"])
        # The nodes oeme-load drives keep their journal whatever the scenario's [journal] says.
        self.assertTrue(self.estimate("repo:d-day", journal__enabled="false")["journaled"])

    def test_t2_journals_into_a_store_that_drops_it(self):
        e = self.estimate("repo:soak-t2")
        self.assertFalse(e["journaled"])
        self.assertIsNone(e["refused"])
        self.assertTrue(self.estimate("repo:soak-t2", journal__dir='"/data"')["journaled"])

    def test_an_unpaced_run_is_counted_at_the_journal_s_rate(self):
        e = self.estimate("repo:journal", run__duration="600", run__rate="0")
        self.assertTrue(e["unpaced"])
        self.assertAlmostEqual(e["written_gb"], 5e6 * 600 * 140 / 1e9, delta=0.1)

    def test_too_much_written_is_refused_however_short(self):
        e = self.estimate("repo:journal", run__duration="3600", run__rate="10000000")
        self.assertIn("GB", e["refused"])


class Runs(unittest.TestCase):
    def test_a_benchmark_run_is_a_soak_unit_pinned_by_its_kind(self):
        with tempfile.TemporaryDirectory() as tmp:
            c, host = make_console(tmp)
            model = c.scenario("repo:steady")["model"]
            model["sections"]["run"]["rate"] = "500000"
            rid = c.start("repo:steady", model)["id"]
            argv, env = next((a, e) for a, e in host.calls if Path(a[0]).name == "soak.sh")
            self.assertEqual(argv[1:3], ["start", rid])
            self.assertEqual(env["TASKSET"], "0-15")
            self.assertIn("--pin", argv)
            self.assertEqual(argv[argv.index("--pin") + 1], "8-15,7")
            self.assertIn("metrics.port=9464", argv)
            effective = Path(argv[argv.index("--scenario") + 1]).read_text()
            self.assertIn("rate = 500000", effective)
            self.assertIn("# Overrides by the console:", effective)
            run = c.run(rid)
            self.assertEqual(run["state"], "running")
            self.assertEqual(run["overrides"], ["run.rate: 1000000 -> 500000"])
            self.assertIn("var-instance=host.docker.internal%3A9464", run["grafana"])
            self.assertIn("refresh=5s", run["grafana"])
            targets = json.loads(Path(c.config["prometheus"]["targets"]).read_text())
            self.assertEqual(targets[0]["targets"], ["host.docker.internal:9464"])
            self.assertEqual(targets[0]["labels"]["run"], rid)
            with self.assertRaisesRegex(ValueError, "one run at a time"):
                c.start("repo:steady", model)
            self.assertEqual(c.busy(), rid)
            c.stop(rid)
            self.assertEqual(c.run(rid)["state"], "ended")
            with self.assertRaises(ValueError):
                c.stop(rid)

    def test_the_journal_and_the_tape_take_their_own_pinning(self):
        with tempfile.TemporaryDirectory() as tmp:
            c, host = make_console(tmp, scenarios={})
            c.config["scenarios"] = {"soak-t1": {"args": ["--set", "tape.dir=~/bench-tapes"]}}
            self.assertEqual(c.kind(c.scenario("repo:journal")["model"]), "journal")
            self.assertEqual(c.kind(c.scenario("repo:soak-t1")["model"]), "tape")
            self.assertEqual(c.kind(c.scenario("repo:soak-t2")["model"]), "tape-journal")
            c.start("repo:soak-t1", c.scenario("repo:soak-t1")["model"])
            argv, env = next((a, e) for a, e in host.calls if Path(a[0]).name == "soak.sh")
            self.assertEqual(env["TASKSET"], "1-15")
            self.assertIn("tape.dir=" + os.path.expanduser("~/bench-tapes"), argv)

    def test_a_scenario_the_benchmark_refuses_does_not_start(self):
        with tempfile.TemporaryDirectory() as tmp:
            c, host = make_console(tmp)
            host.print_error = "run.rate: wants an integer"
            with self.assertRaisesRegex(ValueError, "does not check"):
                c.start("repo:steady", c.scenario("repo:steady")["model"])
            self.assertEqual(c.run_list(), [])

    def test_a_refused_estimate_does_not_start(self):
        with tempfile.TemporaryDirectory() as tmp:
            c, host = make_console(tmp)
            with self.assertRaisesRegex(ValueError, "writes nothing to the drive"):
                c.start("repo:soak-t3", c.scenario("repo:soak-t3")["model"])
            self.assertFalse(any(Path(a[0]).name == "soak.sh" for a, _ in host.calls))

    def test_d_day_runs_its_script_on_both_hosts(self):
        with tempfile.TemporaryDirectory() as tmp:
            c, host = make_console(tmp)
            rid = c.start("repo:d-day", c.scenario("repo:d-day")["model"])["id"]
            call = next(a for a, _ in host.calls if a[0] == "systemd-run")
            self.assertEqual(call[1], f"oeme-console-{rid}")
            self.assertEqual(call[4], "0-7")
            script = Path(call[3]).read_text()
            self.assertIn("d-day.sh 5400", script)
            self.assertIn("SCENARIO_FILE=scenario.toml", script)
            self.assertIn("H2=u@192.0.2.2", script)
            self.assertIn("METRICS_PORT=9601", script)
            run = c.run(rid)
            self.assertEqual([m["target"] for m in run["metrics"]], ["198.51.100.1:9601", "198.51.100.2:9601"])
            self.assertTrue((c.runs / rid / "scenario.toml").is_file())

    def test_s_e2e_and_the_failover_bed(self):
        with tempfile.TemporaryDirectory() as tmp:
            c, host = make_console(tmp)
            rid = c.start("repo:e2e", c.scenario("repo:e2e")["model"])["id"]
            self.assertIn("e2e.sh 60", Path(next(a for a, _ in host.calls if a[0] == "systemd-run")[3]).read_text())
            c.stop(rid)
            with self.assertRaises(ValueError):
                c.start("repo:failover", c.scenario("repo:failover")["model"], {"mode": "rm -rf", "cycles": 3})
            rid = c.start("repo:failover", c.scenario("repo:failover")["model"], {"mode": "cut", "cycles": 3})["id"]
            script = (c.runs / rid / "run.sh").read_text()
            self.assertIn("failover-witness.sh cut 3", script)

    def test_two_host_runs_want_the_hosts(self):
        with tempfile.TemporaryDirectory() as tmp:
            c, _ = make_console(tmp)
            c.config["hosts"]["h2"] = ""
            with self.assertRaisesRegex(ValueError, "h2"):
                c.start("repo:d-day", c.scenario("repo:d-day")["model"])

    def test_how_a_run_ended_and_its_verdicts(self):
        with tempfile.TemporaryDirectory() as tmp:
            c, host = make_console(tmp)
            rid = c.start("repo:steady", c.scenario("repo:steady")["model"])["id"]
            folder = c.runs / rid
            host.active_units.clear()
            (folder / "exit.txt").write_text("ended now\nresult success\nexit exited 0\n")
            (folder / "report.json").write_text(json.dumps({"criteria": [
                {"measure": "latency_p99_us", "at_most": 3.0, "value": 2.1, "passed": True},
                {"measure": "achieved_per_s", "at_least": 990000.0, "value": 980000.0, "passed": False}]}))
            run = c.run(rid)
            self.assertEqual(run["state"], "finished")
            self.assertEqual(run["code"], 0)
            self.assertFalse(run["passed"])
            self.assertEqual([v["pass"] for v in run["verdicts"]], [True, False])
            self.assertNotIn("refresh", run["grafana"])
            (folder / "report.json").write_text(json.dumps({"criteria": [{"text": "x", "passed": True}]}))
            self.assertTrue(c.run(rid)["passed"])
            (folder / "report.json").write_text(json.dumps({"criteria": [{"text": "no verdict"}]}))
            self.assertFalse(c.run(rid)["passed"])
            (folder / "report.json").write_text(json.dumps({"criteria": [{"text": "x", "passed": True}]}))
            (folder / "exit.txt").write_text("ended now\nresult signal\nexit killed TERM\n")
            self.assertFalse(c.run(rid)["passed"], "every verdict passed, but the run was killed")
            (folder / "exit.txt").write_text("ended now\nresult exit-code\nexit exited 1\n")
            self.assertFalse(c.run(rid)["passed"])
            (folder / "output.txt").write_text("".join(f"line {i}\n" for i in range(500)))
            self.assertEqual(c.run(rid, lines=3)["output"], "line 497\nline 498\nline 499")
            with self.assertRaises(ValueError):
                c.run("../x")


class Http(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.console, self.host = make_console(self.tmp.name)
        handler = console.make_handler(self.console)
        self.server = console.http.server.ThreadingHTTPServer(("127.0.0.1", 0), handler)
        self.port = self.server.server_address[1]
        threading.Thread(target=self.server.serve_forever, daemon=True).start()

    def tearDown(self):
        self.server.shutdown()
        self.server.server_close()
        self.tmp.cleanup()

    def ask(self, method, path, body=None, header=True):
        conn = http.client.HTTPConnection("127.0.0.1", self.port, timeout=10)
        headers = {"Content-Type": "application/json"}
        if header:
            headers["X-Console"] = "1"
        conn.request(method, path, body=json.dumps(body) if body is not None else None, headers=headers)
        r = conn.getresponse()
        data = r.read()
        conn.close()
        return r.status, dict(r.getheaders()), data

    def test_it_listens_on_loopback_unless_told_otherwise(self):
        # No authentication: neither the defaults nor the example open it to the network.
        self.assertEqual(console.load_config(None)["console"]["listen"], "127.0.0.1")
        example = console.load_config(HERE / "console.example.toml")
        self.assertEqual(example["console"]["listen"], "127.0.0.1")
        self.assertTrue(example["grafana"]["url"].startswith("http://127.0.0.1:"))
        # Nothing the page loads comes from elsewhere.
        for page in (HERE / "web").iterdir():
            text = page.read_text(encoding="utf-8")
            self.assertNotRegex(text, r"(?:src|href)=\"(?:https?:)?//|@import|url\(\s*['\"]?(?:https?:)?//", page.name)

    def test_a_change_wants_the_header(self):
        model = self.console.scenario("repo:steady")["model"]
        status, _, _ = self.ask("POST", "/api/scenarios/repo:steady/run", {"model": model}, header=False)
        self.assertEqual(status, 403)
        self.assertEqual(self.console.run_list(), [])

    def test_the_page_and_the_calls(self):
        status, headers, data = self.ask("GET", "/")
        self.assertEqual(status, 200)
        self.assertIn(b"Scenario console", data)
        self.assertIn(b"Bench tool: no authentication", data)
        self.assertIn("default-src 'self'", headers["Content-Security-Policy"])
        for path in ["/static/app.js", "/static/style.css"]:
            self.assertEqual(self.ask("GET", path)[0], 200, path)
        for path in ["/static/../console.py", "/static/%2e%2e/console.py", "/static/nope.js"]:
            self.assertEqual(self.ask("GET", path)[0], 404, path)
        status, _, data = self.ask("GET", "/api/scenarios")
        self.assertEqual(status, 200)
        self.assertIn("repo:steady", [s["id"] for s in json.loads(data)])
        status, _, data = self.ask("GET", "/api/settings")
        self.assertIn("settings", json.loads(data))
        model = self.console.scenario("repo:steady")["model"]
        status, _, data = self.ask("POST", "/api/scenarios/repo:steady/check", {"model": model})
        self.assertEqual(status, 200)
        self.assertTrue(json.loads(data)["ok"])
        status, _, data = self.ask("POST", "/api/scenarios/repo:steady/run", {"model": model})
        self.assertEqual(status, 200)
        rid = json.loads(data)["id"]
        status, _, data = self.ask("GET", "/api/state")
        self.assertEqual(json.loads(data)["busy"], rid)
        status, _, data = self.ask("POST", "/api/scenarios/repo:steady/run", {"model": model})
        self.assertEqual(status, 400)
        self.assertIn("one run at a time", json.loads(data)["error"])
        self.assertEqual(self.ask("POST", f"/api/runs/{rid}/stop", {})[0], 200)
        self.assertEqual(self.ask("GET", "/api/nothing")[0], 404)
        self.assertEqual(self.ask("GET", "/api/scenarios/repo:nothing")[0], 400)


@unittest.skipUnless(os.environ.get("OEME_BENCH"), "OEME_BENCH names no built oeme_bench")
class RealBenchmark(unittest.TestCase):
    """The page's table is the benchmark's, and every scenario of the library checks."""

    def test_every_scenario_checks_with_the_real_benchmark(self):
        with tempfile.TemporaryDirectory() as tmp:
            c, _ = make_console(tmp)
            c.host = console.Host()
            c.bin = Path(os.environ["OEME_BENCH"]).parent
            table = c.settings()
            paths = {row["path"] for row in table["settings"]}
            self.assertIn("pipeline.matching_shards", paths)
            for s in c.scenarios():
                result = c.check(s["id"], c.scenario(s["id"])["model"])
                self.assertTrue(result["ok"], (s["id"], result["errors"]))


if __name__ == "__main__":
    unittest.main()
