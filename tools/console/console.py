#!/usr/bin/env python3
# SPDX-License-Identifier: Apache-2.0
"""The scenario console: a web page on the bench host for the benchmark scenarios.

It reads and edits the scenarios' settings, starts them as systemd units and opens their metrics
in Grafana.

    python3 tools/console/console.py --config ~/console/console.toml

A BENCH TOOL ONLY, WITHOUT AUTHENTICATION. Whoever reaches its port can edit scenarios and start
and stop runs, which it starts through `sudo systemd-run` on a host that holds the bench's ssh
key to the other host. It therefore listens on 127.0.0.1 by default; reach it from a workstation
through an SSH tunnel, never by publishing its port:

    ssh -L 8088:127.0.0.1:8088 HOST          then open http://127.0.0.1:8088/

The header X-Console only keeps another site's page in the browser from starting a run; it is no
login. Do not run the console on a host that carries production traffic.

Python's standard library only. The page is tools/console/web/. Settings, ranges and descriptions
come from the benchmark itself (oeme_bench --settings-json), so the page cannot drift from it.
"""

import argparse
import datetime
import http.server
import json
import math
import os
import re
import shlex
import subprocess
import sys
import tempfile
import threading
import time
import tomllib
import urllib.parse
from pathlib import Path

HERE = Path(__file__).resolve().parent
WEB = HERE / "web"
NAME = re.compile(r"^[A-Za-z0-9._-]{1,64}$")
# Journal and snapshots per command on the busier (standby's) drive, rounded up: for estimates.
DRIVE_BYTES_PER_COMMAND = 140
ARRAYS = ("timeline", "criteria")


DEFAULTS = {
    "console": {"listen": "127.0.0.1", "port": 8088, "root": "~/console", "tree": "~/console/tree",
                "bin": "~/console/bin"},
    # h: ssh targets, d: the direct link, w: the ordinary network; bin from the home folder.
    "hosts": {"h1": "", "h2": "", "d1": "", "d2": "", "w1": "", "w2": "", "key": "~/.ssh/id_ed25519",
              "bin": "console/bin"},
    "grafana": {"url": "http://127.0.0.1:3000", "dashboard": "oeme"},
    "prometheus": {"targets": ""},
    "limits": {"journaled_s": 5400, "written_gb": 500, "unpaced_rate": 5_000_000},
    # bench_host: Prometheus's container maps host.docker.internal to this host.
    "metrics": {"bench_port": 9464, "bench_host": "host.docker.internal", "node_ports": [9601, 9602]},
    "kinds": {
        "plain": {"taskset": "0-15", "args": ["--pin", "8-15,7", "--jitter-cpu", "6"]},
        "journal": {"taskset": "0-15", "args": ["--pin", "8-15,4,5", "--compress-cpus", "0,1,3",
                                                "--flush-cpu", "7", "--sync-cpu", "6"]},
        "tape": {"taskset": "1-15", "args": ["--pin", "8-15,7"]},
        "tape-journal": {"taskset": "0-15", "args": ["--pin", "8-15,4,5", "--compress-cpus", "0,1,3",
                                                     "--flush-cpu", "7", "--sync-cpu", "6"]},
    },
    "scenarios": {},
}


def expand(path):
    return Path(os.path.expanduser(str(path)))


def load_config(path):
    """The console's file over DEFAULTS, a section at a time."""
    config = json.loads(json.dumps(DEFAULTS))
    if path is not None:
        with open(path, "rb") as f:
            given = tomllib.load(f)
        for section, values in given.items():
            if section == "kinds":
                config["kinds"].update(values)
            elif section == "scenarios":
                config["scenarios"] = values
            elif isinstance(values, dict) and section in config:
                config[section].update(values)
            else:
                config[section] = values
    return config


def literal(value):
    """A Python value from tomllib as TOML writes it."""
    if isinstance(value, bool):
        return "true" if value else "false"
    if isinstance(value, int):
        return str(value)
    if isinstance(value, float):
        if math.isnan(value):
            return "nan"
        if math.isinf(value):
            return "inf" if value > 0 else "-inf"
        text = repr(value)
        return text if any(c in text for c in ".en") else text + ".0"
    if isinstance(value, str):
        return json.dumps(value)
    if isinstance(value, list):
        return "[" + ", ".join(literal(v) for v in value) + "]"
    raise ValueError(f"no TOML literal for {type(value).__name__}")


def parse_literal(text):
    """A literal's value; ValueError if it is not one TOML value, and nothing else."""
    if not isinstance(text, str) or "\n" in text or "\r" in text:
        raise ValueError(f"{text!r} is not one TOML value")
    try:
        document = tomllib.loads("v = " + text)
    except tomllib.TOMLDecodeError as e:
        raise ValueError(f"{text!r} is not a TOML value: {e}") from None
    if list(document) != ["v"]:
        raise ValueError(f"{text!r} is not one TOML value")
    return document["v"]


def cpus_literal(text):
    """'8-15,7' or '[8, 9]' as a TOML list of CPU numbers."""
    text = text.strip()
    if text.startswith("["):
        return literal(parse_literal(text))
    cpus = []
    for part in filter(None, (p.strip() for p in text.split(","))):
        if "-" in part:
            a, b = part.split("-", 1)
            cpus.extend(range(int(a), int(b) + 1))
        else:
            cpus.append(int(part))
    return literal(cpus)


def header_of(text):
    """The comment lines at a file's top."""
    lines = []
    for line in text.splitlines():
        if line.startswith("#"):
            lines.append(line)
        elif line.strip() == "" and lines:
            lines.append("")
        else:
            break
    while lines and lines[-1] == "":
        lines.pop()
    return "\n".join(lines)


def model_of(text):
    """A scenario file as {sections: {section: {key: literal}}, timeline: [...], criteria: [...]}."""
    data = tomllib.loads(text)
    model = {"sections": {}, "timeline": [], "criteria": []}
    for section, values in data.items():
        if section in ARRAYS:
            model[section] = [{k: literal(v) for k, v in row.items()} for row in values]
        elif isinstance(values, dict):
            model["sections"][section] = {k: literal(v) for k, v in values.items()}
        else:
            raise ValueError(f"{section}: a value outside a section")
    return model


def check_model(model):
    """The model's shape and every literal; raises ValueError."""
    if not isinstance(model, dict):
        raise ValueError("a scenario is an object")
    sections = model.get("sections", {})
    if not isinstance(sections, dict):
        raise ValueError("sections: an object")
    for section, values in sections.items():
        if not re.fullmatch(r"[a-z_]+", section) or section in ARRAYS or not isinstance(values, dict):
            raise ValueError(f"{section}: not a section's name")
        for key, text in values.items():
            if not re.fullmatch(r"[a-z0-9_]+", key):
                raise ValueError(f"{section}.{key}: not a key's name")
            parse_literal(text)
    for array in ARRAYS:
        rows = model.get(array, [])
        if not isinstance(rows, list) or not all(isinstance(row, dict) for row in rows):
            raise ValueError(f"{array}: a list of objects")
        for row in rows:
            for key, text in row.items():
                if not re.fullmatch(r"[a-z0-9_]+", key):
                    raise ValueError(f"{array}.{key}: not a key's name")
                parse_literal(text)


def write_scenario(model, header="", note=""):
    """The model as a scenario file, the header comment kept above it."""
    check_model(model)
    out = []
    if header:
        out.append(header)
    if note:
        out.append("#")
        out.extend("# " + line if line else "#" for line in note.splitlines())
    order = ["scenario", "pipeline", "journal", "replication", "run", "workload", "tape"]
    sections = model.get("sections", {})
    for section in sorted(sections, key=lambda s: (order.index(s) if s in order else len(order), s)):
        if not sections[section]:
            continue
        out.append("")
        out.append(f"[{section}]")
        # Parsed and written again: one value only, in the file's own form.
        out.extend(f"{key} = {literal(parse_literal(text))}" for key, text in sections[section].items())
    for array in ARRAYS:
        for row in model.get(array, []):
            out.append("")
            out.append(f"[[{array}]]")
            out.extend(f"{key} = {literal(parse_literal(text))}" for key, text in row.items())
    text = "\n".join(out).lstrip("\n") + "\n"
    tomllib.loads(text)  # what it wrote is a file again
    return text


def value(model, path, default=None):
    section, key = path.split(".", 1)
    text = model.get("sections", {}).get(section, {}).get(key)
    return default if text is None else parse_literal(text)


def differences(base, model):
    """'section.key: before -> after' for each setting the model changes."""
    lines = []
    a, b = base.get("sections", {}), model.get("sections", {})
    for section in sorted(set(a) | set(b)):
        for key in sorted(set(a.get(section, {})) | set(b.get(section, {}))):
            before, after = a.get(section, {}).get(key), b.get(section, {}).get(key)
            if before != after:
                lines.append(f"{section}.{key}: {before if before is not None else '(default)'} -> "
                             f"{after if after is not None else '(default)'}")
    for array in ARRAYS:
        if base.get(array, []) != model.get(array, []):
            lines.append(f"[[{array}]] changed")
    return lines


class Host:
    """What the console asks of the host. A test replaces it."""

    def run(self, argv, env=None, timeout=60):
        r = subprocess.run(argv, capture_output=True, text=True, timeout=timeout,
                           env={**os.environ, **(env or {})})
        return r.returncode, r.stdout, r.stderr

    def active(self, unit):
        code, out, _ = self.run(["systemctl", "is-active", unit])
        return out.strip() in ("active", "activating", "deactivating")

    def stop(self, unit):
        return self.run(["sudo", "systemctl", "stop", unit])

    def start_transient(self, unit, workdir, script, cpus):
        """A script under its own unit, as this user, so that it outlives the console."""
        argv = ["sudo", "systemd-run", f"--unit={unit}", f"--uid={os.getuid()}", f"--gid={os.getgid()}",
                f"--working-directory={workdir}", f"--property=CPUAffinity={cpus}",
                "--property=KillMode=control-group", "--collect", "/bin/bash", str(script)]
        return self.run(argv)


class Console:
    def __init__(self, config, host=None):
        self.config = config
        self.host = host or Host()
        c = config["console"]
        self.root = expand(c["root"])
        self.tree = expand(c["tree"])
        self.bin = expand(c["bin"])
        self.runs = self.root / "runs"
        self.mine = self.root / "scenarios"
        for d in (self.runs, self.mine, self.root / "effective"):
            d.mkdir(parents=True, exist_ok=True)
        self.lock = threading.Lock()
        self._settings = None


    def settings(self):
        if self._settings is None:
            code, out, err = self.host.run([str(self.bin / "oeme_bench"), "--settings-json"])
            if code != 0:
                raise RuntimeError(f"oeme_bench --settings-json: {err.strip() or code}")
            self._settings = json.loads(out)
        return self._settings


    def scenario_path(self, sid):
        where, _, name = sid.partition(":")
        if not NAME.match(name):
            raise ValueError(f"{sid}: no such scenario")
        if where == "repo":
            path = self.tree / "bench" / "scenarios" / f"{name}.toml"
        elif where == "mine":
            path = self.mine / f"{name}.toml"
        else:
            raise ValueError(f"{sid}: no such scenario")
        if not path.is_file():
            raise ValueError(f"{sid}: no such scenario")
        return path

    def scenarios(self):
        out = []
        for where, folder in (("repo", self.tree / "bench" / "scenarios"), ("mine", self.mine)):
            for path in sorted(folder.glob("*.toml")):
                sid = f"{where}:{path.stem}"
                try:
                    model = model_of(path.read_text())
                except (ValueError, tomllib.TOMLDecodeError) as e:
                    out.append({"id": sid, "name": path.stem, "error": str(e)})
                    continue
                out.append({
                    "id": sid,
                    "file": path.name,
                    "name": value(model, "scenario.name", path.stem),
                    "about": value(model, "scenario.about", ""),
                    "runner": value(model, "scenario.runner", "oeme_bench"),
                    "duration": value(model, "run.duration", 0),
                    "rate": value(model, "run.rate", None),
                    "journal": bool(value(model, "journal.enabled", False)),
                    "replicated": bool(value(model, "replication.enabled", False)),
                    "tape": bool(value(model, "tape.enabled", False)),
                })
        return out

    def scenario(self, sid):
        path = self.scenario_path(sid)
        text = path.read_text()
        return {"id": sid, "file": str(path), "text": text, "header": header_of(text),
                "model": model_of(text)}

    def save(self, sid, model, name):
        if not NAME.match(name or ""):
            raise ValueError("a variant's name: letters, digits, '.', '_' and '-'")
        base = self.scenario(sid)
        note = f"A variant of {Path(base['file']).name}, saved by the console on " \
               f"{datetime.datetime.now().isoformat(timespec='seconds')}:\n" + \
               "\n".join(differences(base["model"], model) or ["no change"])
        path = self.mine / f"{name}.toml"
        path.write_text(write_scenario(model, base["header"], note))
        return {"id": f"mine:{name}"}

    def delete(self, sid):
        if not sid.startswith("mine:"):
            raise ValueError("only the console's own variants are deleted")
        self.scenario_path(sid).unlink()
        return {}


    def effective(self, sid, model):
        """The run's scenario file: the model with the file's header and what changed."""
        base = self.scenario(sid)
        note = "\n".join(differences(base["model"], model))
        return write_scenario(model, base["header"], f"Overrides by the console:\n{note}" if note else "")

    def print_config(self, text):
        """oeme_bench --print-config on a scenario: (errors, the effective file as a dict)."""
        with tempfile.NamedTemporaryFile("w", suffix=".toml", dir=self.root / "effective",
                                         delete=False) as f:
            f.write(text)
            path = f.name
        try:
            code, out, err = self.host.run([str(self.bin / "oeme_bench"), "--scenario", path,
                                            "--print-config"])
        finally:
            os.unlink(path)
        if code != 0:
            return [line for line in (err or out).splitlines() if line.strip()], None
        try:
            return [], tomllib.loads(out)
        except tomllib.TOMLDecodeError as e:
            return [f"the printed configuration does not read: {e}"], None

    def check(self, sid, model):
        check_model(model)
        errors, printed = self.print_config(self.effective(sid, model))
        return {"ok": not errors, "errors": errors, "estimate": self.estimate(model, printed)}

    def estimate(self, model, printed=None):
        """What the run writes to the drives, and whether the console's [limits] refuse it."""
        def get(path, default):
            if printed is not None:
                section, key = path.split(".", 1)
                if key in printed.get(section, {}):
                    return printed[section][key]
            return value(model, path, default)

        runner = value(model, "scenario.runner", "oeme_bench")
        duration = float(get("run.duration", 0) or 0)
        rate = float(get("run.rate", 0) or 0)
        # The benchmark journals to the drive only with journal.dir (else to a store that drops
        # it); the nodes of oeme-load and the failover bed always journal.
        to_drive = bool(get("journal.enabled", False)) and bool(get("journal.dir", ""))
        journaled = to_drive or runner in ("oeme_load", "oeme_failover")
        replicated = bool(get("replication.enabled", False)) or runner == "oeme_failover" or \
            (runner == "oeme_load" and "d-day" in str(value(model, "scenario.name", "")).lower())
        limits = self.config["limits"]
        unpaced = duration > 0 and rate <= 0
        if unpaced:
            commands = float(limits.get("unpaced_rate", 5_000_000)) * duration
        elif duration > 0:
            commands = rate * duration
        else:
            commands = float(get("run.messages", 1_000_000)) * (float(get("run.repeats", 5)) + float(
                get("run.warmup", 4)))
        written = commands * DRIVE_BYTES_PER_COMMAND / 1e9 if journaled else 0.0
        hosts = 2 if replicated else 1
        refused = None
        if journaled and duration > limits["journaled_s"]:
            refused = (f"a journaled run of {duration:.0f} s: longer than {limits['journaled_s']} s; "
                       "a run of a day writes nothing to the drive")
        elif written * hosts > limits["written_gb"]:
            refused = f"about {written * hosts:.0f} GB written: more than {limits['written_gb']} GB"
        return {"journaled": journaled, "replicated": replicated, "duration_s": duration,
                "rate": rate, "unpaced": unpaced, "commands": commands, "written_gb": round(written, 1),
                "hosts": hosts, "refused": refused}


    @staticmethod
    def kind(model):
        """Which of the console's pinnings a benchmark run takes ([kinds])."""
        tape = bool(value(model, "tape.enabled", False))
        journal = bool(value(model, "journal.enabled", False))
        if tape:
            return "tape-journal" if journal else "tape"
        return "journal" if journal else "plain"

    def busy(self):
        for run in self.run_list():
            if run["state"] == "running":
                return run["id"]
        return None

    def start(self, sid, model, options=None):
        options = options or {}
        check_model(model)
        with self.lock:
            running = self.busy()
            if running:
                raise ValueError(f"run {running} is running: one run at a time")
            text = self.effective(sid, model)
            errors, printed = self.print_config(text)
            runner = value(model, "scenario.runner", "oeme_bench")
            if errors and runner == "oeme_bench":
                raise ValueError("the scenario does not check: " + "; ".join(errors[:5]))
            estimate = self.estimate(model, printed)
            if estimate["refused"]:
                raise ValueError(estimate["refused"])
            stem = re.sub(r"[^A-Za-z0-9._-]", "-", str(value(model, "scenario.name", sid.split(":")[1])))
            rid = time.strftime("%Y%m%d-%H%M%S") + "-" + stem
            status = {"id": rid, "scenario": sid, "name": value(model, "scenario.name", ""),
                      "runner": runner, "started": time.time(), "estimate": estimate,
                      "overrides": differences(self.scenario(sid)["model"], model), "options": options}
            starter = {"oeme_bench": self._start_bench, "oeme_load": self._start_load,
                       "oeme_failover": self._start_failover}.get(runner)
            if starter is None:
                raise ValueError(f"runner {runner}: the console does not start it")
            folder = starter(rid, text, model, status, options)
            (folder / "scenario.toml").write_text(text)
            (folder / "status.json").write_text(json.dumps(status, indent=2) + "\n")
            self.write_targets(status)
            return {"id": rid}

    def _start_bench(self, rid, text, model, status, options):
        effective = self.root / "effective" / f"{rid}.toml"
        effective.write_text(text)
        # [scenarios.NAME] of the console's file, NAME the scenario's file name.
        own = self.config["scenarios"].get(status["scenario"].split(":", 1)[1], {})
        kind = own.get("kind") or self.kind(model)
        spec = self.config["kinds"][kind]
        args = ["--scenario", str(effective)]
        home = os.path.expanduser("~")
        args += [os.path.expanduser(a).replace("=~/", f"={home}/") for a in spec["args"] + own.get("args", [])]
        if value(model, "metrics.port", 0) in (0, None):
            args += ["--set", f"metrics.port={self.config['metrics']['bench_port']}",
                     "--set", "metrics.address=0.0.0.0"]
        env = {"SOAK_ROOT": str(self.runs), "TASKSET": own.get("taskset", spec["taskset"])}
        code, out, err = self.host.run([str(self.tree / "bench" / "scripts" / "soak.sh"), "start", rid,
                                        str(self.bin / "oeme_bench")] + args, env=env, timeout=300)
        if code != 0:
            raise ValueError(f"soak.sh start: {(err or out).strip()}")
        status["unit"] = f"oeme-soak@{rid}"
        status["kind"] = kind
        status["command"] = ["soak.sh", "start", rid, "oeme_bench"] + args
        m = self.config["metrics"]
        status["metrics"] = [{"target": f"{m['bench_host']}:{m['bench_port']}", "role": "bench"}]
        return self.runs / rid

    def _start_script(self, rid, script_lines, status, metrics):
        folder = self.runs / rid
        folder.mkdir()
        (folder / "run.sh").write_text("#!/bin/bash\n" + "\n".join(script_lines) + "\n")
        unit = f"oeme-console-{rid}"
        code, out, err = self.host.start_transient(unit, folder, folder / "run.sh", "0-7")
        if code != 0:
            raise ValueError(f"systemd-run: {(err or out).strip()}")
        status["unit"] = unit
        status["command"] = script_lines
        status["metrics"] = metrics
        return folder

    def _hosts_env(self):
        h = self.config["hosts"]
        names = ("h1", "h2", "d1", "d2", "w1", "w2")
        missing = [k for k in names if not h.get(k)]
        if missing:
            raise ValueError("the console's file names no " + ", ".join(missing) + " in [hosts]")
        return " ".join(f"{k.upper()}={shlex.quote(str(h[k]))}" for k in names) \
            + f" KEY={shlex.quote(os.path.expanduser(h['key']))}"

    def _start_load(self, rid, text, model, status, options):
        folder = self.runs / rid
        scripts = self.tree / "bench" / "scripts"
        name = str(value(model, "scenario.name", "")).lower()
        script = "d-day.sh" if "d-day" in name else "e2e.sh"
        duration = int(value(model, "run.duration", 0) or 0)
        ports = self.config["metrics"]["node_ports"]
        h = self.config["hosts"]
        lines = [
            "cd " + shlex.quote(str(folder)),
            'echo "== started $(date -Is)" >> output.txt',
            f"{self._hosts_env()} SCENARIO_FILE=scenario.toml RESULTS=. METRICS_PORT={ports[0]} "
            f"{shlex.quote(str(scripts / script))} {duration} >> output.txt 2>&1",
            'code=$?; echo "ended $(date -Is)" > exit.txt; echo "exit $code" >> exit.txt',
        ]
        metrics = [{"target": f"{h['d1']}:{ports[0]}", "role": "host 1"}]
        if script == "d-day.sh":
            metrics.append({"target": f"{h['d2']}:{ports[0]}", "role": "host 2"})
        return self._start_script(rid, lines, status, metrics)

    def _start_failover(self, rid, text, model, status, options):
        folder = self.runs / rid
        cycles = int(options.get("cycles", 10))
        mode = options.get("mode", "kill")
        if mode not in ("kill", "cut", "cut2", "isolate") or not 1 <= cycles <= 1000:
            raise ValueError("failover: mode kill, cut, cut2 or isolate, and 1 to 1000 cycles")
        script = self.tree / "bench" / "scripts" / "failover-witness.sh"
        lines = [
            "cd " + shlex.quote(str(folder)),
            'echo "== started $(date -Is)" >> output.txt',
            f"{self._hosts_env()} BIN={shlex.quote(self.config['hosts']['bin'] + '/oeme_failover')} "
            f"LOG=failover.log SCENARIO_FILE=scenario.toml {shlex.quote(str(script))} {mode} {cycles} "
            ">> output.txt 2>&1",
            'code=$?; echo "ended $(date -Is)" > exit.txt; echo "exit $code" >> exit.txt',
        ]
        return self._start_script(rid, lines, status, [])

    def write_targets(self, status):
        """The run's endpoints for Prometheus, labelled with the run."""
        path = self.config["prometheus"].get("targets")
        if not path:
            return
        groups = [{"targets": [m["target"]], "labels": {"run": status["id"], "scenario": status["name"],
                                                       "role": m["role"]}}
                  for m in status.get("metrics", [])]
        target = expand(path)
        target.parent.mkdir(parents=True, exist_ok=True)
        tmp = target.with_suffix(".tmp")
        tmp.write_text(json.dumps(groups, indent=2) + "\n")  # YAML reads JSON
        tmp.replace(target)

    def run_list(self):
        out = []
        for folder in sorted(self.runs.iterdir(), reverse=True):
            if (folder / "status.json").is_file():
                out.append(self.run_summary(folder))
        return out

    def run_summary(self, folder):
        status = json.loads((folder / "status.json").read_text())
        exit_text = (folder / "exit.txt").read_text() if (folder / "exit.txt").is_file() else ""
        if exit_text:
            state = "finished"
        elif status.get("unit") and self.host.active(status["unit"]):
            state = "running"
        else:
            state = "ended"  # the unit is gone and said nothing: the host restarted, or it was killed
        code = None
        m = re.search(r"exit (-?\d+)", exit_text) or re.search(r"exit\s+\S*\s*(\d+)", exit_text)
        if m:
            code = int(m.group(1))
        verdicts = self.verdicts(folder)
        passed = None
        if state == "finished":
            passed = code == 0 and all(v.get("pass", True) for v in verdicts)
        ended = (folder / "exit.txt").stat().st_mtime if exit_text else None
        return {**status, "state": state, "exit": exit_text.strip(), "code": code, "passed": passed,
                "ended": ended, "verdicts": verdicts}

    def verdicts(self, folder):
        for name in ("report.json", "2/load.json", "load.json"):
            path = folder / name
            if path.is_file():
                try:
                    report = json.loads(path.read_text())
                except ValueError:
                    return []
                out = []
                for v in report.get("criteria", []) or []:
                    out.append({"measure": v.get("measure"), "at_least": v.get("at_least"),
                                "at_most": v.get("at_most"), "value": v.get("value"),
                                "text": v.get("text"), "pass": bool(v.get("passed", False))})
                return out
        return []

    def run(self, rid, lines=200):
        if not NAME.match(rid):
            raise ValueError(f"{rid}: no such run")
        folder = self.runs / rid
        if not (folder / "status.json").is_file():
            raise ValueError(f"{rid}: no such run")
        summary = self.run_summary(folder)
        output = folder / "output.txt"
        tail = ""
        if output.is_file():
            with open(output, "rb") as f:
                f.seek(0, os.SEEK_END)
                size = f.tell()
                f.seek(max(0, size - 256 * 1024))
                tail = "\n".join(f.read().decode("utf-8", "replace").splitlines()[-lines:])
        summary["output"] = tail
        summary["grafana"] = self.grafana(summary)
        return summary

    def grafana(self, run):
        g = self.config["grafana"]
        start = int(run["started"] * 1000) - 60_000
        end = "now" if run["state"] == "running" else str(int((run.get("ended") or time.time()) * 1000) + 60_000)
        query = [("orgId", "1"), ("from", str(start)), ("to", end)]
        if run["state"] == "running":
            query.append(("refresh", "5s"))
        for m in run.get("metrics", []):
            query.append(("var-instance", m["target"]))
        return f"{g['url'].rstrip('/')}/d/{g['dashboard']}/{g['dashboard']}?" + urllib.parse.urlencode(query)

    def stop(self, rid):
        run = self.run(rid, lines=0)
        if run["state"] != "running":
            raise ValueError(f"{rid} is not running")
        code, out, err = self.host.stop(run["unit"])
        if code != 0:
            raise ValueError(f"systemctl stop: {(err or out).strip()}")
        return {}


TYPES = {".html": "text/html; charset=utf-8", ".js": "text/javascript; charset=utf-8",
         ".css": "text/css; charset=utf-8", ".svg": "image/svg+xml"}


def make_handler(console):

    class Handler(http.server.BaseHTTPRequestHandler):
        server_version = "oeme-console"

        def log_message(self, fmt, *args):
            sys.stderr.write("%s %s\n" % (self.address_string(), fmt % args))

        def send(self, code, body, kind="application/json", headers=()):
            data = body if isinstance(body, bytes) else json.dumps(body).encode()
            self.send_response(code)
            self.send_header("Content-Type", kind)
            self.send_header("Content-Length", str(len(data)))
            self.send_header("Cache-Control", "no-store")
            self.send_header("X-Content-Type-Options", "nosniff")
            self.send_header("Content-Security-Policy", "default-src 'self'; frame-ancestors 'none'")
            for name, val in headers:
                self.send_header(name, val)
            self.end_headers()
            self.wfile.write(data)

        def body(self):
            length = int(self.headers.get("Content-Length", "0") or 0)
            if length > 4 * 1024 * 1024:
                raise ValueError("too large")
            return json.loads(self.rfile.read(length) or b"{}")

        def do_GET(self):
            url = urllib.parse.urlsplit(self.path)
            if url.path == "/" or url.path.startswith("/static/"):
                name = "index.html" if url.path == "/" else url.path[len("/static/"):]
                path = (WEB / name).resolve()
                if WEB.resolve() not in path.parents or not path.is_file():
                    return self.send(404, {"error": "not found"})
                return self.send(200, path.read_bytes(), TYPES.get(path.suffix, "application/octet-stream"))
            self.api("GET", url.path, None)

        def do_POST(self):
            self.changing("POST")

        def do_DELETE(self):
            self.changing("DELETE")

        def changing(self, method):
            # Another site's page cannot send this header without a preflight, never answered here.
            # Not a login: anyone who reaches the port can send it.
            if self.headers.get("X-Console") != "1":
                return self.send(403, {"error": "a change is asked by the console's page only"})
            try:
                body = self.body()
            except ValueError as e:
                return self.send(400, {"error": str(e)})
            self.api(method, urllib.parse.urlsplit(self.path).path, body)

        def api(self, method, path, body):
            parts = [urllib.parse.unquote(p) for p in path.strip("/").split("/")]
            try:
                result = route(console, method, parts, body)
            except LookupError as e:
                return self.send(404, {"error": str(e)})
            except (ValueError, RuntimeError) as e:
                return self.send(400, {"error": str(e)})
            except Exception as e:  # noqa: BLE001 - the page shows what went wrong
                return self.send(500, {"error": f"{type(e).__name__}: {e}"})
            self.send(200, result)

    return Handler


def route(console, method, parts, body):
    match method, parts:
        case "GET", ["api", "state"]:
            return {"busy": console.busy(), "grafana": console.config["grafana"]["url"],
                    "limits": console.config["limits"]}
        case "GET", ["api", "settings"]:
            return console.settings()
        case "GET", ["api", "scenarios"]:
            return console.scenarios()
        case "GET", ["api", "scenarios", sid]:
            return console.scenario(sid)
        case "DELETE", ["api", "scenarios", sid]:
            return console.delete(sid)
        case "POST", ["api", "scenarios", sid, "check"]:
            return console.check(sid, body["model"])
        case "POST", ["api", "scenarios", sid, "save"]:
            return console.save(sid, body["model"], body.get("name", ""))
        case "POST", ["api", "scenarios", sid, "run"]:
            return console.start(sid, body["model"], body.get("options"))
        case "GET", ["api", "runs"]:
            return console.run_list()
        case "GET", ["api", "runs", rid]:
            return console.run(rid)
        case "POST", ["api", "runs", rid, "stop"]:
            return console.stop(rid)
    raise LookupError("/" + "/".join(parts) + ": no such call")


def main():
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--config", help="the console's file (tools/console/console.example.toml)")
    args = parser.parse_args()
    config = load_config(args.config)
    console = Console(config)
    c = config["console"]
    server = http.server.ThreadingHTTPServer((c["listen"], int(c["port"])), make_handler(console))
    print(f"the console on http://{c['listen']}:{c['port']}/ (bench only, no authentication)", flush=True)
    server.serve_forever()


if __name__ == "__main__":
    main()
