#!/usr/bin/env python3
# SPDX-License-Identifier: Apache-2.0
"""A failover end to end on one host: client, gateway, primary, standby, witness.

bench/scripts/d-day.sh runs this timeline on two hosts for an hour and a half. This runs its
failover part in a minute, on one host, with ports reserved as the C++ tests reserve them
(test/support/ports.hpp), under `ctest -L system`:

  1. oeme-load prepares the reference data, the sessions and the node's settings.
  2. A witness, a primary (node 1) and its standby (node 2) start; the cluster has a key, so
     the peers prove themselves to each other (replication.key_file).
  3. oeme-load runs, its sessions taking either gateway and sending again what a drop left
     unanswered (--reconnect-s).
  4. Part way through the primary is killed (SIGKILL). The witness grants node 2 the next epoch;
     it is promoted and serves, and the sessions come to its gateway.
  5. Node 1 comes back as the standby of the new run with --rejoin: the new primary tells it
     NEXT_RUN or seeds it over the link, nothing copied by hand, and it must be whole
     within 30 s, while the load runs.
  6. The load ends; its criteria must hold: nothing unanswered, no session given up, no stray
     answer, nothing skipped.
  7. Both nodes stop, and their folders must say the same state hash (oeme-node
     --state-hash).

Usage: failover_e2e.py --node PATH --config PATH --load PATH [--rate N] [--seconds N] [--keep]
The three paths are oeme-node, oeme-config and oeme-load. Exits 0 when every step
holds.
"""

import argparse
import fcntl
import glob
import os
import re
import shutil
import signal
import socket
import subprocess
import sys
import tempfile
import time

EVENT = re.compile(r'"event":"([a-z_]+)"')


class Failed(Exception):
    pass


PORT_LOCKS = []  # held until the process exits


def free_ports(count):
    """Ports no other test of the run is given, as test/support/ports.hpp hands them out.

    A port the system hands out for a bind to port 0 comes from the ephemeral range, which the
    kernel also gives every outgoing connection: let go for a node to take, another test may take
    it first. These come from below that range, each held by a lock file in the folder the C++
    tests use, until this process exits.
    """
    low, high = 32768, 60999
    try:
        with open("/proc/sys/net/ipv4/ip_local_port_range") as f:
            low, high = (int(v) for v in f.read().split())
    except (OSError, ValueError):
        pass
    if low > 12000:
        first, last = 10000, low - 1
    elif high + 2000 < 65535:
        first, last = high + 1, 65535
    else:
        first, last = 20000, 30000
    folder = os.environ.get("OEME_TEST_PORT_LOCKS") or os.path.join(
        tempfile.gettempdir(), "oeme_ports")
    os.makedirs(folder, exist_ok=True)
    size = last - first + 1
    start = (os.getpid() * 7919 + time.monotonic_ns()) % size
    ports = []
    for i in range(size):
        if len(ports) == count:
            break
        port = first + (start + i) % size
        fd = os.open(os.path.join(folder, f"{port}.lock"), os.O_RDWR | os.O_CREAT, 0o666)
        try:
            fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except OSError:
            os.close(fd)
            continue
        PORT_LOCKS.append(fd)
        s = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        s.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        try:
            s.bind(("0.0.0.0", port))
        except OSError:
            continue
        finally:
            s.close()
        ports.append(port)
    if len(ports) < count:
        raise Failed("no free ports to reserve")
    return ports


class Run:
    def __init__(self, args):
        self.args = args
        # Short, under /tmp: an admin socket's path must fit a sockaddr_un.
        self.dir = tempfile.mkdtemp(prefix="failover-e2e-")
        self.procs = {}
        self.starts = 0
        self.began = time.monotonic()

    def say(self, text):
        print(f"[{time.monotonic() - self.began:6.1f} s] {text}", flush=True)

    def path(self, *parts):
        return os.path.join(self.dir, *parts)

    def tool(self, name):
        return {"oeme-node": self.args.node, "oeme-config": self.args.config,
                "oeme-load": self.args.load}[name]

    def start(self, name, argv):
        self.starts += 1
        log = self.path("logs", f"{name}-{self.starts}.log")
        out = open(log, "w")
        proc = subprocess.Popen(argv, cwd=self.dir, stdin=subprocess.DEVNULL, stdout=out,
                                stderr=subprocess.STDOUT)
        self.procs[name] = (proc, log)
        return proc

    def stop(self, name, sig, seconds=120):
        proc, _ = self.procs[name]
        if proc.poll() is None:
            proc.send_signal(sig)
        try:
            proc.wait(timeout=seconds)
        except subprocess.TimeoutExpired:
            proc.kill()
            proc.wait()
            raise Failed(f"{name} did not exit within {seconds} s of signal {sig}")
        return proc.returncode

    def events(self, name):
        _, log = self.procs[name]
        with open(log, errors="replace") as f:
            return EVENT.findall(f.read())

    def count(self, name, event):
        return self.events(name).count(event)

    def wait_for(self, name, event, seconds, before=0):
        """Until NAME's log says EVENT more than BEFORE times; fails if it exits or time runs out."""
        deadline = time.monotonic() + seconds
        while time.monotonic() < deadline:
            if self.count(name, event) > before:
                self.say(f"  {name}: {event}")
                return
            proc, _ = self.procs[name]
            if proc.poll() is not None:
                raise Failed(f"{name} exited ({proc.returncode}) before it said {event}")
            time.sleep(0.1)
        raise Failed(f"{name} did not say {event} within {seconds} s")

    def run_tool(self, argv, what):
        done = subprocess.run(argv, cwd=self.dir, stdin=subprocess.DEVNULL,
                              capture_output=True, text=True, timeout=120)
        if done.returncode != 0:
            raise Failed(f"{what} failed ({done.returncode}): {done.stdout}{done.stderr}")
        return done.stdout

    def node_argv(self, node, role, epoch, extra):
        own_gateway, own_replication = (self.gw1, self.rep1) if node == 1 else (self.gw2, self.rep2)
        sets = {
            "journal.dir": self.path(f"data{node}"),
            "node.reference": self.path("prep", "reference.toml"),
            "gateway.sessions": self.path("prep", "sessions"),
            "gateway.port": own_gateway,
            "replication.enabled": "true",
            "replication.address": "127.0.0.1",
            "replication.port": own_replication,
            "replication.on_loss": "DEGRADE",
            "replication.loss_timeout_ms": 1000,
            "replication.key_file": self.path("cluster.key"),
            "replication.cluster": "failover-e2e",
            "standby.ack": "WRITTEN",
            "standby.silence_ms": 300,
            "snapshot.interval_s": 10,
            "snapshot.keep": 2,
            "node.role": role,
            "node.id": node,
            "node.epoch": epoch,
            "witness.address": f"127.0.0.1:{self.witness_port}",
        }
        sets.update(extra)
        argv = [self.tool("oeme-node"), self.path("prep", "node.toml")]
        for key, value in sets.items():
            argv += ["--set", f"{key}={value}"]
        return argv

    def state_hash(self, node, role, epoch, extra):
        out = self.run_tool(self.node_argv(node, role, epoch, extra) + ["--state-hash"],
                            f"node {node}'s state hash")
        line = out.strip().splitlines()[-1] if out.strip() else ""
        self.say(f"  node {node}: {line}")
        m = re.search(r"state_hash (\S+)", line)
        if not m:
            raise Failed(f"node {node} printed no state hash: {out}")
        return m.group(1)

    def main(self):
        a = self.args
        os.makedirs(self.path("logs"))
        self.witness_port, self.rep1, self.rep2, self.gw1, self.gw2 = free_ports(5)
        with open(self.path("cluster.key"), "w") as f:
            f.write(os.urandom(32).hex() + "\n")
        os.chmod(self.path("cluster.key"), 0o600)
        with open(self.path("scenario.toml"), "w") as f:
            f.write(f"""[scenario]
name = "failover-e2e"
about = "The failover of D-day on one host."
runner = "oeme_load"

[pipeline]
risk_shards = 1
matching_shards = 2

[journal]
enabled = true
dir = "data"

[run]
duration = {a.seconds}
rate = {a.rate}

[workload]
profile = "W3"
users = {a.users}
funding = 5
# A venue's thousand symbols, each filled to its resting orders first, would spend the whole
# run on that fill: a few small books trade from the first seconds, so that executions are
# sent, lost with the primary and sent again across the failover.
symbols = 8
resting = 50

[[criteria]]
measure = "unanswered"
at_most = 0.0

[[criteria]]
measure = "sessions_given_up"
at_most = 0.0

[[criteria]]
measure = "stray_answers"
at_most = 0.0

[[criteria]]
measure = "skipped"
at_most = 0.0
""")
        self.run_tool([self.tool("oeme-load"), "prepare", "--scenario", "scenario.toml",
                       "--folder", "prep", "--gateway-port", str(self.gw1)], "oeme-load prepare")
        with open(self.path("witness.toml"), "w") as f:
            f.write(f"""[node]
role = "WITNESS"
name = "witness"
id = 1
epoch = 1
[journal]
dir = "{self.path('witness')}"
[witness]
listen_address = "127.0.0.1"
port = {self.witness_port}
lease_ms = 500
[replication]
key_file = "{self.path('cluster.key')}"
cluster = "failover-e2e"
""")
        os.makedirs(self.path("witness"))

        # Each node names the other as the one it follows; node.state, once written, wins over
        # node.role and node.epoch, so node 1's settings serve both its starts.
        node1 = {"standby.of": f"127.0.0.1:{self.rep2}"}
        node2 = {"standby.of": f"127.0.0.1:{self.rep1}"}

        self.say(f"cluster in {self.dir}: witness {self.witness_port}, replication "
                 f"{self.rep1}/{self.rep2}, gateways {self.gw1}/{self.gw2}")
        self.start("witness", [self.tool("oeme-node"), self.path("witness.toml")])
        self.start("node1", self.node_argv(1, "PRIMARY", 1, node1))
        self.wait_for("node1", "serving", 120)
        self.start("node2", self.node_argv(2, "STANDBY", 1, node2))
        self.wait_for("node1", "standby_whole", 120)
        self.wait_for("node1", "peers_authenticated", 10)

        load = self.start("load", [self.tool("oeme-load"), "run", "--scenario",
                                   "scenario.toml", "--gateway",
                                   f"127.0.0.1:{self.gw1},127.0.0.1:{self.gw2}",
                                   "--sessions", self.path("prep", "sessions"),
                                   "--reconnect-s", "60", "--json", self.path("load.json")])
        load_began = time.monotonic()
        self.say("the load runs")

        time.sleep(a.seconds * 0.3)
        if load.poll() is not None:
            raise Failed(f"the load ended early ({load.returncode})")
        self.say("the primary killed")
        self.stop("node1", signal.SIGKILL)
        self.wait_for("node2", "promoted", 60)
        self.wait_for("node2", "serving", 60)

        whole = self.count("node2", "standby_whole")
        self.start("node1", self.node_argv(1, "PRIMARY", 1, node1) + ["--rejoin"])
        self.wait_for("node1", "primary_connected", 60)
        deadline = time.monotonic() + 60
        while not {"next_run", "seeded"} & set(self.events("node1")):
            if time.monotonic() > deadline:
                raise Failed("node 1 neither began the new run nor was seeded within 60 s")
            time.sleep(0.1)
        self.say("  node1: " + ("next_run" if "next_run" in self.events("node1") else "seeded"))
        # Whole while the load still runs: a standby that catches up only once the traffic
        # stops leaves the new primary answering alone, and the witness would grant no failover.
        self.wait_for("node2", "standby_whole", 30, whole)
        if load.poll() is not None:
            raise Failed("the standby was whole only once the load had ended")

        try:
            load.wait(timeout=a.seconds * 3 + 120 - (time.monotonic() - load_began))
        except subprocess.TimeoutExpired:
            raise Failed("the load did not end")
        self.say(f"the load ended, exit {load.returncode}")
        with open(self.procs["load"][1], errors="replace") as f:
            report = f.read()
        print(report[-3000:], flush=True)
        if load.returncode != 0:
            raise Failed("the load's criteria do not hold")

        # The standby first, so that the primary does not wait for it as it stops.
        for name in ("node1", "node2"):
            code = self.stop(name, signal.SIGTERM)
            self.say(f"  {name} stopped, exit {code}")
            if code != 0:
                raise Failed(f"{name} exited {code} on SIGTERM")
        self.stop("witness", signal.SIGTERM)
        for name in ("node1", "node2"):
            bad = [e for e in self.events(name) if e in ("halted", "cannot_start", "failed")]
            if bad:
                raise Failed(f"{name} said {bad}")
        h1 = self.state_hash(1, "PRIMARY", 1, node1)
        h2 = self.state_hash(2, "STANDBY", 1, node2)
        if h1 != h2:
            raise Failed(f"the folders say different states: {h1} and {h2}")
        self.say("failover end to end: PASS")

    def cleanup(self, passed):
        for name, (proc, _) in self.procs.items():
            if proc.poll() is None:
                proc.kill()
                proc.wait()
        if passed and not self.args.keep:
            shutil.rmtree(self.dir, ignore_errors=True)
        else:
            for log in sorted(glob.glob(self.path("logs", "*.log"))):
                with open(log, errors="replace") as f:
                    lines = f.readlines()
                print(f"---- {log} (last 25 of {len(lines)} lines)")
                print("".join(lines[-25:]), end="")
            print(f"---- kept {self.dir}")


def main():
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--node", required=True, help="oeme-node")
    parser.add_argument("--config", required=True, help="oeme-config")
    parser.add_argument("--load", required=True, help="oeme-load")
    parser.add_argument("--rate", type=int, default=2000, help="commands a second")
    parser.add_argument("--users", type=int, default=20, help="accounts, one session each")
    parser.add_argument("--seconds", type=int, default=40, help="the load's length")
    parser.add_argument("--keep", action="store_true", help="keep the folder after a pass")
    args = parser.parse_args()
    # The processes run in the cluster's folder: a path given from here must still lead there.
    args.node, args.config, args.load = (os.path.abspath(p) for p in (args.node, args.config, args.load))
    run = Run(args)
    passed = False
    try:
        run.main()
        passed = True
    except (Failed, OSError, subprocess.SubprocessError) as e:
        run.say(f"FAILED: {e}")
    finally:
        run.cleanup(passed)
    return 0 if passed else 1


if __name__ == "__main__":
    sys.exit(main())
