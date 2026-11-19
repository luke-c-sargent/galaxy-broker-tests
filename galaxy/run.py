"""Galaxy tool entrypoint (baked into the image, so its version is the image's version).
launch: register a session with the message broker, start Flower jobs on the Galaxies in the clients file (--as server:
  also run the SuperLink, hub adapter and Flower app here; --as client: also run a SuperNode here, and a separate server
  job elsewhere).
server: run a SuperLink + hub adapter + the Flower app for a session a launcher registered (started by `launch --as client`).
client: refuse on a version mismatch, then run a spoke adapter and a SuperNode against the broker.
The launcher renews the broker lease; the other jobs stop when their adapter exits, which it does when the session ends."""

import argparse
import asyncio
import csv
import os
import secrets
import socket
import subprocess
import sys
import tempfile
import threading
import time
import zipfile
from pathlib import Path
from urllib.parse import quote, unquote, urlsplit

import httpx
from message_broker import BrokerClient, BrokerError, Launcher

# the env override exists so the local test can run outside the image
APP = Path(os.environ.get("FLOWER_APP", "/app"))  # bundled quickstart_numpy, used when no app zip is given
ADAPTER = [sys.executable, "-m", "message_broker.adapters.flower"]
BAD_JOB_STATES = {"error", "deleted", "deleting", "failed", "stopped", "paused"}
BEAT_S = float(os.environ.get("BEAT_S", 30))  # lease renewal period; the broker lease should be several times this
MAX_MISSES = 4  # consecutive failed Galaxy reads before the launcher gives up on that Galaxy
ROLES = {"server", "client"}


def read_rows(path: str) -> list[tuple[str, str, str]]:
    """CSV, no header row: endpoint,api_key,role (role is server or client)."""
    rows = []
    for row in csv.reader(open(path, newline="")):
        row = [c.strip() for c in row]
        if not any(row):
            continue
        if len(row) != 3 or not all(row) or row[2] not in ROLES:
            sys.exit(f"clients file: expected 'endpoint,api_key,role' with role server or client, got {len(row)} field(s) in a row")
        rows.append((row[0].rstrip("/"), row[1], row[2]))
    if not rows:
        sys.exit("clients file has no rows")
    return rows


def api(ep: str, key: str, method: str, path: str, **kw):
    r = httpx.request(method, f"{ep}/api{path}", headers={"x-api-key": key}, timeout=60, **kw)
    r.raise_for_status()
    return r.json()


def preflight(pairs, tool_id: str, version: str) -> None:
    bad = []
    for ep, key in pairs:
        try:
            got = api(ep, key, "GET", f"/tools/{tool_id}", params={"tool_version": version}).get("version")
        except httpx.HTTPError as e:
            bad.append(f"{ep}: {e}")
            continue
        if got != version:
            bad.append(f"{ep}: has tool version {got}, need {version}")
    if bad:
        sys.exit("version preflight failed, nothing launched:\n" + "\n".join(bad))


def start_job(ep, key, tool_id, version, inputs) -> str:
    hid = api(ep, key, "POST", "/histories", json={"name": "flower-federated"})["id"]
    out = api(ep, key, "POST", "/tools", json={
        "tool_id": tool_id, "tool_version": version, "history_id": hid, "inputs": inputs})
    return out["jobs"][0]["id"]


def job_state(ep: str, key: str, jid: str) -> str:
    """A job's state. A flaky Galaxy or proxy must not end a long run: give up after MAX_MISSES errors in a row."""
    for miss in range(1, MAX_MISSES + 1):
        try:
            return api(ep, key, "GET", f"/jobs/{jid}")["state"]
        except httpx.HTTPError as e:
            print(f"could not read job {jid} on {ep} ({miss}/{MAX_MISSES}): {e!r}", file=sys.stderr, flush=True)
            if miss < MAX_MISSES:
                time.sleep(BEAT_S / 3)
    sys.exit(f"cannot reach {ep} to read job {jid}; cancelling the run")


def stop_procs(procs: list) -> None:
    for p in procs:
        p.terminate()
    for p in procs:
        try:
            p.wait(timeout=30)
        except subprocess.TimeoutExpired:
            p.kill()


def check_jobs(jobs) -> None:
    for ep, key, jid in jobs:
        state = job_state(ep, key, jid)
        if state in BAD_JOB_STATES:
            sys.exit(f"job on {ep} is {state}; cancelling the run")


def fetch_log(ep: str, key: str, jid: str, dest: str) -> None:
    """Copy a finished job's `log` output here. Best effort: a missing log must not fail a finished run."""
    try:
        did = api(ep, key, "GET", f"/jobs/{jid}")["outputs"]["log"]["id"]
        r = httpx.get(f"{ep}/api/datasets/{did}/display", headers={"x-api-key": key}, params={"preview": "false"}, timeout=60)
        r.raise_for_status()
        Path(dest).write_text(r.text)
        print(r.text, end="", flush=True)
    except (httpx.HTTPError, KeyError) as e:
        print(f"could not fetch the server log from {ep}: {e!r}", file=sys.stderr)


def free_port() -> int:
    with socket.socket() as sock:
        sock.bind(("127.0.0.1", 0))
        return sock.getsockname()[1]


def wait_port(port: int, timeout: float = 60) -> None:
    end = time.time() + timeout
    while True:
        try:
            socket.create_connection(("127.0.0.1", port), timeout=1).close()
            return
        except OSError:
            if time.time() > end:
                sys.exit(f"nothing listening on port {port}")
            time.sleep(0.2)


def conn_url(base: str, sid: str, cred: str) -> str:
    """The connection string for a credential: scheme://<credential>@host/<session_id>."""
    return f"{urlsplit(base).scheme}://{quote(cred, safe='')}@{urlsplit(base).netloc}/{sid}"


def split_url(url: str) -> tuple[str, str, str]:
    """Inverse of conn_url: (broker base URL, session id, credential)."""
    u = urlsplit(url)
    return f"{u.scheme}://{u.netloc.rpartition('@')[2]}", u.path.strip("/"), unquote(u.username or "")


def stop_when_exits(proc: subprocess.Popen, procs: list) -> None:
    """An adapter exits when its session ends: take everything else with it."""
    def watch():
        proc.wait()
        for p in list(procs):
            if p is not proc:
                p.terminate()
    threading.Thread(target=watch, daemon=True).start()


def start_superlink(hub_url: str, procs: list) -> dict:
    """SuperLink + hub adapter; returns the env `flwr run` needs."""
    home, port = tempfile.mkdtemp(), free_port()
    Path(home, "config.toml").write_text(
        f'[superlink]\ndefault = "poc"\n\n[superlink.poc]\naddress = "127.0.0.1:{port}"\ninsecure = true\n')
    env = {**os.environ, "FLWR_HOME": home}
    procs.append(subprocess.Popen(["flower-superlink", "--insecure", "--port", str(port),
                                   "--disable-runtime-dependency-installation"], env=env))
    wait_port(port)
    hub = subprocess.Popen([*ADAPTER, "hub"], env={**env, "BROKER_URL": hub_url, "SUPERLINK": f"http://127.0.0.1:{port}"})
    procs.append(hub)
    stop_when_exits(hub, procs)
    return env


async def wait_joined(client: BrokerClient, sid: str, admin: str, timeout_min: int, check=lambda: None) -> None:
    """Block until every client node has joined; check() may sys.exit to abort."""
    deadline = time.time() + timeout_min * 60
    while True:
        if all(v["joined"] for a, v in (await client.presence(sid, admin)).items() if a != "hub"):
            break
        await asyncio.to_thread(check)
        if time.time() > deadline:
            sys.exit(f"clients did not all join within {timeout_min} minutes; cancelling the run")
        await asyncio.sleep(10)
    print("all clients joined", flush=True)


def run_app(env: dict, app_zip: str | None, log: str, procs: list) -> None:
    app = APP
    if app_zip:
        tmp = tempfile.mkdtemp()
        zipfile.ZipFile(app_zip).extractall(tmp)
        app = next(Path(tmp).rglob("pyproject.toml")).parent
    with open(log, "w") as f:
        p = subprocess.Popen(["flwr", "run", str(app), "poc", "--stream"], env=env,
                             stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True)
        procs.append(p)  # so a lapsed lease can stop it
        for line in p.stdout:
            print(line, end="", flush=True)
            f.write(line)
    if p.wait():
        sys.exit(f"flwr run exited {p.returncode}")


def supernode(conn: str, partition_id: int, num_partitions: int, seed: int, procs: list) -> tuple[subprocess.Popen, subprocess.Popen]:
    """A spoke adapter and a SuperNode pointed at it. Returns (adapter, node)."""
    port = free_port()
    adapter = subprocess.Popen([*ADAPTER, "spoke"], env={**os.environ, "BROKER_URL": conn, "LISTEN_PORT": str(port)})
    procs.append(adapter)
    wait_port(port)
    node = subprocess.Popen([
        "flower-supernode", "--insecure", "--port", str(free_port()), "--superlink", f"127.0.0.1:{port}",
        "--node-config", f"partition-id={partition_id} num-partitions={num_partitions} seed={seed}"])
    procs.append(node)
    stop_when_exits(adapter, procs)
    return adapter, node


def cancel_jobs(jobs) -> None:
    for ep, key, jid in jobs:  # clients run until cancelled
        try:
            api(ep, key, "DELETE", f"/jobs/{jid}")
        except httpx.HTTPError as e:
            print(f"could not cancel job {jid} on {ep}: {e!r}", file=sys.stderr)


async def launcher(a) -> None:
    Path(a.log).touch()  # the output must exist even if the log copy below fails
    rows = read_rows(a.clients)
    servers = [r for r in rows if r[2] == "server"]
    clients = [r for r in rows if r[2] == "client"]
    local = a.as_role == "client"  # this job is a client; the server is a separate job on the server row
    if local and len(servers) != 1:
        sys.exit(f"--as client needs exactly one server row in the clients file, got {len(servers)}")
    if not local and servers:
        sys.exit("--as server runs the server itself: the clients file must not have a server row")
    if not local and not clients:
        sys.exit("--as server needs at least one client row")
    if local and a.app_zip:
        sys.exit("--app-zip only works with --as server (the server job elsewhere uses its bundled app)")
    await asyncio.to_thread(preflight, [(ep, key) for ep, key, _ in rows], a.tool_id, a.tool_version)
    n = len(clients) + local  # the local client, if any, takes the last partition
    # the server job mints its own hub address with the admin credential, so the launcher mints it only when it is the server
    addresses = [f"c{i}" for i in range(n)] + ([] if local else ["hub"])
    procs, jobs = [], []
    try:
        async with Launcher(a.broker, os.environ["MASTER_SECRET"], addresses, renew_every=BEAT_S) as launch:
            try:
                def check() -> None:
                    if launch.gone.is_set():
                        sys.exit("the broker ended the session; cancelling the run")
                    check_jobs(jobs)

                env = None if local else start_superlink(launch.connection_string("hub"), procs)
                seed = secrets.randbelow(2**31)
                for i, (ep, key, _) in enumerate(clients):
                    jobs.append((ep, key, await asyncio.to_thread(start_job, ep, key, a.tool_id, a.tool_version, {
                        "mode|role": "client", "mode|connection": launch.connection_string(f"c{i}"),
                        "mode|server_version": a.tool_version, "mode|partition_id": i,
                        "mode|num_partitions": n, "mode|seed": seed})))
                    print(f"launched client {i} on {ep}", flush=True)

                if not local:
                    await wait_joined(launch.client, launch.sid, launch.admin, a.timeout_min, check)
                    await asyncio.to_thread(run_app, env, a.app_zip, a.log, procs)
                    return

                sep, skey, _ = servers[0]
                sjob = await asyncio.to_thread(start_job, sep, skey, a.tool_id, a.tool_version, {
                    "mode|role": "server", "mode|admin_url": conn_url(launch.base, launch.sid, launch.admin),
                    "mode|timeout_min": a.timeout_min})
                jobs.append((sep, skey, sjob))
                print(f"launched server on {sep}", flush=True)
                _, node = supernode(launch.connection_string(f"c{n - 1}"), n - 1, n, seed, procs)
                while await asyncio.to_thread(job_state, sep, skey, sjob) != "ok":
                    await asyncio.to_thread(check)
                    if node.poll() is not None:
                        sys.exit(f"local SuperNode exited with {node.returncode}; cancelling the run")
                    await asyncio.sleep(10)
                await asyncio.to_thread(fetch_log, sep, skey, sjob, a.log)
            finally:
                await asyncio.to_thread(cancel_jobs, jobs)
    finally:  # the session is revoked by now (or the lease will lapse); the processes must still stop
        await asyncio.to_thread(stop_procs, procs)


async def server(a) -> None:
    base, sid, admin = split_url(os.environ["ADMIN_URL"])
    client, procs = BrokerClient(base), []
    try:
        hub = (await client.mint(sid, admin, ["hub"]))["hub"]
        env = start_superlink(conn_url(base, sid, hub), procs)
        await wait_joined(client, sid, admin, a.timeout_min)
        await asyncio.to_thread(run_app, env, None, a.log, procs)
    finally:
        await client.close()
        await asyncio.to_thread(stop_procs, procs)


def client(a) -> None:
    if a.server_version != a.tool_version:
        sys.exit(f"tool version mismatch: server {a.server_version}, this Galaxy {a.tool_version}")
    procs = []
    try:
        adapter, node = supernode(a.connection, a.partition_id, a.num_partitions, a.seed, procs)
        rc = node.wait()
        sys.exit(0 if adapter.poll() == 0 else rc)  # the adapter exits 0 when the session ended normally
    finally:
        stop_procs(procs)


if __name__ == "__main__":
    ap = argparse.ArgumentParser()
    sub = ap.add_subparsers(dest="role", required=True)
    l = sub.add_parser("launch")
    l.add_argument("--as", dest="as_role", choices=sorted(ROLES), required=True)
    l.add_argument("--clients", required=True)
    l.add_argument("--app-zip")
    l.add_argument("--timeout-min", type=int, default=15)
    l.add_argument("--log", required=True)
    s = sub.add_parser("server")
    s.add_argument("--timeout-min", type=int, default=15)
    s.add_argument("--log", required=True)
    c = sub.add_parser("client")
    c.add_argument("--connection", required=True)
    c.add_argument("--server-version", required=True)
    c.add_argument("--partition-id", type=int, required=True)
    c.add_argument("--num-partitions", type=int, required=True)
    c.add_argument("--seed", type=int, required=True)
    l.add_argument("--broker", required=True, help="broker base URL, e.g. https://broker.example.org")
    for p in (l, c):
        p.add_argument("--tool-id", required=True)
        p.add_argument("--tool-version", required=True)
    a = ap.parse_args()
    try:
        {"launch": lambda: asyncio.run(launcher(a)), "server": lambda: asyncio.run(server(a)), "client": lambda: client(a)}[a.role]()
    except BrokerError as e:
        sys.exit(f"broker: {e}")
