"""Local end-to-end check of run.py's server role against a real broker, SuperLink, wrapper and
SuperNodes, with a mock Galaxy API standing in for the two remote Galaxies.
Needs message-broker and flwr==1.43.0 installed in the interpreter that runs this (pip install -e ../message-broker[e2e]).
With BROKER_URL and MASTER_SECRET set, it uses that deployed broker instead of starting a local one."""

import json
import os
import re
import shutil
import signal
import subprocess
import sys
import tempfile
import threading
import time
import zipfile
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
BIN = Path(sys.executable).parent
os.environ["PATH"] = f"{BIN}{os.pathsep}{os.environ['PATH']}"  # run.py starts flwr and flower-* by name
GPORT = 19090
REMOTE = os.environ.get("BROKER_URL")
BROKER, MASTER = (REMOTE, os.environ["MASTER_SECRET"]) if REMOTE else ("http://127.0.0.1:18080", "master-secret")
VERSION = "0.4.0"

remote_version, job_state = VERSION, "running"  # knobs the cases below turn
nodes: dict[str, subprocess.Popen] = {}  # mock job id -> its process
deleted: list[str] = []
uploads: list[bytes] = []  # app zip uploads the mock received
app_zip_path = str(ROOT / "demos/cpu_synthetic/app.zip")  # what the mock "staged" for the server job
server_dir = tempfile.mkdtemp()
server_log = server_dir + "/server.log"  # where the mock's server job writes its log
server_results = server_dir + "/results"  # and its result files


def kill(p: subprocess.Popen) -> None:
    """SIGTERM a job's whole process tree, as cancelling a Galaxy job does. A job that already exited is fine."""
    try:
        os.killpg(p.pid, signal.SIGTERM)
    except OSError:
        pass


class MockGalaxy(BaseHTTPRequestHandler):
    def reply(self, obj):
        body = json.dumps(obj).encode()
        self.send_response(200)
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def do_GET(self):
        if "/api/tools/" in self.path:
            return self.reply({"version": remote_version})
        if "/api/datasets/" in self.path:  # "r:<file>" is a result file, "d" the log
            did = self.path.split("?")[0].split("/api/datasets/")[1].removesuffix("/display")
            if did == "app":
                return self.reply({"state": "ok"})
            if did == "d":
                return self.reply_text(Path(server_log).read_text())
            f = Path(server_results) / did[2:]
            if self.path.split("?")[0].endswith("/display"):
                return self.reply_bytes(f.read_bytes())
            return self.reply({"name": f.stem, "extension": f.suffix[1:]})
        jid = self.path.split("?")[0].rsplit("/", 1)[1]
        if jid == "server" and job_state == "running":  # the server job is a real process; "ok" once it exits cleanly
            rc = nodes["server"].poll()
            found = {f"__new_primary_file_{f.stem}|{f.stem}__": {"id": f"r:{f.name}"} for f in Path(server_results).glob("*")}
            return self.reply({"state": "running" if rc is None else "ok" if rc == 0 else "error", "outputs": {"log": {"id": "d"}, **found}})
        self.reply({"state": job_state})

    def reply_text(self, text):
        self.reply_bytes(text.encode())

    def reply_bytes(self, body):
        self.send_response(200)
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def do_POST(self):
        raw = self.rfile.read(int(self.headers["Content-Length"]))
        body = {} if self.path == "/api/tools/fetch" else json.loads(raw or b"{}")
        if self.path == "/api/histories":
            return self.reply({"id": "h"})
        if self.path == "/api/tools/fetch":  # multipart app zip upload: keep the bytes
            uploads.append(raw)
            return self.reply({"outputs": [{"id": "app"}]})
        i = body["inputs"]  # POST /api/tools: stand in for the remote server or client job
        if i["mode|role"] == "server":
            nodes["server"] = subprocess.Popen([
                sys.executable, str(ROOT / "galaxy/run.py"), "server", "--timeout-min", "1", "--log", server_log,
                "--results", server_results, "--run-config", i["mode|run_config"]]
                + (["--app-zip", app_zip_path] if "mode|app_zip" in i else []),
                env={**os.environ, "ADMIN_URL": i["mode|admin_url"], "FLOWER_APP": str(ROOT / "app")},
                start_new_session=True)
            return self.reply({"jobs": [{"id": "server"}]})
        jid = f"job{i['mode|partition_id']}"
        nodes[jid] = subprocess.Popen([  # a real `run.py client`: spoke adapter + SuperNode
            sys.executable, str(ROOT / "galaxy/run.py"), "client", "--tool-id", "t", "--tool-version", VERSION,
            "--connection", i["mode|connection"], "--server-version", i["mode|server_version"],
            "--partition-id", str(i["mode|partition_id"]), "--num-partitions", str(i["mode|num_partitions"]),
            "--seed", str(i["mode|seed"])] + (["--data", __file__] if "mode|data" in i else []), start_new_session=True)
        self.reply({"jobs": [{"id": jid}]})

    def do_DELETE(self):
        jid = self.path.rsplit("/", 1)[1]
        deleted.append(jid)
        kill(nodes[jid])
        self.reply(True)

    def log_message(self, *a):
        pass


def run_launcher(csv_path: str, log: str, as_role: str, *extra: str) -> subprocess.CompletedProcess:
    env = {**os.environ, "MASTER_SECRET": MASTER, "FLOWER_APP": str(ROOT / "app")}
    return subprocess.run([sys.executable, str(ROOT / "galaxy/run.py"), "launch", "--as", as_role, "--tool-id", "t",
                           "--tool-version", VERSION, "--broker", BROKER, "--clients", csv_path,
                           "--timeout-min", "1", "--log", log, *extra], env=env, capture_output=True, text=True, timeout=400)


def main() -> None:
    global remote_version, job_state
    tmp = tempfile.mkdtemp()
    csv_path = f"{tmp}/clients.csv"
    Path(csv_path).write_text(f"http://127.0.0.1:{GPORT}/,key-a,client,ds1\n\nhttp://127.0.0.1:{GPORT},key-b,client\n")
    srv = ThreadingHTTPServer(("127.0.0.1", GPORT), MockGalaxy)
    threading.Thread(target=srv.serve_forever, daemon=True).start()
    broker = None if REMOTE else subprocess.Popen([sys.executable, "-m", "message_broker.broker"], env={
        **os.environ, "MASTER_SECRET": MASTER, "PORT": BROKER.rsplit(":", 1)[1]})
    time.sleep(1)
    try:
        remote_version = "0.0.9"  # case 1: version skew aborts before anything is launched
        r = run_launcher(csv_path, f"{tmp}/log", "server")
        assert r.returncode != 0 and f"need {VERSION}" in r.stderr and not nodes, r.stderr

        remote_version, job_state = VERSION, "error"  # case 2: a client job dies -> cancel everything
        r = run_launcher(csv_path, f"{tmp}/log", "server")
        assert r.returncode != 0 and "is error" in r.stderr, r.stderr
        assert sorted(deleted) == ["job0", "job1"], deleted

        job_state, deleted[:] = "running", []  # case 3: happy path
        r = run_launcher(csv_path, f"{tmp}/log", "server", "--results", f"{tmp}/results3", "--run-config", "num-server-rounds=2")
        assert r.returncode == 0, r.stdout[-2000:] + r.stderr[-2000:]
        assert Path(f"{tmp}/results3/final_model.npz").exists(), "the app did not write its result file"
        assert "[ROUND 2/2]" in Path(f"{tmp}/log").read_text(), "run config override not applied"
        assert "all clients joined" in r.stdout and re.search("Strategy execution finished", Path(f"{tmp}/log").read_text())
        assert sorted(deleted) == ["job0", "job1"], deleted  # clients cancelled at the end

        # case 4: this job is a client; the server is a separate job (a real `run.py server`) on the server row
        deleted[:] = []
        csv2 = f"{tmp}/clients2.csv"
        Path(csv2).write_text(f"http://127.0.0.1:{GPORT},key-s,server\nhttp://127.0.0.1:{GPORT},key-a,client\n")
        r = run_launcher(csv2, f"{tmp}/log2", "client", "--results", f"{tmp}/results4", "--run-config", "num-server-rounds=1")
        assert (Path(f"{tmp}/results4/final_model.npz")).exists(), "result file was not transferred"
        assert r.returncode == 0, r.stdout[-2000:] + r.stderr[-2000:]
        assert "Strategy execution finished" in Path(f"{tmp}/log2").read_text(), "launcher did not copy the server log"
        assert sorted(deleted) == ["job0", "server"], deleted
        # cases 5 and 6: the demo app zip, with this job as the server and as a client (the zip is uploaded to the server)
        subprocess.run([str(ROOT / "demos/cpu_synthetic/build_zip.sh")], check=True)
        zip_args = ("--app-zip", app_zip_path, "--run-config", "num-server-rounds=3")
        shutil.rmtree(server_results, ignore_errors=True)
        r = run_launcher(csv_path, f"{tmp}/log5", "server", "--results", f"{tmp}/results5", *zip_args)
        assert r.returncode == 0, r.stdout[-2000:] + r.stderr[-2000:]
        assert Path(f"{tmp}/results5/metrics.json").exists() and "final accuracy" in Path(f"{tmp}/log5").read_text()
        assert not uploads, "a server launcher must not upload the zip"

        deleted[:] = []
        shutil.rmtree(server_results, ignore_errors=True)
        r = run_launcher(csv2, f"{tmp}/log6", "client", "--results", f"{tmp}/results6", *zip_args)
        assert r.returncode == 0, r.stdout[-2000:] + r.stderr[-2000:]
        assert len(uploads) == 1 and b"cpu_synthetic" in uploads[0], "the app zip was not uploaded"
        assert Path(f"{tmp}/results6/metrics.json").exists() and "final accuracy" in Path(f"{tmp}/log6").read_text()

        # case 7: a bad zip fails before any job starts
        bad = f"{tmp}/bad.zip"
        with zipfile.ZipFile(bad, "w") as z:
            z.writestr("readme.txt", "no app here")
        started = len(nodes)
        r = run_launcher(csv2, f"{tmp}/log7", "client", "--app-zip", bad)
        assert r.returncode != 0 and "exactly one pyproject.toml" in r.stderr and len(nodes) == started, r.stderr
        print("E2E TEST PASSED")
    finally:
        if broker:
            broker.terminate()
        for p in nodes.values():
            kill(p)


main()
