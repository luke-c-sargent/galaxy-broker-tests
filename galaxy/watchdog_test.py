"""Self-check for run.py's Galaxy-read retries and process stopping (no broker or Flower needed)."""

import subprocess
import threading
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

import run

jobs = []  # status codes /api/jobs/* answers with, in order


class Stub(BaseHTTPRequestHandler):
    def do_GET(self):
        code = jobs.pop(0)
        body = b'{"state": "running"}'
        self.send_response(code)
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def log_message(self, *a):
        pass


run.BEAT_S = 0.2
srv = ThreadingHTTPServer(("127.0.0.1", 0), Stub)
threading.Thread(target=srv.serve_forever, daemon=True).start()
base = f"http://127.0.0.1:{srv.server_port}"

jobs[:] = [502, 502, 200]  # a flaky Galaxy is tolerated
assert run.job_state(base, "k", "j") == "running"
jobs[:] = [502] * run.MAX_MISSES  # a dead one ends the run
try:
    run.job_state(base, "k", "j")
    raise AssertionError("expected SystemExit")
except SystemExit:
    pass

p = subprocess.Popen(["sleep", "30"])  # an adapter exiting takes the other processes with it
other = subprocess.Popen(["sleep", "30"])
run.stop_when_exits(p, [p, other])
p.terminate()
assert other.wait(5) != 0

assert run.split_url(run.conn_url("https://b.example:8443", "sid", "a/b")) == ("https://b.example:8443", "sid", "a/b")
print("ok")
