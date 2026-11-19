"""Local end-to-end check: broker + SuperLink + hub adapter + 2 x (spoke adapter + SuperNode), then a real flwr run.
Needs message-broker and flwr==1.43.0 installed in the interpreter that runs this (pip install -e ../message-broker[e2e]).
With BROKER_URL (e.g. https://broker.example.org) and MASTER_SECRET set, it uses that deployed broker instead of
starting a local one."""

import asyncio
import json
import os
import shutil
import socket
import subprocess
import sys
import tempfile
from pathlib import Path

from message_broker import Launcher

ROOT = Path(__file__).resolve().parent.parent
BIN = Path(sys.executable).parent
REMOTE = os.environ.get("BROKER_URL")
MASTER = os.environ["MASTER_SECRET"] if REMOTE else "master-secret"
N = 2
procs: list[subprocess.Popen] = []


def free_port() -> int:
    with socket.socket() as s:
        s.bind(("127.0.0.1", 0))
        return s.getsockname()[1]


async def until_up(port: int, timeout: float = 30) -> None:
    for _ in range(int(timeout / 0.2)):
        try:
            _, w = await asyncio.open_connection("127.0.0.1", port)
            w.close()
            return
        except OSError:
            await asyncio.sleep(0.2)
    raise SystemExit(f"nothing listening on {port}")


def spawn(*cmd, **env) -> subprocess.Popen:
    p = subprocess.Popen(cmd, env={**os.environ, "PATH": f"{BIN}{os.pathsep}{os.environ['PATH']}", **env})
    procs.append(p)
    return p


async def main() -> None:
    home = tempfile.mkdtemp()
    adapter = [sys.executable, "-m", "message_broker.adapters.flower"]
    try:
        url = REMOTE
        if not REMOTE:
            port = free_port()
            spawn(sys.executable, "-m", "message_broker.broker", MASTER_SECRET=MASTER, PORT=str(port))
            await until_up(port)
            url = f"http://127.0.0.1:{port}"

        async with Launcher(url, MASTER, ["hub"] + [f"c{i}" for i in range(N)]) as launch:
            lport = free_port()
            Path(home, "config.toml").write_text(
                f'[superlink]\ndefault = "poc"\n\n[superlink.poc]\naddress = "127.0.0.1:{lport}"\ninsecure = true\n')
            env = {"FLWR_HOME": home}
            spawn(str(BIN / "flower-superlink"), "--insecure", "--port", str(lport),
                  "--disable-runtime-dependency-installation", **env)
            await until_up(lport)
            adapters = [spawn(*adapter, "hub", BROKER_URL=launch.connection_string("hub"),
                              SUPERLINK=f"http://127.0.0.1:{lport}")]
            for i in range(N):
                aport = free_port()
                adapters.append(spawn(*adapter, "spoke", BROKER_URL=launch.connection_string(f"c{i}"),
                                      LISTEN_PORT=str(aport)))
                await until_up(aport)
                spawn(str(BIN / "flower-supernode"), "--insecure", "--superlink", f"127.0.0.1:{aport}",
                      "--node-config", f"partition-id={i} num-partitions={N}", "--port", str(free_port()), **env)

            await launch.wait_joined(timeout=60)
            print("hub and both clients joined", flush=True)

            r = await asyncio.to_thread(subprocess.run, [str(BIN / "flwr"), "run", str(ROOT / "app"), "poc", "--stream"],
                                        env={**os.environ, **env}, timeout=300)
            assert r.returncode == 0, "flwr run failed"
            print(json.dumps(await launch.client.stats(launch.sid, launch.admin)))

        # leaving the `async with` revoked the session: every adapter must notice and exit cleanly
        codes = [await asyncio.to_thread(p.wait, 15) for p in adapters]
        assert codes == [0] * (1 + N), codes
        print("SMOKE TEST PASSED")
    finally:
        for p in procs:
            p.terminate()
        shutil.rmtree(home, ignore_errors=True)


asyncio.run(main())
