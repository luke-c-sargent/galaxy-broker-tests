"""Run a federated test from local/test_run.yml: write the clients CSV, check the tool on each Galaxy, run `run.py launch`
(from this checkout, or from the pushed image with --image), and check that the app wrote result files.

  python demos/run_test.py [--config local/test_run.yml] [--image] [--dry-run]
"""

import argparse
import csv
import json
import os
import shlex
import subprocess
import sys
import tempfile
import time
import urllib.error
import urllib.request
from pathlib import Path

import yaml

ROOT = Path(__file__).resolve().parent.parent


def val(d: dict, key: str, required: bool = True):
    """d[key], or the environment variable named by d[key + '_env']."""
    if key in d:
        return d[key]
    if key + "_env" in d:
        if d[key + "_env"] not in os.environ:
            sys.exit(f"environment variable {d[key + '_env']} (for {key}) is not set")
        return os.environ[d[key + "_env"]]
    if required:
        sys.exit(f"config: {key} (or {key}_env) is required")


def load(path: str) -> dict:
    cfg = yaml.safe_load(Path(path).read_text())
    for k in ("broker_url", "tool_id", "tool_version", "launch_as", "galaxies"):
        if k not in cfg:
            sys.exit(f"config: {k} is required")
    cfg["tool_version"] = str(cfg["tool_version"])
    cfg["broker_secret"] = val(cfg, "broker_secret")
    rows = []
    for g in cfg["galaxies"]:
        role = g.get("role")
        if role not in ("client", "server") or "url" not in g:
            sys.exit(f"config: each galaxy needs url and role client|server, got {g.get('name', g)}")
        if g.get("dataset_id") and role != "client":
            sys.exit("config: only a client can have a dataset_id")
        rows.append({**g, "api_key": val(g, "api_key"), "url": g["url"].rstrip("/")})
    servers = sum(r["role"] == "server" for r in rows)
    if cfg["launch_as"] not in ("server", "client") or servers != (cfg["launch_as"] == "client"):
        sys.exit("config: launch_as is server or client; a server row exists exactly when launch_as is client")
    if not any(r["role"] == "client" for r in rows):
        sys.exit("config: at least one client row")
    cfg["galaxies"] = rows
    return cfg


def preflight(cfg: dict) -> None:
    bad = []
    for g in cfg["galaxies"]:
        req = urllib.request.Request(f"{g['url']}/api/tools/{cfg['tool_id']}?tool_version={cfg['tool_version']}",
                                     headers={"x-api-key": g["api_key"]})
        try:
            got = json.load(urllib.request.urlopen(req, timeout=30)).get("version")
            ok = got == cfg["tool_version"]
            print(f"  {g.get('name', g['url'])}: tool {got}" + ("" if ok else f", need {cfg['tool_version']}"))
        except (urllib.error.URLError, ValueError) as e:
            ok = False
            print(f"  {g.get('name', g['url'])}: {e}")
        if not ok:
            bad.append(g.get("name", g["url"]))
    if bad:
        sys.exit(f"tool check failed on: {', '.join(bad)}; nothing launched")


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--config", default=str(ROOT / "local/test_run.yml"))
    ap.add_argument("--image", action="store_true", help="run the tool image with docker instead of this checkout")
    ap.add_argument("--dry-run", action="store_true", help="validate and print the command, run nothing")
    a = ap.parse_args()
    cfg = load(a.config)

    zip_path = None
    if cfg.get("app_zip"):
        zip_path = (ROOT / cfg["app_zip"]).resolve()
        build = zip_path.parent / "build_zip.sh"
        if build.exists() and not a.dry_run:
            subprocess.run([str(build)], check=True)
        if not zip_path.exists() and not a.dry_run:
            sys.exit(f"app_zip {zip_path} does not exist")

    out = ROOT / "local/runs" / time.strftime("%Y%m%d-%H%M%S")
    fd, csv_path = tempfile.mkstemp(suffix=".csv")  # mode 600: it holds API keys
    with os.fdopen(fd, "w", newline="") as f:
        csv.writer(f).writerows([g["url"], g["api_key"], g["role"], *([g["dataset_id"]] if g.get("dataset_id") else [])]
                                for g in cfg["galaxies"])
    redacted = {**cfg, "broker_secret": "***", "galaxies": [{**g, "api_key": "***"} for g in cfg["galaxies"]]}

    run_args = ["launch", "--as", cfg["launch_as"], "--tool-id", cfg["tool_id"], "--tool-version", cfg["tool_version"],
                "--broker", cfg["broker_url"], "--timeout-min", str(cfg.get("timeout_min", 15))]
    if cfg.get("run_config"):
        run_args += ["--run-config", cfg["run_config"]]
    env = {**os.environ, "MASTER_SECRET": cfg["broker_secret"]}
    if a.image:
        image = cfg.get("image", f"quay.io/sargentl/flower-broker-tool:{cfg['tool_version']}")
        mounts = ["-v", f"{csv_path}:/in/clients.csv:ro", "-v", f"{out}:/out"]
        if zip_path:
            mounts += ["-v", f"{zip_path}:/in/app.zip:ro"]
        cmd = ["docker", "run", "--rm", "--pull", "always", "--platform", "linux/amd64", "-e", "MASTER_SECRET", *mounts,
               image, "python", "/opt/flower/run.py", *run_args, "--clients", "/in/clients.csv", "--results", "/out/results",
               "--log", "/out/flower.log", *(["--app-zip", "/in/app.zip"] if zip_path else [])]
    else:
        env["FLOWER_APP"] = str(ROOT / "app")
        env["PATH"] = f"{Path(sys.executable).parent}{os.pathsep}{env['PATH']}"  # flower-superlink must match this interpreter's flwr
        cmd = [sys.executable, str(ROOT / "galaxy/run.py"), *run_args, "--clients", csv_path, "--results", str(out / "results"),
               "--log", str(out / "flower.log"), *(["--app-zip", str(zip_path)] if zip_path else [])]

    print("tool check:")
    if not a.dry_run:
        preflight(cfg)
    if a.dry_run:
        print("command:", shlex.join(cmd), "\nclients csv:\n" + "\n".join(",".join(["***" if i == 1 else c for i, c in enumerate(r)])
                                                                       for r in csv.reader(open(csv_path))))
        os.unlink(csv_path)
        return
    out.mkdir(parents=True)
    (out / "config.yml").write_text(yaml.safe_dump(redacted))
    try:
        rc = subprocess.run(cmd, env=env).returncode
    finally:
        os.unlink(csv_path)
    results = sorted(p.name for p in (out / "results").glob("*")) if (out / "results").exists() else []
    print(f"\nrun {'failed' if rc else 'finished'} (exit {rc}); output in {out}\nresult files: {results or 'none'}")
    metrics = out / "results/metrics.json"
    if metrics.exists():
        rounds = json.loads(metrics.read_text())
        print("final round metrics:", rounds[max(rounds, key=int)])
    sys.exit(rc or (0 if results else "the run produced no result files"))


if __name__ == "__main__":
    main()
