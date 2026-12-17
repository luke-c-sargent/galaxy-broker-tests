"""Server side: FedAvg over the clients, then write the model and metrics into result-dir."""

import json
from pathlib import Path

import numpy as np
from flwr.app import ArrayRecord, Context
from flwr.serverapp import Grid, ServerApp
from flwr.serverapp.strategy import FedAvg

app = ServerApp()


@app.main()
def main(grid: Grid, context: Context) -> None:
    rc = context.run_config
    init = [np.zeros(int(rc["n-features"])), np.zeros(1)]
    result = FedAvg().start(grid=grid, initial_arrays=ArrayRecord(init), num_rounds=int(rc["num-server-rounds"]))

    out = Path(rc["result-dir"])
    np.savez(out / "final_model.npz", *result.arrays.to_numpy_ndarrays())
    rounds = {r: dict(m) for r, m in result.evaluate_metrics_clientapp.items()}
    (out / "metrics.json").write_text(json.dumps(rounds, indent=2))
    acc = rounds[max(rounds)]["accuracy"]
    print(f"final accuracy {acc:.3f}")
    if acc < float(rc["min-accuracy"]):  # makes the demo fail loudly when training is broken
        raise SystemExit(f"final accuracy {acc:.3f} is below min-accuracy {rc['min-accuracy']}")
