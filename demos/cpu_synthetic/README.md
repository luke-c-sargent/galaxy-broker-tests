# CPU synthetic demo

Federated logistic regression on generated data, numpy only. The current tool image runs it as is.

- `app/` the Flower app. Every client generates its own data from the run's `seed` and its `partition-id`.
- `build_zip.sh` builds `app.zip`, the tool's "Flower app" input.
- `clients.example.csv` the "Galaxies" input: `endpoint,api_key,role[,dataset_id]`. Copy it, fill in real keys, do not commit it.

## Run
1. Install `flower_broker_federation` 0.4.0 on every Galaxy in the CSV (the image must be pulled fresh).
2. Upload `app.zip` to the launcher's Galaxy (datatype `zip`) and the CSV (datatype `csv` or `txt`).
3. Launch the tool as server (CSV: client rows only) or as client (CSV: one `server` row, plus the other clients).
4. Inputs: broker URL, master secret, the CSV, the zip, and optionally the run config
   `num-server-rounds=5 local-epochs=5 lr=0.5 n-samples=500 min-accuracy=0.8`.

Results: `final_model.npz` and `metrics.json` become history datasets. The run fails if the final
accuracy is below `min-accuracy`. With the zip, a client launcher uploads it to the server Galaxy.

Local check without Galaxy: `python galaxy/e2e_test.py` (needs flwr 1.43 and the message-broker package).
