"""Client side: generate this client's synthetic data, train and evaluate locally."""

from flwr.app import ArrayRecord, Context, Message, MetricRecord, RecordDict
from flwr.clientapp import ClientApp

from cpu_synthetic.task import evaluate as eval_model, make_data, train as train_model

app = ClientApp()


def _data(context: Context):
    nc, rc = context.node_config, context.run_config  # partition-id and seed come from the Galaxy tool
    return make_data(int(nc["seed"]), int(nc["partition-id"]), int(rc["n-samples"]), int(rc["n-features"]))


@app.train()
def train(msg: Message, context: Context):
    x, y, _, _ = _data(context)
    params = train_model(msg.content["arrays"].to_numpy_ndarrays(), x, y,
                         float(context.run_config["lr"]), int(context.run_config["local-epochs"]))
    loss, acc = eval_model(params, x, y)
    content = RecordDict({"arrays": ArrayRecord(params),
                          "metrics": MetricRecord({"train_loss": loss, "num-examples": len(y)})})
    return Message(content=content, reply_to=msg)


@app.evaluate()
def evaluate(msg: Message, context: Context):
    _, _, x, y = _data(context)
    loss, acc = eval_model(msg.content["arrays"].to_numpy_ndarrays(), x, y)
    return Message(content=RecordDict({"metrics": MetricRecord({"loss": loss, "accuracy": acc, "num-examples": len(y)})}),
                   reply_to=msg)
