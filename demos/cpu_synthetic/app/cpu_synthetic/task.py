"""Synthetic data and a numpy logistic regression."""

import numpy as np


def make_data(seed: int, partition_id: int, n: int, dim: int):
    """Same ground truth for every client (from seed), different samples per client (from partition_id)."""
    w = np.random.default_rng(seed).normal(size=dim)
    rng = np.random.default_rng([seed, partition_id + 1])
    x = rng.normal(size=(n, dim))
    y = (x @ w + 0.5 * rng.normal(size=n) > 0).astype(float)
    k = n * 4 // 5  # train/test split
    return x[:k], y[:k], x[k:], y[k:]


def predict(params, x):
    w, b = params
    return 1 / (1 + np.exp(-(x @ w + b[0])))


def train(params, x, y, lr: float, epochs: int):
    w, b = params[0].copy(), params[1].copy()
    for _ in range(epochs):  # full-batch gradient descent
        err = predict((w, b), x) - y
        w -= lr * x.T @ err / len(y)
        b -= lr * err.mean()
    return [w, b]


def evaluate(params, x, y):
    p = np.clip(predict(params, x), 1e-9, 1 - 1e-9)
    loss = float(-(y * np.log(p) + (1 - y) * np.log(1 - p)).mean())
    return loss, float(((p > 0.5) == y).mean())
