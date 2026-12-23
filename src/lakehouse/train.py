"""The consumer of the features: will a customer buy again in the next 90 days?

The model and the baseline are both chosen on the validation cutoff. The test cutoff is scored once, at the
end, after refitting on train and validation.
"""

from __future__ import annotations

from dataclasses import dataclass
from pathlib import Path
from typing import Any

import duckdb
import numpy as np
from numpy.typing import NDArray
from sklearn.ensemble import HistGradientBoostingClassifier
from sklearn.linear_model import LogisticRegression
from sklearn.metrics import average_precision_score, brier_score_loss, roc_auc_score
from sklearn.pipeline import make_pipeline
from sklearn.preprocessing import FunctionTransformer, StandardScaler

Floats = NDArray[np.float64]

FEATURES = (
    "recency_days",
    "first_order_days",
    "orders_30d",
    "orders_90d",
    "orders_180d",
    "products_180d",
    "cancellations_180d",
    "net_revenue_180d",
)
# Simple rules a shop could use without a model: rank customers by one column. -1 means lower is better.
BASELINES = {"most_recent_order": ("recency_days", -1.0), "most_orders": ("orders_180d", 1.0)}
SPLITS = ("train", "validation", "test")
SEED = 20261224


class TrainingError(RuntimeError):
    """The training table cannot be used."""


@dataclass(frozen=True)
class Split:
    x: Floats
    y: Floats


def load(gold: Path) -> dict[str, Split]:
    columns = ", ".join(f"CAST({name} AS DOUBLE)" for name in FEATURES)
    query = (
        f"SELECT {columns}, CAST(bought_again AS DOUBLE) FROM training_set"  # noqa: S608 - fixed names
        " WHERE split = ? ORDER BY cutoff, customer_id"
    )
    with duckdb.connect(str(gold), read_only=True) as db:
        tables = {
            split: np.array(db.execute(query, [split]).fetchall(), dtype=np.float64).reshape(
                -1, len(FEATURES) + 1
            )
            for split in SPLITS
        }
    return {split: Split(table[:, :-1], table[:, -1]) for split, table in tables.items()}


def evaluate(splits: dict[str, Split], resamples: int = 1000) -> dict[str, Any]:
    for name in SPLITS:
        if len(np.unique(splits[name].y)) != 2:
            raise TrainingError(f"the {name} split needs customers of both kinds")
    train, validation, test = (splits[name] for name in SPLITS)
    model_scores = {
        name: float(roc_auc_score(validation.y, _fit_and_score(name, train, validation.x)))
        for name in ("logistic_regression", "gradient_boosting")
    }
    baseline_scores = {
        name: float(roc_auc_score(validation.y, _rule(name, validation.x))) for name in BASELINES
    }
    chosen_model = max(model_scores, key=lambda name: model_scores[name])
    chosen_baseline = max(baseline_scores, key=lambda name: baseline_scores[name])

    known = Split(np.vstack([train.x, validation.x]), np.concatenate([train.y, validation.y]))
    predicted = _fit_and_score(chosen_model, known, test.x)
    result = _compare(test.y, predicted, _rule(chosen_baseline, test.x), float(known.y.mean()), resamples)
    return {
        "question": "does the customer buy again within 90 days after the cutoff?",
        "rows": {name: len(splits[name].y) for name in SPLITS},
        "validation": {"roc_auc": _rounded({**model_scores, **baseline_scores})},
        "chosen_model": chosen_model,
        "chosen_baseline": chosen_baseline,
        "test": result,
        "model_beats_baseline": result["difference"]["roc_auc_ci95"][0] > 0,
    }


def _fit_and_score(name: str, train: Split, x: Floats) -> Floats:
    if name == "logistic_regression":
        squash = FunctionTransformer(lambda values: np.sign(values) * np.log1p(np.abs(values)))
        model = make_pipeline(squash, StandardScaler(), LogisticRegression(max_iter=1000))
    else:
        model = HistGradientBoostingClassifier(max_iter=100, learning_rate=0.05, random_state=SEED)
    model.fit(train.x, train.y)
    return np.asarray(model.predict_proba(x)[:, 1], dtype=np.float64)


def _rule(name: str, x: Floats) -> Floats:
    column, sign = BASELINES[name]
    return np.asarray(sign * x[:, FEATURES.index(column)], dtype=np.float64)


def _compare(y: Floats, model: Floats, rule: Floats, past_rate: float, resamples: int) -> dict[str, Any]:
    """Test scores with 95% bootstrap intervals over customers. Each customer appears once in the test."""
    rng = np.random.default_rng(SEED)
    samples: list[tuple[float, float]] = []
    while len(samples) < resamples:
        pick = rng.integers(0, len(y), len(y))
        if len(np.unique(y[pick])) == 2:
            samples.append((roc_auc_score(y[pick], model[pick]), roc_auc_score(y[pick], rule[pick])))
    scores = np.array(samples)
    difference = scores[:, 0] - scores[:, 1]

    def summary(score: Floats, resampled: Floats) -> dict[str, Any]:
        return {
            "roc_auc": round(float(roc_auc_score(y, score)), 4),
            "roc_auc_ci95": _interval(resampled),
            "average_precision": round(float(average_precision_score(y, score)), 4),
        }

    return {
        "share_who_bought_again": round(float(y.mean()), 4),
        "model": {
            **summary(model, scores[:, 0]),
            "average_predicted_share": round(float(model.mean()), 4),
            "brier": round(float(brier_score_loss(y, model)), 4),
            "brier_if_everyone_gets_the_past_rate": round(float(np.mean((y - past_rate) ** 2)), 4),
        },
        "baseline": summary(rule, scores[:, 1]),
        "difference": {
            "roc_auc": round(float(roc_auc_score(y, model) - roc_auc_score(y, rule)), 4),
            "roc_auc_ci95": _interval(difference),
        },
    }


def _interval(values: Floats) -> list[float]:
    return [round(float(value), 4) for value in np.percentile(values, [2.5, 97.5])]


def _rounded(values: dict[str, float]) -> dict[str, float]:
    return {name: round(value, 4) for name, value in values.items()}
