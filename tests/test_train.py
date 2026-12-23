from __future__ import annotations

import duckdb
import numpy as np
import pytest

from lakehouse.train import FEATURES, TrainingError, evaluate, load


def make_gold(path, *, signal=True, flip_test_labels=False, rows=400):
    """Synthetic customers: with `signal`, both recent and frequent buyers tend to come back."""
    rng = np.random.default_rng(7)
    table = []
    for split, cutoff in [("train", "2010-06-01"), ("validation", "2011-06-01"), ("test", "2011-09-01")]:
        for number in range(rows):
            recency, orders = int(rng.integers(1, 180)), int(rng.integers(1, 12))
            score = (90 - recency) / 45 + (orders - 6) / 3 if signal else 0.0
            label = int(rng.random() < 1 / (1 + np.exp(-score)))
            if flip_test_labels and split == "test":
                label = 1 - label
            table.append((f"{number}", cutoff, split, recency, 100, 1, 1, orders, 5, 0, 50.0, label))
    with duckdb.connect(str(path)) as db:
        columns = ", ".join(f"{name} DOUBLE" for name in FEATURES)
        db.execute(
            f"CREATE TABLE training_set (customer_id VARCHAR, cutoff TIMESTAMP, split VARCHAR, {columns},"
            " bought_again INTEGER)"
        )
        db.executemany(f"INSERT INTO training_set VALUES ({', '.join('?' * 12)})", table)
    return path


def test_the_model_beats_the_best_single_feature_when_two_features_matter(tmp_path):
    report = evaluate(load(make_gold(tmp_path / "g.duckdb")), resamples=200)
    assert report["test"]["difference"]["roc_auc_ci95"][0] > 0
    assert report["model_beats_baseline"] is True
    assert report["rows"] == {"train": 400, "validation": 400, "test": 400}
    assert 0 < report["test"]["model"]["average_predicted_share"] < 1


def test_noise_is_not_reported_as_an_improvement(tmp_path):
    report = evaluate(load(make_gold(tmp_path / "g.duckdb", signal=False)), resamples=200)
    assert report["model_beats_baseline"] is False
    low, high = report["test"]["model"]["roc_auc_ci95"]
    assert low < 0.5 < high


def test_test_labels_do_not_influence_any_choice(tmp_path):
    normal = evaluate(load(make_gold(tmp_path / "a.duckdb")), resamples=50)
    flipped = evaluate(load(make_gold(tmp_path / "b.duckdb", flip_test_labels=True)), resamples=50)
    for key in ("chosen_model", "chosen_baseline", "validation"):
        assert normal[key] == flipped[key]
    assert flipped["test"]["model"]["roc_auc"] == pytest.approx(1 - normal["test"]["model"]["roc_auc"])


def test_the_report_is_the_same_every_time(tmp_path):
    rows = load(make_gold(tmp_path / "g.duckdb"))
    assert evaluate(rows, resamples=50) == evaluate(rows, resamples=50)


def test_a_missing_split_is_an_error(tmp_path):
    path = make_gold(tmp_path / "g.duckdb")
    with duckdb.connect(str(path)) as db:
        db.execute("DELETE FROM training_set WHERE split = 'test'")
    with pytest.raises(TrainingError, match="test"):
        evaluate(load(path), resamples=50)
