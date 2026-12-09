import argparse
import json
from io import BytesIO
from pathlib import Path
from urllib.request import urlopen
from zipfile import ZipFile

import pandas as pd
from catboost import CatBoostClassifier
from sklearn.metrics import (average_precision_score, confusion_matrix,
                             f1_score, precision_score, recall_score)
from sklearn.model_selection import train_test_split

from features import SmsFeatures
from scorer import MODEL_DIR

DATA_URL = "https://archive.ics.uci.edu/static/public/228/sms+spam+collection.zip"
VERSION = "sms-bge-m3"


def load_sms(path):
    if path is None:
        with urlopen(DATA_URL, timeout=60) as response:
            path = BytesIO(response.read())
    with ZipFile(path) as archive:
        lines = archive.read("SMSSpamCollection").decode("utf-8").split("\n")
    rows = [line.split("\t", 1) for line in lines if line.strip()]
    frame = pd.DataFrame(rows, columns=["label", "text"])
    keys = frame["text"].str.split().str.join(" ").str.casefold()
    return frame.loc[~keys.duplicated()].reset_index(drop=True)


def train(data, output):
    sms = load_sms(data)
    target = sms["label"].map({"ham": 0, "spam": 1})
    train_ids, test_ids = train_test_split(
        sms.index, test_size=0.2, stratify=target, random_state=42
    )
    features = SmsFeatures().transform(sms["text"], show_progress_bar=True)
    model = CatBoostClassifier(
        iterations=200,
        depth=5,
        learning_rate=0.1,
        border_count=32,
        random_seed=42,
        task_type="CPU",
        allow_writing_files=False,
        embedding_features=["bge_embedding"],
        metadata={"model_version": VERSION},
        verbose=False,
    )
    model.fit(features.loc[train_ids], target.loc[train_ids])
    probabilities = model.predict_proba(features.loc[test_ids])[:, 1]
    predicted = probabilities >= 0.5
    actual = target.loc[test_ids]
    tn, fp, fn, tp = confusion_matrix(actual, predicted, labels=[0, 1]).ravel()
    metrics = {
        "model_version": VERSION,
        "train_rows": len(train_ids),
        "test_rows": len(test_ids),
        "precision_spam": float(precision_score(actual, predicted)),
        "recall_spam": float(recall_score(actual, predicted)),
        "f1_spam": float(f1_score(actual, predicted)),
        "average_precision": float(average_precision_score(actual, probabilities)),
        "tn": int(tn),
        "fp": int(fp),
        "fn": int(fn),
        "tp": int(tp),
    }
    output.mkdir(parents=True, exist_ok=True)
    model.save_model(str(output / "spam.cbm"))
    report = json.dumps(metrics, indent=2)
    (output / "metrics.json").write_text(report + "\n", encoding="utf-8")
    print(report)


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--data", type=Path, help="Local UCI ZIP archive")
    parser.add_argument("--output", type=Path, default=MODEL_DIR)
    args = parser.parse_args()
    train(args.data, args.output)
