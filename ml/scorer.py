from pathlib import Path

from catboost import CatBoostClassifier

from features import SmsFeatures

MODEL_DIR = Path(__file__).with_name("model")


class Scorer:
    def __init__(self):
        self.model = CatBoostClassifier()
        self.model.load_model(str(MODEL_DIR / "spam.cbm"))
        self.version = self.model.get_metadata()["model_version"]
        self.features = SmsFeatures()

    def predict(self, text):
        features = self.features.transform([text])
        probability = self.model.predict_proba(
            features[self.model.feature_names_]
        )[0, 1]
        return {
            "prediction": "spam" if probability >= 0.5 else "ham",
            "spam_probability": float(probability),
            "model_version": self.version,
        }
