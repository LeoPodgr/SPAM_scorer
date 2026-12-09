import re

import pandas as pd
from sentence_transformers import SentenceTransformer

BGE_REPO = "BAAI/bge-m3"
TEXT_FEATURES = ["length", "words", "digits", "uppercase", "exclamations", "url_count"]
URL_PATTERN = re.compile(
    r"""\b(?:https?://|www\.)[\w-]+[^\s,;<>()"']*""", re.IGNORECASE
)


class SmsFeatures:
    def __init__(self):
        self.encoder = SentenceTransformer(BGE_REPO, device="cpu")
        self.encoder.max_seq_length = 512

    def transform(self, texts, show_progress_bar=False):
        texts = [text.strip() for text in texts]
        embeddings = self.encoder.encode(texts, show_progress_bar=show_progress_bar)
        counts = [
            [
                len(text),
                len(text.split()),
                sum(char.isdigit() for char in text),
                sum(char.isupper() for char in text),
                text.count("!"),
                len(URL_PATTERN.findall(text)),
            ]
            for text in texts
        ]
        features = pd.DataFrame(counts, columns=TEXT_FEATURES)
        features["bge_embedding"] = list(embeddings)
        return features
