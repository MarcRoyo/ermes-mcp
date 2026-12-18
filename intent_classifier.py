"""Configuration and scoring for the MCP intent resource."""

from dataclasses import dataclass
from math import fsum, hypot, isclose, isfinite
from pathlib import Path
from typing import Annotated, Literal

import yaml
from pydantic import BaseModel, ConfigDict, Field, model_validator


class Settings(BaseModel):
    model_config = ConfigDict(extra="forbid", strict=True, allow_inf_nan=False)


Ratio = Annotated[float, Field(ge=0, le=1)]


class Retrieval(Settings):
    top_k: int = Field(default=10, ge=1, le=16384)
    metric_type: Literal["COSINE", "IP"] = "COSINE"


class Similarity(Settings):
    strong_threshold: Ratio = 0.70
    minimum_threshold: Ratio = 0.60
    minimum_mean: Ratio = 0.55
    minimum_margin: Ratio = 0.03


class Consensus(Settings):
    enabled: bool = True
    minimum_candidates: int = Field(default=5, ge=1)
    minimum_support: int = Field(default=4, ge=1)
    minimum_ratio: Ratio = 0.80
    minimum_weighted_ratio: Ratio = 0.80
    weight_power: float = Field(default=2.0, gt=0)


class Fallback(Settings):
    enabled: bool = True


class Classifier(Settings):
    retrieval: Retrieval = Retrieval()
    similarity: Similarity = Similarity()
    consensus: Consensus = Consensus()
    fallback: Fallback = Fallback()

    @model_validator(mode="after")
    def check_limits(self):
        if self.similarity.minimum_threshold > self.similarity.strong_threshold:
            raise ValueError("minimum_threshold exceeds strong_threshold")
        c = self.consensus
        if c.enabled and max(c.minimum_candidates, c.minimum_support) > self.retrieval.top_k:
            raise ValueError("Consensus requires more candidates than top_k")
        return self


def load_config(directory: Path) -> Classifier:
    path = directory / "intent_classifier.yaml"
    if not path.exists():
        return Classifier()
    return Classifier.model_validate(yaml.safe_load(path.read_text())["intent_classifier"])


@dataclass(frozen=True)
class Candidate:
    subject: str
    score: float
    text: str = ""


def search(client, collection, vectors, retrieval):
    metric = client.describe_index(collection, "vector", timeout=5)["metric_type"]
    legacy = metric == "IP" and retrieval.metric_type == "COSINE"
    if legacy:
        # DefaultEmbeddingFunction stores unit vectors. IP then equals cosine.
        normalized = []
        for vector in vectors:
            norm = hypot(*vector)
            if not norm or not isfinite(norm):
                raise ValueError("Invalid query vector")
            normalized.append([float(value) / norm for value in vector])
        vectors = normalized
    elif metric != retrieval.metric_type:
        raise ValueError(f"Index metric {metric} conflicts with {retrieval.metric_type}")
    result = client.search(
        collection_name=collection, data=vectors, limit=retrieval.top_k,
        output_fields=["subject", "text", "vector"] if legacy else ["subject", "text"],
        search_params={"metric_type": metric},
    )
    candidates = []
    for hit in result[0] if result else []:
        entity = hit["entity"]
        if legacy and not isclose(hypot(*entity["vector"]), 1, abs_tol=1e-5):
            raise ValueError("COSINE requires normalized vectors on a legacy IP index")
        candidates.append(Candidate(entity["subject"], float(hit["distance"]), entity["text"]))
    return candidates


def classify(candidates: list[Candidate], config: Classifier) -> dict:
    """Evaluate the nearest hit against the full retrieved neighborhood."""
    if not candidates or any(not c.subject or not isfinite(c.score) for c in candidates):
        raise ValueError("Missing or invalid candidate")
    best = max(candidates, key=lambda c: c.score)
    scores = [c.score for c in candidates if c.subject == best.subject]
    rival = max((c.score for c in candidates if c.subject != best.subject), default=None)
    margin = best.score - rival if rival is not None else None
    s, c = config.similarity, config.consensus
    mean = fsum(scores) / len(scores)
    ratio = len(scores) / len(candidates)

    def weight(score):
        return max(0.0, score) ** c.weight_power

    total = fsum(weight(hit.score) for hit in candidates)
    weighted = fsum(map(weight, scores)) / total if total else 0.0
    reason = "insufficient_evidence"
    if margin is not None and (margin <= 0 or margin + 1e-12 < s.minimum_margin):
        reason = "ambiguous"
    elif best.score >= s.strong_threshold:
        reason = "strong"
    elif (c.enabled and best.score >= s.minimum_threshold and mean >= s.minimum_mean
          and len(candidates) >= c.minimum_candidates and len(scores) >= c.minimum_support
          and ratio >= c.minimum_ratio and weighted >= c.minimum_weighted_ratio):
        reason = "consensus"

    return {
        "reason": reason, "candidate": best.subject, "similarity": best.score,
        "threshold": s.minimum_threshold if reason == "consensus" else s.strong_threshold,
        "mean": mean, "margin": margin, "candidates": len(candidates),
        "support": len(scores), "ratio": ratio, "weighted_ratio": weighted,
    }
