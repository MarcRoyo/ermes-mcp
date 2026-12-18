import unittest
from pathlib import Path
from tempfile import TemporaryDirectory
from unittest.mock import Mock

from intent_classifier import Candidate, Classifier, classify, load_config, search


def decide(scores, rivals=(), **options):
    hits = [Candidate("finances", score) for score in scores]
    hits.extend(Candidate("music", score) for score in rivals)
    return classify(hits, Classifier(**options))


class IntentTests(unittest.TestCase):
    def test_december_request(self):
        result = decide([.67852348, .64243597, .62714446, .60329968, .60320628,
                         .59555209, .59126151, .58397126, .57052135, .56744802])
        self.assertEqual(result["reason"], "consensus")
        self.assertEqual(result["threshold"], .60)
        self.assertEqual(result["support"], 10)
        self.assertEqual(result["weighted_ratio"], 1)
        self.assertIsNone(result["margin"])

    def test_strong_and_margin(self):
        self.assertEqual(decide([.70], [.67])["reason"], "strong")
        self.assertEqual(decide([.81], [.80])["reason"], "ambiguous")
        self.assertEqual(decide([.65] * 9, [.63])["reason"], "ambiguous")
        self.assertEqual(decide([.80], [.80])["reason"], "ambiguous")

    def test_consensus_limits(self):
        self.assertEqual(decide([.60] * 4, [.55])["reason"], "consensus")
        for scores, rivals in [
            ([.65] * 4, []), ([.59] * 10, []), ([.65] + [.40] * 9, []),
            ([.65] * 7, [.40] * 3), ([.65] + [.55] * 7, [.62] * 2),
        ]:
            with self.subTest(scores=scores):
                self.assertEqual(decide(scores, rivals)["reason"], "insufficient_evidence")
        self.assertEqual(decide([.65] * 10, consensus={"enabled": False})["reason"],
                         "insufficient_evidence")
        self.assertEqual(decide([.65] * 4, [.50], consensus={"minimum_support": 5})["reason"],
                         "insufficient_evidence")

    def test_settings(self):
        with TemporaryDirectory() as directory:
            path = Path(directory) / "intent_classifier.yaml"
            self.assertEqual(load_config(path.parent), Classifier())
            path.write_text("intent_classifier: {fallback: {enabled: false}}")
            self.assertFalse(load_config(path.parent).fallback.enabled)
            for value in ["{retrieval: {top_k: 0}}", "{consensus: {minimum_ratio: 2}}",
                          "{similarity: {minimum_threshold: 0.9}}", "{unknown: false}"]:
                path.write_text("intent_classifier: " + value)
                with self.assertRaises(ValueError):
                    load_config(path.parent)

    def test_native_search(self):
        client = Mock()
        client.describe_index.return_value = {"metric_type": "COSINE"}
        client.search.return_value = [[{"distance": .8, "entity": {"subject": "hora", "text": "time"}}]]
        hits = search(client, "intents", [[1, 0]], Classifier().retrieval)
        self.assertEqual(hits, [Candidate("hora", .8, "time")])
        self.assertEqual(client.search.call_args.kwargs["limit"], 10)
        self.assertEqual(client.search.call_args.kwargs["search_params"]["metric_type"], "COSINE")

    def test_existing_ip_collection(self):
        client = Mock()
        client.describe_index.return_value = {"metric_type": "IP"}
        entity = {"subject": "hora", "text": "time", "vector": [1, 0]}
        client.search.return_value = [[{"distance": .8, "entity": entity}]]
        search(client, "intents", [[4, 3]], Classifier().retrieval)
        self.assertEqual(client.search.call_args.kwargs["data"], [[.8, .6]])
        entity["vector"] = [2, 0]
        with self.assertRaises(ValueError):
            search(client, "intents", [[4, 3]], Classifier().retrieval)
