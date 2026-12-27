"""Probe gateway: успех, модель вне allowlist и чужой провайдер."""

from __future__ import annotations

import unittest
from unittest.mock import patch

from db_pipeline.benchmark import probe
from db_pipeline.benchmark.config import BenchmarkConfig, load_config


def _cfg() -> BenchmarkConfig:
    return load_config()


class ProbeGatewayTests(unittest.TestCase):
    def test_success_requires_allowlist_and_matching_provider(self) -> None:
        def fake_get(url: str) -> dict[str, object]:
            if url.endswith("/health"):
                return {"ok": True, "provider": "DeepInfra"}
            return {"data": [{"id": "deepseek/deepseek-v4-flash"}]}

        def fake_post(url: str, payload: dict[str, object]) -> dict[str, object]:
            del url
            if payload.get("model") == "not/allowed":
                return {"status": 403}
            return {"status": 200}

        with (
            patch("db_pipeline.benchmark.probe._get_json", side_effect=fake_get),
            patch("db_pipeline.benchmark.probe._post_json", side_effect=fake_post),
        ):
            report = probe.probe_gateway(_cfg(), "8080")
        self.assertTrue(report["ok"])
        denied = report["denied"]
        self.assertIsInstance(denied, dict)
        assert isinstance(denied, dict)
        self.assertEqual(denied["status"], 403)

    def test_foreign_model_denial_is_required(self) -> None:
        def fake_get(url: str) -> dict[str, object]:
            if url.endswith("/health"):
                return {"ok": True, "provider": "DeepInfra"}
            return {"data": [{"id": "deepseek/deepseek-v4-flash"}]}

        def fake_post(url: str, payload: dict[str, object]) -> dict[str, object]:
            del url, payload
            return {"status": 200}

        with (
            patch("db_pipeline.benchmark.probe._get_json", side_effect=fake_get),
            patch("db_pipeline.benchmark.probe._post_json", side_effect=fake_post),
        ):
            report = probe.probe_gateway(_cfg(), "8080")
        self.assertFalse(report["ok"])

    def test_foreign_provider_fails_the_probe(self) -> None:
        def fake_get(url: str) -> dict[str, object]:
            if url.endswith("/health"):
                return {"ok": True, "provider": "OtherHost"}
            return {"data": [{"id": "deepseek/deepseek-v4-flash"}]}

        def fake_post(url: str, payload: dict[str, object]) -> dict[str, object]:
            del url
            if payload.get("model") == "not/allowed":
                return {"status": 403}
            return {"status": 200}

        with (
            patch("db_pipeline.benchmark.probe._get_json", side_effect=fake_get),
            patch("db_pipeline.benchmark.probe._post_json", side_effect=fake_post),
        ):
            report = probe.probe_gateway(_cfg(), "8080")
        self.assertFalse(report["ok"])


if __name__ == "__main__":
    unittest.main()
