"""Gating for the deployment tiers (Phase B, QB8). These tests build images, start Compose projects and kind clusters,
and take minutes, so they are COLLECTED but SKIPPED, with a visible reason, unless STATLOOM_DEPLOY_TESTS names their
tier: `image`, `compose`, `k8s` (comma-separated, or `all`). Coverage never disappears silently: a skipped test says
why in the pytest summary.

  STATLOOM_DEPLOY_TESTS=image,compose .venv/bin/python -m pytest tests/deploy -rs
  STATLOOM_DEPLOY_TESTS=k8s           .venv/bin/python -m pytest tests/deploy/test_k8s.py -rs

Diagnostics of a failing test (pod descriptions, events, container logs) are written under STATLOOM_DEPLOY_DIAG
(default /tmp/statloom-deploy-diag) and the path is named in the failure.
"""
import os

import pytest

TIERS = ("image", "compose", "k8s")


def enabled() -> set[str]:
    raw = {t.strip() for t in os.environ.get("STATLOOM_DEPLOY_TESTS", "").split(",") if t.strip()}
    return set(TIERS) if "all" in raw else raw & set(TIERS)


def pytest_configure(config):
    for t in TIERS:
        config.addinivalue_line("markers", f"deploy_{t}: Phase B {t} tier (runs only if STATLOOM_DEPLOY_TESTS includes {t})")


def pytest_collection_modifyitems(config, items):
    on = enabled()
    for item in items:
        for t in TIERS:
            if item.get_closest_marker(f"deploy_{t}") and t not in on:
                item.add_marker(pytest.mark.skip(reason=f"deployment tier '{t}' not enabled: set STATLOOM_DEPLOY_TESTS={t} "
                                                        "(needs Docker; takes minutes)"))
