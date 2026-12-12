"""Shared test setup, loaded by pytest before any test module.

The admin list comes only from POKEMON_MOMENTUM_ADMIN_USERS (api.py reads it once, on import),
so tests get a made-up admin here instead of anyone's real address (2026-12-12).
"""
import os

TEST_ADMIN_EMAIL = "owner@example.com"
os.environ.setdefault("POKEMON_MOMENTUM_ADMIN_USERS", TEST_ADMIN_EMAIL)
