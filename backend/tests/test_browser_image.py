"""The startup check that browser machines use a digest-pinned image."""

import logging
from unittest.mock import AsyncMock, MagicMock

import pytest
from sqlalchemy import delete, update
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker, create_async_engine

from app.config import settings
from app.db.models import PoolConfig
from app.services.browser_image import (
    effective_browser_image,
    is_pinned_by_digest,
    warn_if_browser_image_unpinned,
)

LOGGER = "app.services.browser_image"
HEX64 = "0123456789abcdef" * 4
NAME = "registry.fly.io/fleet/steel-browser"
PINNED = f"{NAME}@sha256:{HEX64}"
UNPINNED = f"{NAME}:latest"
POOL_UNPINNED = f"{NAME}:from-pool-config"


@pytest.mark.parametrize(
    "image",
    [
        PINNED,
        f"{NAME}:v1.2.3@sha256:{HEX64}",
        f"localhost:5000/steel@sha256:{HEX64}",
        f"{NAME}@sha512:{HEX64 * 2}",
        f"  {PINNED}\n",
    ],
)
def test_digest_references_are_pinned(image):
    assert is_pinned_by_digest(image) is True


@pytest.mark.parametrize(
    "image",
    [
        "",
        NAME,
        f"{NAME}:v1.2.3",
        UNPINNED,
        # Wrong length for the algorithm.
        f"{NAME}@sha256:{HEX64[:-1]}",
        f"{NAME}@sha256:{HEX64}0",
        f"{NAME}@sha256:{HEX64 * 2}",
        f"{NAME}@sha512:{HEX64}",
        f"{NAME}@sha256:",
        # Not lowercase hex.
        f"{NAME}@sha256:{HEX64.upper()}",
        f"{NAME}@sha256:{'g' * 64}",
        # Not a digest reference.
        f"{NAME}:sha256-{HEX64}",
        f"{NAME}@md5:{HEX64}",
        # The digest does not end the reference.
        f"{PINNED}:latest",
        f"{PINNED}/extra",
    ],
)
def test_other_references_are_not_pinned(image):
    assert is_pinned_by_digest(image) is False


def test_pool_config_image_overrides_the_setting(monkeypatch):
    monkeypatch.setattr(settings, "browser_image", UNPINNED)

    assert effective_browser_image(PINNED) == (PINNED, "pool_config.browser_image")


@pytest.mark.parametrize("pool_image", [None, ""])
def test_empty_pool_config_image_falls_back_to_the_setting(monkeypatch, pool_image):
    monkeypatch.setattr(settings, "browser_image", UNPINNED)

    assert effective_browser_image(pool_image) == (UNPINNED, "BROWSER_IMAGE")


# ---------------------------------------------------------------------------
# The startup warning
# ---------------------------------------------------------------------------


@pytest.fixture
def factory(db_engine):
    return async_sessionmaker(db_engine, class_=AsyncSession, expire_on_commit=False)


async def _warnings(caplog, session_factory) -> list[str]:
    caplog.set_level(logging.DEBUG, logger=LOGGER)
    await warn_if_browser_image_unpinned(session_factory)
    records = [r for r in caplog.records if r.name == LOGGER]
    assert all(r.levelno == logging.WARNING for r in records)
    return [r.getMessage() for r in records]


async def _set_pool_image(factory, image):
    """Set ``pool_config.browser_image``, or remove the row when ``image`` is
    None. The test schema seeds row 1, as migration 0002 does."""
    async with factory() as db:
        if image is None:
            await db.execute(delete(PoolConfig).where(PoolConfig.id == 1))
        else:
            await db.execute(
                update(PoolConfig).where(PoolConfig.id == 1).values(browser_image=image)
            )
        await db.commit()


async def test_pinned_pool_config_image_is_quiet(monkeypatch, caplog, factory):
    # The unpinned setting is overridden, so it is nothing to warn about.
    monkeypatch.setattr(settings, "browser_image", UNPINNED)
    await _set_pool_image(factory, PINNED)

    assert await _warnings(caplog, factory) == []


async def test_unpinned_pool_config_image_warns(monkeypatch, caplog, factory):
    monkeypatch.setattr(settings, "browser_image", PINNED)
    await _set_pool_image(factory, POOL_UNPINNED)

    (message,) = await _warnings(caplog, factory)

    assert POOL_UNPINNED in message
    assert "from pool_config.browser_image" in message
    assert "not pinned by digest" in message


@pytest.mark.parametrize("pool_image", ["", None], ids=["empty", "no-row"])
async def test_unpinned_setting_warns_without_a_pool_image(
    monkeypatch, caplog, factory, pool_image
):
    monkeypatch.setattr(settings, "browser_image", UNPINNED)
    await _set_pool_image(factory, pool_image)

    (message,) = await _warnings(caplog, factory)

    assert UNPINNED in message
    assert "from BROWSER_IMAGE" in message
    assert "Could not read" not in message


@pytest.mark.parametrize("pool_image", ["", None], ids=["empty", "no-row"])
async def test_pinned_setting_is_quiet_without_a_pool_image(
    monkeypatch, caplog, factory, pool_image
):
    monkeypatch.setattr(settings, "browser_image", PINNED)
    await _set_pool_image(factory, pool_image)

    assert await _warnings(caplog, factory) == []


@pytest.fixture(params=["factory-raises", "query-raises", "no-tables"])
async def broken_factory(request):
    """Session factories for a database that cannot be read."""
    if request.param == "factory-raises":
        yield MagicMock(side_effect=OSError("database unreachable"))
    elif request.param == "query-raises":
        session = MagicMock()
        session.execute = AsyncMock(side_effect=OSError("database unreachable"))
        context = MagicMock()
        context.__aenter__ = AsyncMock(return_value=session)
        context.__aexit__ = AsyncMock(return_value=False)
        yield MagicMock(return_value=context)
    else:
        engine = create_async_engine("sqlite+aiosqlite:///:memory:")
        yield async_sessionmaker(engine, class_=AsyncSession)
        await engine.dispose()


async def test_unreadable_database_still_checks_the_setting(
    monkeypatch, caplog, broken_factory
):
    monkeypatch.setattr(settings, "browser_image", UNPINNED)

    unreadable, unpinned = await _warnings(caplog, broken_factory)

    assert "Could not read pool_config.browser_image" in unreadable
    assert "checking BROWSER_IMAGE only" in unreadable
    assert UNPINNED in unpinned
    assert "from BROWSER_IMAGE" in unpinned


async def test_unreadable_database_with_a_pinned_setting(
    monkeypatch, caplog, broken_factory
):
    monkeypatch.setattr(settings, "browser_image", PINNED)

    (message,) = await _warnings(caplog, broken_factory)

    assert "Could not read pool_config.browser_image" in message
