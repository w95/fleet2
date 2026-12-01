"""Startup check that browser machines are created from a pinned image.

A tag such as ``:latest`` can be moved to a different image at any time, so
machines created a minute apart could run different browsers. A digest
(``name@sha256:...``) always names the same image.
"""

import logging
import re

from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from app.config import settings
from app.db.models import PoolConfig

logger = logging.getLogger(__name__)

# The digest must end the reference: name@sha256:<hex> or name:tag@sha256:<hex>.
_DIGEST = re.compile(r"@(sha256:[0-9a-f]{64}|sha512:[0-9a-f]{128})$")


def is_pinned_by_digest(image: str) -> bool:
    """Whether the image reference names its content by digest."""
    return bool(_DIGEST.search(image.strip()))


def effective_browser_image(pool_image: str | None) -> tuple[str, str]:
    """The image new machines get, and the setting it comes from.

    Same precedence as the replenisher: a non-empty
    ``pool_config.browser_image`` overrides ``BROWSER_IMAGE``.
    """
    if pool_image:
        return pool_image, "pool_config.browser_image"
    return settings.browser_image, "BROWSER_IMAGE"


async def warn_if_browser_image_unpinned(
    session_factory: async_sessionmaker[AsyncSession],
) -> None:
    """Log a warning when the image new machines get is not pinned by digest.

    Never raises: this is advice, and must not stop the app from starting.
    If ``pool_config`` cannot be read, only ``BROWSER_IMAGE`` is checked, and
    the warning says so.
    """
    try:
        async with session_factory() as db:
            result = await db.execute(
                select(PoolConfig.browser_image).where(PoolConfig.id == 1)
            )
            pool_image = result.scalar_one_or_none()
    except Exception as exc:  # noqa: BLE001 - advisory check only
        logger.warning(
            "Could not read pool_config.browser_image, which overrides "
            "BROWSER_IMAGE when set (%s); checking BROWSER_IMAGE only",
            exc,
        )
        pool_image = None

    image, source = effective_browser_image(pool_image)
    if not is_pinned_by_digest(image):
        logger.warning(
            "Browser image %r (from %s) is not pinned by digest: new machines "
            "get whatever the tag points to when they are created. Set it to "
            "name@sha256:<digest>; see \"Browser image\" in README.md",
            image,
            source,
        )
