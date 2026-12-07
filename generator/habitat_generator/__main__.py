"""Entry point: `python -m habitat_generator`."""
from __future__ import annotations

import asyncio
import contextlib
import logging

from habitat_generator.app import run
from habitat_generator.config import Settings


def main() -> None:
    settings = Settings()
    logging.basicConfig(
        level=settings.log_level,
        format="%(asctime)s %(levelname)s [%(name)s] %(message)s",
    )
    with contextlib.suppress(KeyboardInterrupt):
        asyncio.run(run(settings))


if __name__ == "__main__":
    main()
