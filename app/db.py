from pathlib import Path

import asyncpg

from .config import settings

SCHEMA = (Path(__file__).parent / "schema.sql").read_text()


async def create_pool() -> asyncpg.Pool:
    return await asyncpg.create_pool(
        settings.database_url,
        min_size=settings.db_pool_min,
        max_size=settings.db_pool_max,
        command_timeout=30,
    )


async def apply_schema(pool: asyncpg.Pool) -> None:
    async with pool.acquire() as conn:
        # Serialise schema setup across worker processes starting together.
        async with conn.transaction():
            await conn.execute("SELECT pg_advisory_xact_lock(727274)")
            await conn.execute(SCHEMA)
