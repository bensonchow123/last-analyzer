import json
import logging

import asyncpg

from scrobble_vault.db import core
from scrobble_vault.db.core import normalize
from scrobble_vault.ai.embeddings import build_artist_text, generate_embedding_async
from scrobble_vault.db.sql_loader import load_sql

logger = logging.getLogger(__name__)


CREATE_TABLE_SQL = load_sql("artist", "create_table")
CREATE_UNIQUE_IDENTITY_INDEX_SQL = load_sql("artist", "create_unique_identity_index")
ARTIST_EXISTS_SQL = load_sql("artist", "artist_exists")
INSERT_ARTIST_SQL = load_sql("artist", "insert_artist")


async def init_artists_table():
    """
    Initialize the artists table.
    Stores artist metadata from ListenBrainz's recording metadata.
    Uses an internal SERIAL id as primary key.
    Unique constraint on normalized artist name to prevent duplicates.
    """
    try:
        async with core.pool.acquire() as conn:
            await conn.execute(CREATE_TABLE_SQL)
            await conn.execute(CREATE_UNIQUE_IDENTITY_INDEX_SQL)
    except (OSError, asyncpg.PostgresError):
        logger.exception("Failed to initialize the artists table")
        raise


async def artist_exists(artist_name: str) -> bool:
    """Check if an artist already exists in the database."""
    try:
        async with core.pool.acquire() as conn:
            row = await conn.fetchrow(
                ARTIST_EXISTS_SQL,
                normalize(artist_name),
            )
            return row is not None
    except (OSError, asyncpg.PostgresError):
        logger.exception(f"Failed to check artist existence: {artist_name}")
        raise


async def insert_artist(artist: dict):
    """
    Insert an artist row built by sync_new_artists.

    Args:
        artist: name, plus optional mbid, url and tags, a missing key stores NULL.
    """
    try:
        embedding = await generate_embedding_async(build_artist_text(artist))

        async with core.pool.acquire() as conn:
            await conn.execute(
                INSERT_ARTIST_SQL,
                artist['name'],
                normalize(artist['name']),
                artist.get('mbid'),
                artist.get('url'),
                json.dumps(artist['tags']) if artist.get('tags') else None,
                embedding,
            )
        logger.info(f"Inserted artist: {artist['name']}")
    except asyncpg.UniqueViolationError:
        logger.debug(f"Artist already exists: {artist['name']}")
    except (OSError, asyncpg.PostgresError):
        logger.exception(f"Failed to insert artist: {artist['name']}")
        raise
