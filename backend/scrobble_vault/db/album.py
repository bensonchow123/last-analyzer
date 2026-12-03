import json
import logging

import asyncpg

from scrobble_vault.db import core
from scrobble_vault.db.core import normalize
from scrobble_vault.ai.embeddings import build_album_text, generate_embedding_async
from scrobble_vault.db.sql_loader import load_sql

logger = logging.getLogger(__name__)


CREATE_TABLE_SQL = load_sql("album", "create_table")
CREATE_UNIQUE_IDENTITY_INDEX_SQL = load_sql("album", "create_unique_identity_index")
ALBUM_EXISTS_SQL = load_sql("album", "album_exists")
GET_ARTIST_ID_BY_NAME_NORM_SQL = load_sql("album", "get_artist_id_by_name_norm")
INSERT_ALBUM_SQL = load_sql("album", "insert_album")


async def init_albums_table():
    """
    Initialize the albums table.
    Stores album metadata from ListenBrainz's recording metadata.
    Uses an internal SERIAL id as primary key.
    Unique constraint on normalized (artist_name_norm, album_name_norm) to prevent duplicates.
    """
    try:
        async with core.pool.acquire() as conn:
            await conn.execute(CREATE_TABLE_SQL)
            await conn.execute(CREATE_UNIQUE_IDENTITY_INDEX_SQL)
    except (OSError, asyncpg.PostgresError) as e:
        logger.exception("Failed to initialize the albums table")
        raise


async def album_exists(artist_name: str, album_name: str) -> bool:
    """Check if an album already exists in the database."""
    try:
        async with core.pool.acquire() as conn:
            row = await conn.fetchrow(
                ALBUM_EXISTS_SQL,
                normalize(artist_name), normalize(album_name)
            )
            return row is not None
    except (OSError, asyncpg.PostgresError) as e:
        logger.exception(f"Failed to check album existence: {artist_name} - {album_name}")
        raise


async def insert_album(album: dict):
    """
    Insert an album row built by sync_new_albums.

    Args:
        album: name and artist_name, plus the optional album columns, a missing key stores NULL.
    """
    try:
        embedding = await generate_embedding_async(build_album_text(album))

        async with core.pool.acquire() as conn:
            artist_row = await conn.fetchrow(
                GET_ARTIST_ID_BY_NAME_NORM_SQL,
                normalize(album['artist_name']),
            )
            artist_id = artist_row['id'] if artist_row else None

            await conn.execute(
                INSERT_ALBUM_SQL,
                album['name'],
                normalize(album['name']),
                album.get('mbid'),
                album.get('url'),
                album.get('release_date'),
                artist_id,
                album['artist_name'],
                normalize(album['artist_name']),
                album.get('image_small'),
                album.get('image_medium'),
                album.get('image_large'),
                album.get('image_extralarge'),
                json.dumps(album['toptags']) if album.get('toptags') else None,
                embedding,
            )
        logger.info(f"Inserted album: {album['artist_name']} - {album['name']}")
    except asyncpg.UniqueViolationError:
        logger.debug(f"Album already exists: {album['artist_name']} - {album['name']}")
    except (OSError, asyncpg.PostgresError):
        logger.exception(f"Failed to insert album: {album['artist_name']} - {album['name']}")
        raise
