import logging

import asyncpg

from scrobble_vault.db import core
from scrobble_vault.db.core import normalize
from scrobble_vault.db.sql_loader import load_sql

logger = logging.getLogger(__name__)


CREATE_TABLE_SQL = load_sql("scrobble", "create_table")
CREATE_UNIQUE_LISTEN_INDEX_SQL = load_sql("scrobble", "create_unique_listen_index")
GET_TRACK_ID_BY_NAMES_NORM_SQL = load_sql("scrobble", "get_track_id_by_names_norm")
INSERT_SCROBBLE_SQL = load_sql("scrobble", "insert_scrobble")
GET_LISTENS_BETWEEN_SQL = load_sql("scrobble", "get_listens_between")


def _listen_key(listened_at: int, artist_name: str, track_name: str) -> tuple[int, str, str]:
    # Same identity as the (track_id, listened_at) index, track_id being resolved from these normalized names
    return listened_at, normalize(artist_name), normalize(track_name)


async def init_scrobbles_table():
    """
    Initialize the scrobbles table.
    Each row is a single listen event, linked to a track via foreign key.
    Schema:
        - id: Auto-incrementing primary key.
        - track_id: FK to tracks(id) — the track that was scrobbled.
        - listened_at: Unix timestamp of when the scrobble occurred.
        - artist_name / track_name / album_name: Denormalized names from the
          scrobble payload for fast display without JOINs.
    Unique constraint on (track_id, listened_at) prevents duplicate scrobbles.
    """
    try:
        async with core.pool.acquire() as conn:
            await conn.execute(CREATE_TABLE_SQL)
            await conn.execute(CREATE_UNIQUE_LISTEN_INDEX_SQL)
    except (OSError, asyncpg.PostgresError):
        logger.exception("Failed to initialize the scrobbles table")
        raise


async def unstored_listens(listens: list[dict]) -> list[dict]:
    """The listens that have no scrobble row yet."""
    if not listens:
        return []

    stamps = [int(listen.get('listened_at') or 0) for listen in listens]
    try:
        async with core.pool.acquire() as conn:
            rows = await conn.fetch(GET_LISTENS_BETWEEN_SQL, min(stamps), max(stamps))
    except (OSError, asyncpg.PostgresError):
        logger.exception("Failed to look up stored listens")
        raise

    stored = {_listen_key(row['listened_at'], row['artist_name'], row['track_name']) for row in rows}
    return [
        listen for listen, stamp in zip(listens, stamps)
        if _listen_key(
            stamp,
            listen.get('track_metadata', {}).get('artist_name', ''),
            listen.get('track_metadata', {}).get('track_name', ''),
        ) not in stored
    ]


async def insert_scrobble(listen: dict):
    """
    Insert a single listen into the database.

    Resolves the track_id by looking up the track via normalized
    (artist_name, track_name) in the tracks table.

    Args:
        listen: A single listen from ListenBrainz's user listens endpoint.
    """
    track = listen.get('track_metadata', {})
    artist_name = track.get('artist_name', '')
    track_name = track.get('track_name', '')
    album_name = track.get('release_name') or None
    listened_at = int(listen.get('listened_at') or 0)

    if not artist_name or not track_name or not listened_at:
        logger.warning(f"Skipping listen with missing data: {listen}")
        return

    try:
        async with core.pool.acquire() as conn:
            # Resolve the track foreign key
            track_row = await conn.fetchrow(
                GET_TRACK_ID_BY_NAMES_NORM_SQL,
                normalize(artist_name),
                normalize(track_name),
            )
            track_id = track_row['id'] if track_row else None

            await conn.execute(
                INSERT_SCROBBLE_SQL,
                track_id,
                listened_at,
                artist_name,
                track_name,
                album_name,
            )
    except asyncpg.UniqueViolationError:
        logger.debug(f"Scrobble already exists: {artist_name} - {track_name} @ {listened_at}")
    except (OSError, asyncpg.PostgresError):
        logger.exception(f"Failed to insert scrobble: {artist_name} - {track_name}")
        raise
