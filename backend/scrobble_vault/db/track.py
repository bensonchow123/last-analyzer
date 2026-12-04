import json
import logging

import asyncpg

from scrobble_vault.db import core
from scrobble_vault.db.core import normalize
from scrobble_vault.ai.embeddings import build_track_text, generate_embedding_async
from scrobble_vault.db.sql_loader import load_sql

logger = logging.getLogger(__name__)


CREATE_TABLE_SQL = load_sql("track", "create_table")
CREATE_UNIQUE_IDENTITY_INDEX_SQL = load_sql("track", "create_unique_identity_index")
TRACK_EXISTS_SQL = load_sql("track", "track_exists")
GET_ARTIST_ID_BY_NAME_NORM_SQL = load_sql("track", "get_artist_id_by_name_norm")
GET_ALBUM_ID_BY_NAMES_NORM_SQL = load_sql("track", "get_album_id_by_names_norm")
INSERT_TRACK_SQL = load_sql("track", "insert_track")
GET_ALBUM_ART_BY_NAMES_NORM_SQL = load_sql("track", "get_album_art_by_names_norm")

ALBUM_ART_KEYS = ("album_image_extralarge", "album_image_large", "album_image_medium", "album_image_small")


async def get_album_art(artist_name: str, track_name: str) -> dict:
    """The stored cover urls for a track, all None when it was never synced."""
    try:
        async with core.ro_pool.acquire() as conn:
            row = await conn.fetchrow(GET_ALBUM_ART_BY_NAMES_NORM_SQL, normalize(artist_name), normalize(track_name))
    except (OSError, asyncpg.PostgresError):
        logger.exception(f"Failed to look up album art: {artist_name} - {track_name}")
        raise
    return dict(row) if row else dict.fromkeys(ALBUM_ART_KEYS)


async def init_tracks_table():
    """
    Initialize the tracks table.
    Stores track metadata from ListenBrainz's recording metadata.
    Uses an internal SERIAL id as primary key.
    Unique constraint on normalized (artist_name_norm, track_name_norm) to prevent duplicates.
    Excludes listeners and playcount (global stats that change constantly).
    """
    try:
        async with core.pool.acquire() as conn:
            await conn.execute(CREATE_TABLE_SQL)
            await conn.execute(CREATE_UNIQUE_IDENTITY_INDEX_SQL)
    except (OSError, asyncpg.PostgresError) as e:
        logger.exception("Failed to initialize the tracks table")
        raise


async def track_exists(artist_name: str, track_name: str) -> bool:
    """Check if a track already exists in the database."""
    try:
        async with core.pool.acquire() as conn:
            row = await conn.fetchrow(
                TRACK_EXISTS_SQL,
                normalize(artist_name), normalize(track_name)
            )
            return row is not None
    except (OSError, asyncpg.PostgresError) as e:
        logger.exception(f"Failed to check track existence: {artist_name} - {track_name}")
        raise


async def insert_track(track: dict):
    """
    Insert a track row built by sync_new_tracks.

    Args:
        track: name and artist_name, plus the optional track columns, a missing key stores NULL.
    """
    try:
        embedding = await generate_embedding_async(build_track_text(track))

        async with core.pool.acquire() as conn:
            artist_row = await conn.fetchrow(
                GET_ARTIST_ID_BY_NAME_NORM_SQL,
                normalize(track['artist_name']),
            )
            artist_id = artist_row['id'] if artist_row else None

            # Nullable, a listen with no release name has no album to link
            album_id = None
            if track.get('album_title'):
                album_row = await conn.fetchrow(
                    GET_ALBUM_ID_BY_NAMES_NORM_SQL,
                    normalize(track['album_artist']),
                    normalize(track['album_title']),
                )
                album_id = album_row['id'] if album_row else None

            await conn.execute(
                INSERT_TRACK_SQL,
                track['name'],
                normalize(track['name']),
                track.get('mbid'),
                track.get('url'),
                int(track['duration']) if track.get('duration') else None,
                artist_id,
                track['artist_name'],
                normalize(track['artist_name']),
                track.get('artist_mbid'),
                track.get('artist_url'),
                album_id,
                track.get('album_title'),
                track.get('album_artist'),
                track.get('album_mbid'),
                track.get('album_url'),
                track.get('album_position'),
                track.get('album_image_small'),
                track.get('album_image_medium'),
                track.get('album_image_large'),
                track.get('album_image_extralarge'),
                json.dumps(track['toptags']) if track.get('toptags') else None,
                embedding,
            )
        logger.info(f"Inserted track: {track['artist_name']} - {track['name']}")
    except asyncpg.UniqueViolationError:
        logger.debug(f"Track already exists: {track['artist_name']} - {track['name']}")
    except (OSError, asyncpg.PostgresError):
        logger.exception(f"Failed to insert track: {track['artist_name']} - {track['name']}")
        raise
