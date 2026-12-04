import asyncio
import logging
import time

import asyncpg

from scrobble_vault.db.core import normalize
from scrobble_vault.db.track import ALBUM_ART_KEYS, get_album_art
from scrobble_vault.env import env
from scrobble_vault.services.listenbrainz import ListenBrainzError, cover_art, fetch_playing_now, lookup_recording

logger = logging.getLogger(__name__)

# However many pages ask, ListenBrainz sees at most one playing now call per 30s
CACHE_SECONDS = 30
# Both ListenBrainz calls share this, so a slow ListenBrainz or a sync holding the rate limit cannot stall a page
WAIT_SECONDS = 5

_lock = asyncio.Lock()
_cached: dict | None = None
_cached_at = float('-inf')
_looked_up: tuple[tuple[str, str], dict] | None = None


async def _lookup_art(artist_name: str, track_name: str, release_name: str | None, budget: float) -> dict:
    """Cover urls from ListenBrainz's name lookup, kept for the last track so a long song costs one lookup."""
    global _looked_up
    key = (normalize(artist_name), normalize(track_name))
    if _looked_up and _looked_up[0] == key:
        return _looked_up[1]

    match = await asyncio.wait_for(lookup_recording(artist_name, track_name, release_name), budget)
    images = cover_art((match.get('metadata') or {}).get('release'))
    art = {f'album_image_{size}': url for size, url in images.items()}
    _looked_up = (key, art)
    return art


async def _card(listen: dict, deadline: float) -> dict:
    """Names from the listen, cover art from the tracks table, or from the token lookup for a track not synced yet."""
    track = listen.get('track_metadata', {})
    artist_name = track.get('artist_name') or ''
    track_name = track.get('track_name') or ''
    release_name = track.get('release_name') or None
    try:
        art = await get_album_art(artist_name, track_name)
    except (OSError, asyncpg.PostgresError):
        art = dict.fromkeys(ALBUM_ART_KEYS)

    if not any(art.values()) and env.LISTENBRAINZ_TOKEN:
        try:
            art = await _lookup_art(artist_name, track_name, release_name, deadline - time.monotonic())
        except (ListenBrainzError, TimeoutError, AttributeError):
            logger.warning("Could not look up the cover for what is playing now", exc_info=True)

    return {
        'artist_name': artist_name,
        'track_name': track_name,
        'album_name': release_name,
        **art,
    }


async def current() -> dict | None:
    """The track playing right now, None when nothing is or ListenBrainz cannot say in time."""
    global _cached, _cached_at
    if not env.LISTENBRAINZ_USERNAME:
        return None

    async with _lock:
        if time.monotonic() - _cached_at < CACHE_SECONDS:
            return _cached
        deadline = time.monotonic() + WAIT_SECONDS
        try:
            listen = await asyncio.wait_for(fetch_playing_now(), WAIT_SECONDS)
            _cached = await _card(listen, deadline) if listen else None
        except (ListenBrainzError, TimeoutError, KeyError):
            # A failure is cached too, so an outage costs ListenBrainz one call per 30s rather than one per visitor
            logger.warning("Could not fetch what is playing now", exc_info=True)
            _cached = None
        _cached_at = time.monotonic()
        return _cached
