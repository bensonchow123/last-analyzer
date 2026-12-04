import logging
import time

from scrobble_vault.db.last_sync import (
    get_last_synced_scrobble, 
    update_last_synced_scrobble, 
    init_sync_table,
    touch_last_sync_row
)
from scrobble_vault.db.album import init_albums_table
from scrobble_vault.db.artist import init_artists_table
from scrobble_vault.db.track import init_tracks_table
from scrobble_vault.db.scrobble import init_scrobbles_table, insert_scrobble, unstored_listens
from scrobble_vault.services.listenbrainz import (
    LISTENS_PER_PAGE,
    fetch_listen_page,
    fetch_recording_metadata,
    recording_mbid,
)
from scrobble_vault.services.sync_new_albums import sync_new_albums
from scrobble_vault.services.sync_new_artists import sync_new_artists
from scrobble_vault.services.sync_new_tracks import sync_new_tracks


logger = logging.getLogger(__name__)

# A listen uploaded late from an offline device lands behind the checkpoint, so the week before it is re-read once a
# day and every sync in between asks only for what is past the checkpoint
RECHECK_SECONDS = 7 * 24 * 60 * 60
RECHECK_EVERY_SECONDS = 24 * 60 * 60

_last_recheck: float | None = None


async def init_schema():
    """Create the tables if they are not there yet.

    Order matters: artists first, then albums, then tracks, then scrobbles (FK dependencies).
    Safe to call again, every statement is CREATE TABLE IF NOT EXISTS.
    """
    await init_sync_table()
    await init_artists_table()
    await init_albums_table()
    await init_tracks_table()
    await init_scrobbles_table()


async def _store_listens(listens: list[dict]):
    """Store one page of listens with the artists, albums and tracks they introduce."""
    # One batched lookup feeds the artist, album and track inserts alike
    mbids = list(dict.fromkeys(mbid for mbid in map(recording_mbid, listens) if mbid))
    metadata = await fetch_recording_metadata(mbids)

    # Artists, then albums, then tracks, so each insert finds the foreign keys it links to
    await sync_new_artists(listens, metadata)
    await sync_new_albums(listens, metadata)
    await sync_new_tracks(listens, metadata)

    for listen in listens:
        await insert_scrobble(listen)


async def sync_scrobble_vault():
    """Fetch new listens from ListenBrainz and update the database."""
    global _last_recheck
    await init_schema()

    last_sync_info = await get_last_synced_scrobble()
    checkpoint = (last_sync_info["value"] if last_sync_info else None) or 0
    recheck = _last_recheck is None or time.monotonic() - _last_recheck >= RECHECK_EVERY_SECONDS
    after = max(checkpoint - RECHECK_SECONDS, 0) if recheck else checkpoint

    logger.info(f"Starting scrobble sync{', re-reading the last week' if recheck else ''}...")

    # Each page is stored and checkpointed before the next is fetched, so a failed sync resumes from its last full page.
    # Listens already stored are dropped before the metadata lookup, so the re-read week costs one query per page.
    synced = 0
    while True:
        page = await fetch_listen_page(after)
        new_listens = await unstored_listens(page)
        if new_listens:
            await _store_listens(new_listens)
            synced += len(new_listens)
            logger.info(f"Stored {synced} scrobbles so far")
        if page:
            after = max(int(listen['listened_at']) for listen in page)
            if after > checkpoint:
                checkpoint = after
                await update_last_synced_scrobble(checkpoint)
        if len(page) < LISTENS_PER_PAGE:
            break

    # The summary reports updated_at as the last sync, and a run that only finds late listens leaves the checkpoint alone
    await touch_last_sync_row()
    # Set only once the whole re-read succeeded, so a failed one is tried again on the next sync
    if recheck:
        _last_recheck = time.monotonic()
    logger.info(f"Sync completed: {synced} scrobbles synced" if synced else "Sync completed: No new scrobbles")
