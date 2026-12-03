import logging

from scrobble_vault.db.artist import artist_exists, insert_artist
from scrobble_vault.db.core import normalize
from scrobble_vault.services.listenbrainz import musicbrainz_url, recording_mbid, single_artist_mbid, top_tags

logger = logging.getLogger(__name__)


def _artist_row(name: str, meta: dict | None) -> dict:
    mbid = single_artist_mbid(meta)
    return {
        'name': name,
        'mbid': mbid,
        'url': musicbrainz_url('artist', mbid),
        'tags': top_tags(((meta or {}).get('tag') or {}).get('artist')),
    }


async def sync_new_artists(listens: list[dict], metadata: dict[str, dict]):
    """
    Store every artist in the listens that the artists table does not have yet.

    Args:
        listens: Listens from ListenBrainz's user listens endpoint
        metadata: Recording metadata keyed by recording mbid
    """
    # A later listen with metadata replaces an earlier one without, so a resolved listen always supplies the tags
    unique_artists: dict[str, tuple[str, dict | None]] = {}
    for listen in listens:
        artist_name = listen.get('track_metadata', {}).get('artist_name', '')
        if not artist_name:
            continue
        key = normalize(artist_name)
        meta = metadata.get(recording_mbid(listen))
        if key not in unique_artists or (unique_artists[key][1] is None and meta):
            unique_artists[key] = (artist_name, meta)

    logger.info(f"Found {len(unique_artists)} unique artists in scrobbles")

    new_artists = [entry for entry in unique_artists.values() if not await artist_exists(entry[0])]
    if not new_artists:
        logger.info("No new artists to store")
        return

    for artist_name, meta in new_artists:
        await insert_artist(_artist_row(artist_name, meta))

    logger.info(f"Finished syncing {len(new_artists)} new artists")
