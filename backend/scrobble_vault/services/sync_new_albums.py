import logging

from scrobble_vault.db.album import album_exists, insert_album
from scrobble_vault.db.core import normalize
from scrobble_vault.services.listenbrainz import cover_art, musicbrainz_url, recording_mbid, top_tags

logger = logging.getLogger(__name__)


def _album_row(artist_name: str, album_name: str, meta: dict | None) -> dict:
    release = (meta or {}).get('release') or {}
    images = cover_art(release)
    return {
        'name': album_name,
        'mbid': release.get('mbid'),
        'url': musicbrainz_url('release', release.get('mbid')),
        'release_date': str(release['year']) if release.get('year') else None,
        'artist_name': artist_name,
        'image_small': images['small'],
        'image_medium': images['medium'],
        'image_large': images['large'],
        'image_extralarge': images['extralarge'],
        'toptags': top_tags(((meta or {}).get('tag') or {}).get('release_group')),
    }


async def sync_new_albums(listens: list[dict], metadata: dict[str, dict]):
    """
    Store every album in the listens that the albums table does not have yet.

    Albums are keyed on the listen's artist and release name, the same pair
    tracks use to find their album_id.

    Args:
        listens: Listens from ListenBrainz's user listens endpoint
        metadata: Recording metadata keyed by recording mbid
    """
    # A later listen with metadata replaces an earlier one without, so a resolved listen always supplies the cover art
    unique_albums: dict[tuple[str, str], tuple[str, str, dict | None]] = {}
    for listen in listens:
        track = listen.get('track_metadata', {})
        artist_name = track.get('artist_name', '')
        album_name = track.get('release_name') or ''
        if not artist_name or not album_name:
            continue
        key = (normalize(artist_name), normalize(album_name))
        meta = metadata.get(recording_mbid(listen))
        if key not in unique_albums or (unique_albums[key][2] is None and meta):
            unique_albums[key] = (artist_name, album_name, meta)

    logger.info(f"Found {len(unique_albums)} unique albums in scrobbles")

    new_albums = [entry for entry in unique_albums.values() if not await album_exists(entry[0], entry[1])]
    if not new_albums:
        logger.info("No new albums to store")
        return

    for artist_name, album_name, meta in new_albums:
        await insert_album(_album_row(artist_name, album_name, meta))

    logger.info(f"Finished syncing {len(new_albums)} new albums")
