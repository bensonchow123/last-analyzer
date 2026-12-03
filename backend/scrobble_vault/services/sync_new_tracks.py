import logging

from scrobble_vault.db.core import normalize
from scrobble_vault.db.track import track_exists, insert_track
from scrobble_vault.services.listenbrainz import (
    cover_art,
    musicbrainz_url,
    recording_mbid,
    single_artist_mbid,
    top_tags,
    whole_number,
)

logger = logging.getLogger(__name__)


def _track_row(listen: dict, meta: dict | None) -> dict:
    track = listen.get('track_metadata', {})
    info = track.get('additional_info') or {}
    recording = (meta or {}).get('recording') or {}
    release = (meta or {}).get('release') or {}
    mbid = recording_mbid(listen)
    artist_mbid = single_artist_mbid(meta)
    album_title = track.get('release_name') or None
    images = cover_art(release)
    return {
        'name': track.get('track_name'),
        'mbid': mbid,
        'url': musicbrainz_url('recording', mbid),
        # MusicBrainz's length first, the scrobbler's own file length when the recording did not resolve
        'duration': whole_number(recording.get('length')) or whole_number(info.get('duration_ms')),
        'artist_name': track.get('artist_name'),
        'artist_mbid': artist_mbid,
        'artist_url': musicbrainz_url('artist', artist_mbid),
        'album_title': album_title,
        'album_artist': track.get('artist_name') if album_title else None,
        'album_mbid': release.get('mbid'),
        'album_url': musicbrainz_url('release', release.get('mbid')),
        'album_position': str(info['tracknumber']) if info.get('tracknumber') else None,
        'album_image_small': images['small'],
        'album_image_medium': images['medium'],
        'album_image_large': images['large'],
        'album_image_extralarge': images['extralarge'],
        'toptags': top_tags(((meta or {}).get('tag') or {}).get('recording')),
    }


async def sync_new_tracks(listens: list[dict], metadata: dict[str, dict]):
    """
    Store every track in the listens that the tracks table does not have yet.

    Args:
        listens: Listens from ListenBrainz's user listens endpoint
        metadata: Recording metadata keyed by recording mbid
    """
    # A later listen with metadata replaces an earlier one without, so a resolved listen always supplies the duration
    unique_tracks: dict[tuple[str, str], tuple[dict, dict | None]] = {}
    for listen in listens:
        track = listen.get('track_metadata', {})
        artist_name = track.get('artist_name', '')
        track_name = track.get('track_name', '')
        if not artist_name or not track_name:
            continue
        key = (normalize(artist_name), normalize(track_name))
        meta = metadata.get(recording_mbid(listen))
        if key not in unique_tracks or (unique_tracks[key][1] is None and meta):
            unique_tracks[key] = (listen, meta)

    logger.info(f"Found {len(unique_tracks)} unique tracks in scrobbles")

    new_tracks = []
    for listen, meta in unique_tracks.values():
        track = listen['track_metadata']
        if not await track_exists(track['artist_name'], track['track_name']):
            new_tracks.append((listen, meta))

    if not new_tracks:
        logger.info("No new tracks to store")
        return

    for listen, meta in new_tracks:
        await insert_track(_track_row(listen, meta))

    logger.info(f"Finished syncing {len(new_tracks)} new tracks")
