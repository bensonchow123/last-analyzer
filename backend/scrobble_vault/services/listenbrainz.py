import asyncio
import logging
import time
import uuid
from urllib.parse import quote

import aiohttp

from scrobble_vault.env import env

logger = logging.getLogger(__name__)

API_URL = "https://api.listenbrainz.org/1"

# ListenBrainz rejects clients whose User-Agent does not name the app and a way to reach its maintainer
USER_AGENT = f"scrobble_vault/{env.APP_VERSION} ( https://github.com/bensonchow123/last-analyzer )"

# aiohttp defaults to a 5 minute total timeout, which would leave a sync silent for minutes on a dropped network
TIMEOUT = aiohttp.ClientTimeout(total=30)

LISTENS_PER_PAGE = 1000  # the listens endpoint's documented maximum count
METADATA_BATCH = 50  # recordings per metadata POST, no documented cap so it stays modest
MAX_ATTEMPTS = 3
RETRY_PAUSE_SECONDS = 10

_rate_limit_lock = asyncio.Lock()
_next_call_at: float = 0.0


class ListenBrainzError(Exception):
    """A failed call, carrying the body so the log says why."""


def _session() -> aiohttp.ClientSession:
    return aiohttp.ClientSession(timeout=TIMEOUT, headers={"User-Agent": USER_AGENT})


def _seconds(value: str | None, default: float) -> float:
    try:
        return float(value)
    except (TypeError, ValueError):
        return default


async def _call(session: aiohttp.ClientSession, method: str, path: str, attempts: int = MAX_ATTEMPTS, **kwargs) -> dict:
    """One api call, spaced RATE_LIMIT_MS apart, held until the window resets once X-RateLimit-Remaining
    hits 0, and retried on a 429, a 5xx, a 200 that is not json, a timeout or a dropped connection."""
    global _next_call_at
    problem = ""
    for attempt in range(1, attempts + 1):
        async with _rate_limit_lock:
            wait = _next_call_at - time.monotonic()
            if wait > 0:
                await asyncio.sleep(wait)
            # Reserved before sending, so a call cancelled mid request still holds its one second slot
            _next_call_at = time.monotonic() + env.RATE_LIMIT_MS / 1000

            try:
                async with session.request(method, f"{API_URL}{path}", **kwargs) as response:
                    gap = env.RATE_LIMIT_MS / 1000
                    if response.status == 429 or response.headers.get("X-RateLimit-Remaining") == "0":
                        gap = max(gap, _seconds(response.headers.get("X-RateLimit-Reset-In"), 10))
                    _next_call_at = time.monotonic() + gap

                    if response.status == 200 and response.content_type == "application/json":
                        return await response.json()

                    body = (await response.text())[:500]
                    problem = f"HTTP {response.status} {response.content_type} on {path}: {body}"

                    # Any other 4xx is the request's own fault and would fail the same way again
                    if 400 <= response.status < 500 and response.status != 429:
                        raise ListenBrainzError(f"ListenBrainz API error: {problem}")
            except (TimeoutError, aiohttp.ClientError) as e:
                problem = f"{type(e).__name__} on {path}"
                gap = env.RATE_LIMIT_MS / 1000

            # The proxy sometimes answers with an html page, and the same request can take 1s or over 30s
            # minutes apart, so pause and retry
            _next_call_at = time.monotonic() + max(gap, RETRY_PAUSE_SECONDS)
            if attempt < attempts:
                logger.warning(f"ListenBrainz retrying after {problem[:200]}")

    raise ListenBrainzError(f"ListenBrainz gave up after {attempts} attempt{'s' if attempts > 1 else ''}: {problem}")


async def fetch_listen_page(after: int) -> list[dict]:
    """The LISTENS_PER_PAGE listens just above `after` unix seconds, a shorter page means nothing newer is left.

    Docs at https://listenbrainz.readthedocs.io/en/latest/users/api/core.html
    """
    path = f"/user/{quote(env.LISTENBRAINZ_USERNAME or '', safe='')}/listens"
    async with _session() as session:
        data = await _call(session, "GET", path, params={"min_ts": after, "count": LISTENS_PER_PAGE})
    return data["payload"]["listens"]


async def fetch_playing_now() -> dict | None:
    """The listen playing right now, None when nothing is. One attempt, a page waiting on it cannot sit through retries.

    Docs at https://listenbrainz.readthedocs.io/en/latest/users/api/core.html
    """
    path = f"/user/{quote(env.LISTENBRAINZ_USERNAME or '', safe='')}/playing-now"
    async with _session() as session:
        data = await _call(session, "GET", path, attempts=1)
    listens = data["payload"]["listens"]
    return listens[0] if listens else None


async def lookup_recording(artist_name: str, track_name: str, release_name: str | None) -> dict:
    """ListenBrainz's match for a track by name with its release metadata, {} when nothing matches.
    Needs LISTENBRAINZ_TOKEN, the endpoint turned token only to keep scrapers off it.

    Docs at https://listenbrainz.readthedocs.io/en/latest/users/api/metadata.html
    """
    params = {"artist_name": artist_name, "recording_name": track_name, "metadata": "true", "inc": "release"}
    if release_name:
        params["release_name"] = release_name
    headers = {"Authorization": f"Token {env.LISTENBRAINZ_TOKEN}"}
    async with _session() as session:
        return await _call(session, "GET", "/metadata/lookup/", attempts=1, params=params, headers=headers)


async def fetch_recording_metadata(recording_mbids: list[str]) -> dict[str, dict]:
    """Recording, release, artist and tag data keyed by recording mbid, an mbid ListenBrainz cannot resolve is absent.

    Docs at https://listenbrainz.readthedocs.io/en/latest/users/api/metadata.html
    """
    metadata: dict[str, dict] = {}
    async with _session() as session:
        for start in range(0, len(recording_mbids), METADATA_BATCH):
            batch = recording_mbids[start:start + METADATA_BATCH]
            body = {"recording_mbids": batch, "inc": "artist tag release"}
            metadata.update(await _call(session, "POST", "/metadata/recording/", json=body))
    return metadata


def recording_mbid(listen: dict) -> str | None:
    """The mbid ListenBrainz matched first, the scrobbler's otherwise, dropped unless it
    is a uuid since one malformed mbid makes the metadata endpoint 400 its whole batch."""
    track = listen.get("track_metadata", {})
    mapped = (track.get("mbid_mapping") or {}).get("recording_mbid")
    candidate = mapped or (track.get("additional_info") or {}).get("recording_mbid")
    try:
        return str(uuid.UUID(str(candidate))) if candidate else None
    except ValueError:
        return None


def whole_number(value) -> int | None:
    """A scrobbler sent field as an int, None when it is missing or not numeric."""
    try:
        return int(float(value)) if value not in (None, "") else None
    except (TypeError, ValueError):
        return None


def single_artist_mbid(meta: dict | None) -> str | None:
    """Only a single artist credit has one mbid, "A feat. B" resolves to several."""
    artists = ((meta or {}).get("artist") or {}).get("artists") or []
    return artists[0].get("artist_mbid") if len(artists) == 1 else None


def top_tags(tags: list[dict] | None, limit: int = 10) -> list[dict]:
    """Most voted tags first, in the {name, count} shape the embedding text builders read."""
    ranked = sorted(tags or [], key=lambda tag: tag.get("count") or 0, reverse=True)
    picked: dict[str, int] = {}
    for tag in ranked:
        if tag.get("tag") and tag["tag"] not in picked:
            picked[tag["tag"]] = tag.get("count") or 0
    return [{"name": name, "count": count} for name, count in list(picked.items())[:limit]]


def cover_art(release: dict | None) -> dict[str, str | None]:
    """Cover Art Archive thumbnails for the four image size columns, 250px for the small pair and 500px for the large."""
    caa_id = (release or {}).get("caa_id")
    caa_release = (release or {}).get("caa_release_mbid")
    if not caa_id or not caa_release:
        return dict.fromkeys(("small", "medium", "large", "extralarge"))

    base = f"https://coverartarchive.org/release/{caa_release}/{caa_id}"
    return {
        "small": f"{base}-250.jpg",
        "medium": f"{base}-250.jpg",
        "large": f"{base}-500.jpg",
        "extralarge": f"{base}-500.jpg",
    }


def musicbrainz_url(entity: str, mbid: str | None) -> str | None:
    return f"https://musicbrainz.org/{entity}/{mbid}" if mbid else None
