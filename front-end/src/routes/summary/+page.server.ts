import { env } from '$env/dynamic/private';
import type { PageServerLoad } from './$types';
import type { MusicSummary, NowPlaying } from '$lib/types/summary';

export const load: PageServerLoad = async ({ fetch }) => {
    // $env/dynamic (not static) so the vault address is read at runtime,
    // letting Docker inject it instead of baking it into the build.
    const vault = `http://${env.SCROBBLE_VAULT_IPV4}:${env.SCROBBLE_VAULT_PORT}`;

    // The card is optional, so a slow or failed lookup leaves it out instead of failing the page
    const nowPlaying = fetch(`${vault}/now-playing`, { signal: AbortSignal.timeout(6000) })
        .then(async (response) => (response.ok ? ((await response.json()).now_playing as NowPlaying | null) : null))
        .catch(() => null);

    const response = await fetch(`${vault}/music-summary`);
    if (!response.ok) {
        throw new Error(`music-summary failed: ${response.status} ${response.statusText}`);
    }
    const summary: MusicSummary = await response.json();
    return { summary, nowPlaying: await nowPlaying };
};
