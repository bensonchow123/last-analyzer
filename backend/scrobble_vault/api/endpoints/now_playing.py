from scrobble_vault.services import now_playing as service


async def now_playing():
    """The track playing right now for a now playing card, null when nothing is."""
    return {"now_playing": await service.current()}
