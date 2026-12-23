from __future__ import annotations

DEFAULT_CHUNK_SIZE = 100
CHUNK_SIZES: dict[str, int] = {
    "SIMKL": 500,
    "TRAKT": 500,
    "WETRAKR": 500,
    "BINGEBASE": 500,
    "MDBLIST": 500,
    "PUBLICMETADB": 500,
    "FLICKLIST": 1000,
    "PLEX": 500,
    "JELLYFIN": 500,
    "EMBY": 500,
    "FLOPPY": 500,
    "SCROB": 500,
    "STREMIO": 500,
    "NUVIO": 500,
    "KODI": 500,
    "CROSSWATCH": 5000,
}


def effective_chunk_size(provider_name: str) -> int:
    return CHUNK_SIZES.get(str(provider_name or "").upper(), DEFAULT_CHUNK_SIZE)
