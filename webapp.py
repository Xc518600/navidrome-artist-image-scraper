from __future__ import annotations

import json
import os
import re
import sqlite3
import subprocess
import sys
import threading
import time
import uuid
from collections import Counter
from dataclasses import asdict
from datetime import datetime
from concurrent.futures import ThreadPoolExecutor
from functools import lru_cache
from pathlib import Path
from typing import Dict, List, Optional
from urllib.parse import quote, unquote, urlparse

import requests

import toplist_data
import music_tag_fix
from flask import Flask, abort, jsonify, redirect, render_template, request, send_file, url_for, Response
from mutagen import File as MutagenFile
from mutagen.flac import FLAC, Picture
from mutagen.id3 import APIC, ID3, ID3NoHeaderError, TIT2, TPE1, USLT
from mutagen.mp4 import MP4, MP4Cover

from scrape_artist_images import (
    AlbumFolder,
    ArtistImageResolver,
    IMAGE_EXTENSIONS,
    build_artist_alias_map,
    collect_album_folders,
    load_json,
    probe_tags,
    sha1_text,
    safe_slug,
)

APP_DIR = Path(__file__).resolve().parent
DEFAULT_CONFIG_CANDIDATES = [
    Path(os.environ.get("CONFIG_PATH", "/config/config.json")).expanduser(),
    APP_DIR / "config" / "config.json",
    APP_DIR / "config.json",
]


def pick_existing_path(candidates):
    for candidate in candidates:
        if candidate.exists():
            return candidate.resolve()
    return Path(candidates[0]).resolve()


CONFIG_PATH = pick_existing_path(DEFAULT_CONFIG_CANDIDATES)
REPORT_PATH = Path(os.environ.get("REPORT_PATH", str(CONFIG_PATH.parent / "last-run-report.json"))).expanduser().resolve()
LYRICS_SCAN_CACHE_PATH = Path(os.environ.get("LYRICS_SCAN_CACHE_PATH", str(CONFIG_PATH.parent / "lyrics-scan-cache.json"))).expanduser().resolve()
ALBUM_ART_SCAN_CACHE_PATH = Path(os.environ.get("ALBUM_ART_SCAN_CACHE_PATH", str(CONFIG_PATH.parent / "album-art-scan-cache.json"))).expanduser().resolve()
ARTIST_SCAN_COUNT_CACHE_PATH = Path(os.environ.get("ARTIST_SCAN_COUNT_CACHE_PATH", str(CONFIG_PATH.parent / "artist-scan-count-cache.json"))).expanduser().resolve()
ARTIST_SCAN_COUNT_CACHE_MAX_AGE_SECONDS = int(os.environ.get("ARTIST_SCAN_COUNT_CACHE_MAX_AGE_SECONDS", "600"))
HOST = os.environ.get("WEB_HOST", "0.0.0.0")
PORT = int(os.environ.get("WEB_PORT", "8080"))
DEBUG = os.environ.get("WEB_DEBUG", "0") == "1"
ASSET_VERSION = str(int(time.time()))
PAGE_UPDATED_AT = datetime.now().strftime("%Y-%m-%d %H:%M:%S")

MUSIC_TAG_WEB_DB = Path("/config/music_tag_web/music_tag.db")
MUSIC_TAG_WEB_MEDIA_ROOT = Path("/music")
MIXED_FOLDER_EXACT_PATHS = {
    "/music/自己下载",
}

app = Flask(__name__)


@app.after_request
def _no_cache_html(response):
    """HTML 页面禁缓存：手机浏览器曾因无 Cache-Control 头自缓存旧页面，导致改版后仍显示旧布局。"""
    if response.mimetype == "text/html":
        response.headers["Cache-Control"] = "no-cache, no-store, must-revalidate"
        response.headers["Pragma"] = "no-cache"
        response.headers["Expires"] = "0"
    return response


job_lock = threading.Lock()
job_queue: list[dict] = []  # FIFO 等待队列：{"mode", "overwrite", "target", "queued_at"}
job_queue_lock = threading.Lock()
JOB_QUEUE_MAX = 10
lyrics_candidate_store: dict[str, dict] = {}
song_cover_candidate_store: dict[str, dict] = {}
job_state = {
    "running": False,
    "mode": None,
    "started_at": None,
    "finished_at": None,
    "returncode": None,
    "log": [],
    "command": None,
    "auto_configure": False,
    "target": None,
}
# 轻量扫描类独立槽：与写入类任务并行互不冲突
SCAN_LIGHT_MODES = {"artist-scan-count", "lyrics-scan", "album-art-scan"}
scan_state = {
    "running": False,
    "mode": None,
    "started_at": None,
    "finished_at": None,
    "returncode": None,
    "log": [],
    "command": None,
    "auto_configure": False,
    "target": None,
}
scan_lock = threading.Lock()
scan_queue: list[dict] = []
scan_queue_lock = threading.Lock()
home_bootstrap_state = {
    "running": False,
    "stage": None,
    "started_at": None,
    "finished_at": None,
    "done": False,
    "error": "",
}


def load_json_file(path: Path, default: dict | list | None = None):
    try:
        if path.exists():
            return json.loads(path.read_text(encoding="utf-8"))
    except Exception:
        pass
    if default is None:
        return {}
    return default


def write_json_file(path: Path, payload: dict) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(payload, ensure_ascii=False, indent=2), encoding="utf-8")


def get_config() -> dict:
    return load_json(CONFIG_PATH)


def resolve_music_root(config: dict) -> Path:
    music_root = Path(config["music_root"]).expanduser()
    if not music_root.is_absolute():
        music_root = (CONFIG_PATH.parent / music_root).resolve()
    return music_root.resolve()


def resolve_cache_dir(config: dict) -> Path:
    cache_dir = Path(config.get("cache_dir", "./cache")).expanduser()
    if not cache_dir.is_absolute():
        cache_dir = (CONFIG_PATH.parent / cache_dir).resolve()
    return cache_dir.resolve()


def resolve_export_dir(config: dict) -> Optional[Path]:
    export_dir = config.get("navidrome_export_dir")
    if not export_dir:
        return None
    path = Path(export_dir).expanduser()
    if not path.is_absolute():
        path = (CONFIG_PATH.parent / path).resolve()
    return path.resolve()


def collect_library_file_stats(music_root: Path, extensions: set[str], skip_dirs: List[str]) -> dict:
    song_count = 0
    album_dirs = set()
    for current_root, dirnames, filenames in os.walk(music_root):
        dirnames[:] = [d for d in dirnames if d not in skip_dirs]
        current = Path(current_root)
        matched = [name for name in filenames if (current / name).suffix.lower() in extensions]
        if not matched:
            continue
        song_count += len(matched)
        album_dirs.add(str(current))
    return {
        "songs": song_count,
        "album_dirs": len(album_dirs),
    }


def collect_library_preview_rows(music_root: Path, extensions: set[str], skip_dirs: List[str], limit: int = 120) -> dict:
    song_rows = []
    album_rows = []
    album_seen = set()
    for current_root, dirnames, filenames in os.walk(music_root):
        dirnames[:] = [d for d in dirnames if d not in skip_dirs]
        current = Path(current_root)
        matched = sorted([name for name in filenames if (current / name).suffix.lower() in extensions])
        if not matched:
            continue
        artist_name = current.name
        if str(current) not in album_seen and len(album_rows) < limit:
            album_rows.append({
                "artist": artist_name,
                "path": str(current),
                "source_file": str(current / matched[0]),
                "status": "unknown",
                "mode": "file-scan",
                "has_artist_image": False,
            })
            album_seen.add(str(current))
        for name in matched:
            if len(song_rows) >= limit:
                break
            song_rows.append({
                "artist": artist_name,
                "source_file": str(current / name),
                "folder_path": str(current),
                "status": "unknown",
                "has_artist_image": False,
            })
        if len(song_rows) >= limit and len(album_rows) >= limit:
            break
    return {
        "song_rows": song_rows,
        "album_rows": album_rows,
    }


def collect_song_detail_rows(music_root: Path, extensions: set[str], skip_dirs: List[str], limit: int = 300) -> list[dict]:
    rows = []
    for current_root, dirnames, filenames in os.walk(music_root):
        dirnames[:] = [d for d in dirnames if d not in skip_dirs]
        current = Path(current_root)
        matched = sorted([name for name in filenames if (current / name).suffix.lower() in extensions])
        if not matched:
            continue
        for name in matched:
            if len(rows) >= limit:
                return rows
            audio_path = current / name
            try:
                tags = extract_audio_tags(audio_path)
            except Exception:
                tags = {}
            flags = read_audio_metadata_flags(str(audio_path.resolve()))
            title = str(tags.get("title") or audio_path.stem).strip()
            artist = str(tags.get("artist") or tags.get("album_artist") or tags.get("albumartist") or current.name).strip()
            album = str(tags.get("album") or current.name).strip()
            if artist == current.name and current.name in {"自己下载"}:
                artist = ""
            rows.append({
                "id": str(audio_path.resolve()),
                "title": title,
                "artist": artist,
                "album": album,
                "filename": audio_path.name,
                "source_file": str(audio_path),
                "folder_path": str(current),
                "duration": int(flags.get("duration") or 0),
                "has_embedded_cover": bool(flags.get("has_embedded_cover")),
                "has_embedded_lyrics": bool(flags.get("has_embedded_lyrics")),
                "has_sidecar_lyrics": has_sidecar_lyric(audio_path),
                "suffix": audio_path.suffix.lower(),
                "track": str(tags.get("track") or "").strip(),
                "disc": str(tags.get("disc") or "").strip(),
                "year": str(tags.get("year") or tags.get("date") or "").strip(),
                "genre": str(tags.get("genre") or "").strip(),
                "cover_url": f"/api/song-cover?path={quote(str(audio_path.resolve()), safe='')}",
            })
    return rows


@lru_cache(maxsize=1)
def load_music_tag_web_lyrics_map() -> dict[str, str]:
    if not MUSIC_TAG_WEB_DB.exists():
        return {}
    rows: dict[str, str] = {}
    try:
        conn = sqlite3.connect(MUSIC_TAG_WEB_DB)
        cur = conn.cursor()
        for track_path, lyrics in cur.execute(
            """
            SELECT path, lyrics
            FROM music_track
            WHERE lyrics IS NOT NULL
              AND TRIM(lyrics) != ''
              AND path IS NOT NULL
            """
        ):
            track_path = str(track_path or "").strip()
            lyrics = str(lyrics or "").strip()
            if track_path and lyrics:
                rows[track_path] = lyrics
        conn.close()
    except Exception:
        return {}
    return rows


@lru_cache(maxsize=1)
def load_music_tag_web_lyrics_paths() -> set[str]:
    return set(load_music_tag_web_lyrics_map().keys())


def to_music_tag_web_track_path(audio_path: Path) -> str:
    try:
        relative = audio_path.resolve().relative_to(MUSIC_TAG_WEB_MEDIA_ROOT.resolve())
    except Exception:
        return ""
    return f"/app/media/{relative.as_posix()}"


def has_music_tag_web_db_lyric(audio_path: Path) -> bool:
    track_path = to_music_tag_web_track_path(audio_path)
    if not track_path:
        return False
    return track_path in load_music_tag_web_lyrics_paths()


def _read_id3_fallback_flags(audio_path: Path) -> dict:
    result = {
        "has_embedded_lyrics": False,
        "has_embedded_cover": False,
    }
    try:
        tags = ID3(str(audio_path))
    except Exception:
        return result
    try:
        for key in tags.keys():
            upper = str(key).upper()
            if any(token in upper for token in ["USLT", "SYLT", "LYRICS", "UNSYNCEDLYRICS", "©LYR"]):
                value = tags.get(key)
                if value and str(value).strip():
                    result["has_embedded_lyrics"] = True
            if "APIC" in upper:
                value = tags.get(key)
                if value:
                    result["has_embedded_cover"] = True
    except Exception:
        pass
    return result


@lru_cache(maxsize=4096)
def _read_audio_metadata_flags_cached(audio_path_str: str, stat_signature: tuple[int, int]) -> dict:
    audio_path = Path(audio_path_str)
    result = {
        "has_embedded_lyrics": False,
        "has_embedded_cover": False,
    }
    try:
        audio = MutagenFile(audio_path)
    except Exception:
        return _read_id3_fallback_flags(audio_path)
    if audio is None:
        return _read_id3_fallback_flags(audio_path)

    tags = getattr(audio, "tags", None)
    if tags:
        try:
            for key in tags.keys():
                upper = str(key).upper()
                if any(token in upper for token in ["USLT", "SYLT", "LYRICS", "UNSYNCEDLYRICS", "©LYR"]):
                    value = tags.get(key)
                    if value and str(value).strip():
                        result["has_embedded_lyrics"] = True
                if any(token in upper for token in ["APIC", "COVR", "METADATA_BLOCK_PICTURE"]):
                    value = tags.get(key)
                    if value:
                        result["has_embedded_cover"] = True
        except Exception:
            pass

    if not result["has_embedded_lyrics"]:
        lyrics_attr = getattr(audio, "lyrics", None)
        if lyrics_attr and str(lyrics_attr).strip():
            result["has_embedded_lyrics"] = True

    if not result["has_embedded_cover"]:
        pictures = getattr(audio, "pictures", None)
        if pictures:
            result["has_embedded_cover"] = len(pictures) > 0

    return result


def read_audio_metadata_flags(audio_path_str: str) -> dict:
    audio_path = Path(audio_path_str)
    try:
        stat = audio_path.stat()
        stat_signature = (int(stat.st_mtime_ns), int(stat.st_size))
    except Exception:
        stat_signature = (0, 0)
    return _read_audio_metadata_flags_cached(audio_path_str, stat_signature)


def clear_audio_metadata_flags_cache() -> None:
    _read_audio_metadata_flags_cached.cache_clear()


def has_sidecar_lyric(audio_path: Path) -> bool:
    stem = audio_path.with_suffix("")
    candidates = [
        stem.with_suffix(".lrc"),
        stem.with_suffix(".txt"),
    ]
    return any(p.exists() and p.is_file() for p in candidates)


def has_any_lyric(audio_path: Path, include_embedded: bool = True) -> bool:
    if has_sidecar_lyric(audio_path):
        return True
    if not include_embedded:
        return False
    flags = read_audio_metadata_flags(str(audio_path.resolve()))
    return bool(flags.get("has_embedded_lyrics"))


def build_http_session() -> requests.Session:
    session = requests.Session()
    try:
        config = get_config()
        session.headers.update({
            "User-Agent": config.get("user_agent", "navidrome-artist-image-scraper/0.1")
        })
    except Exception:
        session.headers.update({"User-Agent": "navidrome-artist-image-scraper/0.1"})
    return session


def request_timeout() -> int:
    try:
        return int(get_config().get("request_timeout", 20))
    except Exception:
        return 20


def safe_candidate_token(audio_path: Path, source: str, candidate_id: str) -> str:
    raw = f"{audio_path.resolve()}|{source}|{candidate_id}|{int(time.time())}"
    return sha1_text(raw)


def _candidate_title_artist_score(title_cf: str, artist_cf: str, part_cfs: list[str], candidate_title: str, candidate_artists: list[str]) -> int:
    score = 0
    cand_title_cf = candidate_title.casefold()
    cand_artists_cf = [a.casefold() for a in candidate_artists if a]
    if cand_title_cf == title_cf:
        score += 60
    elif cand_title_cf.startswith(title_cf) or title_cf.startswith(cand_title_cf):
        score += 48
    elif cand_title_cf and (cand_title_cf in title_cf or title_cf in cand_title_cf):
        score += 35

    if any(a == artist_cf for a in cand_artists_cf):
        score += 40
    elif any(any(a == p or a in p or p in a for p in part_cfs) for a in cand_artists_cf):
        score += 32
    elif any(a in artist_cf or artist_cf in a for a in cand_artists_cf):
        score += 20
    return score


def build_lyric_candidates(audio_path: Path, max_candidates: int = 20, store_audio_path: Optional[Path] = None) -> list[dict]:
    context = track_search_context(audio_path)
    candidate_store_audio_path = (store_audio_path or audio_path).resolve()
    title = str(context.get("title") or "").strip()
    artist = str(context.get("artist") or "").strip()
    artist_parts = context.get("artist_parts") or []
    album = str(context.get("album") or "").strip()
    filename_candidates = context.get("filename_candidates") or []
    session = build_http_session()
    candidates: list[dict] = []
    seen_keys: set[tuple[str, str, str]] = set()

    def add_candidate(source: str, candidate_id: str, candidate_title: str, candidate_artists: list[str], album_name: str, lyrics: str, score: int):
        key = (source, candidate_id, lyrics[:120])
        if key in seen_keys or not lyrics.strip():
            return
        seen_keys.add(key)
        token = safe_candidate_token(audio_path, source, candidate_id)
        item = {
            "token": token,
            "source": source,
            "source_label": {
                "lrclib": "LRCLIB",
                "netease": "网易云",
                "qq": "QQ音乐",
                "kugou": "酷狗",
                "kuwo": "酷我",
            }.get(source, source),
            "candidate_id": candidate_id,
            "title": candidate_title,
            "artists": candidate_artists,
            "artist_text": " / ".join([a for a in candidate_artists if a]),
            "album": album_name,
            "score": score,
            "lyrics_preview": lyrics[:180].replace("\n", " / "),
        }
        lyrics_candidate_store[token] = {
            "audio_path": str(candidate_store_audio_path),
            "source": source,
            "candidate_id": candidate_id,
            "lyrics": lyrics,
            "title": candidate_title,
            "artists": candidate_artists,
            "album": album_name,
        }
        candidates.append(item)

    title_cf = title.casefold()
    artist_cf = artist.casefold()
    part_cfs = [_cf_text(p) for p in artist_parts]

    try:
        lrclib_queries = []
        seen_queries = set()

        def add_lrclib_query(track_name: str, artist_name: str, album_name: str = ""):
            key = (track_name.strip(), artist_name.strip(), album_name.strip())
            if not key[0] or key in seen_queries:
                return
            seen_queries.add(key)
            lrclib_queries.append({"track_name": key[0], "artist_name": key[1], "album_name": key[2]})

        for cand in filename_candidates:
            add_lrclib_query(str(cand.get("title") or ""), str(cand.get("artist") or ""), "")
            add_lrclib_query(str(cand.get("title") or ""), str(cand.get("artist") or ""), album)
        add_lrclib_query(title, artist, album)
        for part in artist_parts:
            add_lrclib_query(title, part, album)
            add_lrclib_query(title, part, "")
        add_lrclib_query(title, artist, "")

        for params in lrclib_queries[:8]:
            resp = session.get("https://lrclib.net/api/search", params=params, timeout=min(request_timeout(), 8))
            resp.raise_for_status()
            items = resp.json() or []
            for item in items[:6]:
                lyrics = str((item.get("syncedLyrics") or item.get("plainLyrics") or "")).strip()
                if not lyrics:
                    continue
                candidate_title = str(item.get("trackName") or "").strip()
                candidate_artist = str(item.get("artistName") or "").strip()
                candidate_album = str(item.get("albumName") or "").strip()
                score = _candidate_title_artist_score(title_cf, artist_cf, part_cfs, candidate_title, [candidate_artist])
                add_candidate("lrclib", str(item.get("id") or f"{candidate_title}|{candidate_artist}"), candidate_title, [candidate_artist], candidate_album, lyrics, score)
    except Exception:
        pass

    try:
        netease_terms = []
        seen_terms = set()

        def add_term(term: str):
            term = term.strip()
            if term and term not in seen_terms:
                seen_terms.add(term)
                netease_terms.append(term)

        for cand in filename_candidates:
            add_term(f"{cand.get('title', '')} {cand.get('artist', '')}")
            add_term(str(cand.get("title") or ""))
        for part in artist_parts:
            add_term(f"{title} {part}")
        add_term(f"{title} {artist}")
        add_term(title)

        for term in netease_terms[:6]:
            resp = session.get(
                "https://music.163.com/api/cloudsearch/pc",
                params={"s": term, "type": "1", "limit": "10", "offset": "0"},
                headers={"Referer": "https://music.163.com/"},
                timeout=min(request_timeout(), 8),
            )
            resp.raise_for_status()
            songs = ((resp.json() or {}).get("result") or {}).get("songs") or []
            for song in songs[:6]:
                song_id = str(song.get("id") or "").strip()
                if not song_id:
                    continue
                lyric_resp = session.get(
                    "https://music.163.com/api/song/lyric",
                    params={"id": song_id, "lv": "1", "kv": "1", "tv": "-1"},
                    headers={"Referer": "https://music.163.com/"},
                    timeout=min(request_timeout(), 8),
                )
                lyric_resp.raise_for_status()
                lyric_data = lyric_resp.json() or {}
                lyrics = str(((lyric_data.get("lrc") or {}).get("lyric") or (lyric_data.get("klyric") or {}).get("lyric") or "")).strip()
                if not lyrics:
                    continue
                candidate_title = str(song.get("name") or "").strip()
                candidate_artists = [str(a.get("name") or "").strip() for a in (song.get("ar") or []) if a.get("name")]
                candidate_album = str(((song.get("al") or {}).get("name") or "")).strip()
                score = _candidate_title_artist_score(title_cf, artist_cf, part_cfs, candidate_title, candidate_artists)
                candidate_title_cf = candidate_title.casefold()
                candidate_album_cf = candidate_album.casefold()
                if candidate_title_cf == "渡情" or candidate_title_cf.endswith("渡情"):
                    score += 12
                if candidate_album_cf and ("新白娘子传奇" in candidate_album_cf or "白娘子" in candidate_album_cf):
                    score += 10
                if is_lyric_title_mismatch_guard(title, candidate_title):
                    score = min(score, 34)
                add_candidate("netease", song_id, candidate_title, candidate_artists, candidate_album, lyrics, score)
    except Exception:
        pass

    try:
        kuwo_candidates = search_kuwo_song_candidates(str(audio_path.resolve()), limit=6)
        if kuwo_candidates.get("ok"):
            for match in (kuwo_candidates.get("matches") or [])[:4]:
                item = match.get("item") or {}
                lyrics = fetch_kuwo_candidate_lyric(item)
                add_candidate(
                    "kuwo",
                    str(item.get("rid") or item.get("musicrid") or item.get("id") or "kuwo"),
                    str(item.get("name") or title),
                    [str(item.get("artist") or artist).strip()],
                    str(item.get("album") or "").strip(),
                    lyrics,
                    int(match.get("score") or 0),
                )
    except Exception:
        pass

    try:
        kugou_candidates = search_kugou_song_candidates(str(audio_path.resolve()), limit=6)
        if kugou_candidates.get("ok"):
            for match in (kugou_candidates.get("matches") or [])[:4]:
                item = match.get("item") or {}
                lyrics = fetch_kugou_candidate_lyric(item)
                add_candidate(
                    "kugou",
                    str(item.get("id") or item.get("accesskey") or "kugou"),
                    str(item.get("song") or title),
                    [str(item.get("singer") or artist).strip()],
                    str(item.get("album") or "").strip(),
                    lyrics,
                    int(match.get("score") or 0),
                )
    except Exception:
        pass

    try:
        qq_candidates = search_qq_song_candidates(str(audio_path.resolve()), limit=6)
        if qq_candidates.get("ok"):
            for match in (qq_candidates.get("matches") or [])[:4]:
                item = match.get("item") or {}
                singers = item.get("singer") or []
                lyrics = fetch_qq_candidate_lyric(item)
                add_candidate(
                    "qq",
                    str(item.get("songmid") or item.get("songid") or "qq"),
                    str(item.get("songname") or item.get("title") or title),
                    [str(s.get("name") or "").strip() for s in singers if s.get("name")] or [artist],
                    str(item.get("albumname") or "").strip(),
                    lyrics,
                    int(match.get("score") or 0),
                )
    except Exception:
        pass

    candidates.sort(key=lambda item: (-int(item.get("score") or 0), item.get("source") or "", item.get("title") or ""))
    return candidates[:max_candidates]


def track_search_context(audio_path: Path) -> dict:
    tags = probe_tags(audio_path)
    title = tags.get("title") or audio_path.stem
    artist = tags.get("artist") or tags.get("album_artist") or tags.get("albumartist") or audio_path.parent.name
    album = tags.get("album") or audio_path.parent.name

    raw_artists = [str(artist).strip()] if artist else []
    artist_parts = []
    for chunk in raw_artists:
        for piece in chunk.replace(';', ',').replace('；', ',').split(','):
            piece = piece.strip()
            if piece and piece not in artist_parts:
                artist_parts.append(piece)
    if not artist_parts and artist:
        artist_parts = [str(artist).strip()]

    filename_candidates = []
    stem = audio_path.stem.strip()
    separators = [' – ', ' - ']
    for sep in separators:
        if sep in stem:
            left, right = stem.split(sep, 1)
            filename_candidates.append({'artist': left.strip(), 'title': right.strip()})
            right_clean = right.replace('(Single Version)', '').replace('（Single Version）', '').strip()
            right_parts = [p for p in right_clean.split() if p.strip()]
            if len(right_parts) >= 2:
                filename_candidates.append({'artist': right_parts[0].strip(), 'title': ' '.join(right_parts[1:]).strip()})
            break

    normalized_candidates = []
    seen_candidates = set()

    def add_candidate(cand_artist: str, cand_title: str):
        cand_artist = cand_artist.strip()
        cand_title = cand_title.strip()
        cand_title = cand_title.replace('(Single Version)', '').replace('（Single Version）', '').strip()
        key = (cand_artist, cand_title)
        if cand_artist and cand_title and key not in seen_candidates:
            seen_candidates.add(key)
            normalized_candidates.append({'artist': cand_artist, 'title': cand_title})

    raw_title = str(title).strip()
    if '《' in raw_title and '》' in raw_title:
        before = raw_title.split('《', 1)[0].strip()
        inside = raw_title.split('《', 1)[1].split('》', 1)[0].strip()
        if before and inside:
            add_candidate(before, inside)

    for item in filename_candidates:
        cand_artist = item['artist'].strip()
        cand_title = item['title'].strip()
        if '《' in cand_title and '》' in cand_title:
            before = cand_title.split('《', 1)[0].strip()
            inside = cand_title.split('《', 1)[1].split('》', 1)[0].strip()
            if before and inside:
                add_candidate(before, inside)
        add_candidate(cand_artist, cand_title)

    return {
        "title": raw_title,
        "artist": str(artist).strip(),
        "artist_parts": artist_parts,
        "album": str(album).strip(),
        "filename_candidates": normalized_candidates,
    }


@lru_cache(maxsize=4096)
def search_lrclib_lyrics(audio_path_str: str) -> dict:
    audio_path = Path(audio_path_str)
    context = track_search_context(audio_path)
    title = context["title"]
    artist = context["artist"]
    album = context["album"]
    artist_parts = context.get("artist_parts") or []
    filename_candidates = context.get("filename_candidates") or []
    if not title or not artist:
        return {"ok": False, "error": "missing-title-or-artist"}

    session = build_http_session()
    query_variants = []
    seen = set()

    def add_query(track_name: str, artist_name: str, album_name: str = ""):
        key = (track_name.strip(), artist_name.strip(), album_name.strip())
        if key in seen:
            return
        seen.add(key)
        query_variants.append({
            "track_name": track_name.strip(),
            "artist_name": artist_name.strip(),
            "album_name": album_name.strip(),
        })

    for cand in filename_candidates:
        add_query(cand['title'], cand['artist'], "")
        add_query(cand['title'], cand['artist'], album)

    add_query(title, artist, album)
    for part in artist_parts:
        add_query(title, part, album)
        add_query(title, part, "")
    add_query(title, artist, "")

    filename_candidate_keys = {
        (cand['title'].strip(), cand['artist'].strip(), '' ) for cand in filename_candidates
    } | {
        (cand['title'].strip(), cand['artist'].strip(), album.strip()) for cand in filename_candidates
    }

    ordered_queries = []
    seen_ordered = set()
    for q in query_variants:
        artist_name = q.get('artist_name', '').strip()
        track_name = q.get('track_name', '').strip()
        album_name = q.get('album_name', '').strip()
        priority = 0
        if (track_name, artist_name, album_name) in filename_candidate_keys:
            priority = 0 if album_name else 1
        elif artist_name in artist_parts:
            priority = 2 if album_name else 3
        elif artist_name == artist:
            priority = 4 if album_name else 5
        else:
            priority = 6
        key = (priority, track_name, artist_name, album_name)
        if key in seen_ordered:
            continue
        seen_ordered.add(key)
        ordered_queries.append((priority, q))
    ordered_queries.sort(key=lambda x: x[0])

    best = None
    near_matches = []
    errors = []
    title_cf = title.casefold()
    artist_cf = artist.casefold()
    part_cfs = [_cf_text(p) for p in artist_parts]

    def score_lrclib_item(params: dict, item: dict):
        plain = (item.get("plainLyrics") or "").strip()
        synced = (item.get("syncedLyrics") or "").strip()
        lyrics = synced or plain
        if not lyrics:
            return None
        candidate_title = str(item.get("trackName") or "").strip().casefold()
        candidate_artist = str(item.get("artistName") or "").strip().casefold()
        score = 0
        if candidate_title == title_cf:
            score += 60
        elif candidate_title.startswith(title_cf) or title_cf.startswith(candidate_title):
            score += 48
        elif candidate_title and (candidate_title in title_cf or title_cf in candidate_title):
            score += 35

        if candidate_artist == artist_cf:
            score += 40
        elif candidate_artist and any(candidate_artist == p or candidate_artist in p or p in candidate_artist for p in part_cfs):
            score += 32
        elif candidate_artist and (candidate_artist in artist_cf or artist_cf in candidate_artist):
            score += 20

        if params.get('artist_name') and params['artist_name'].casefold() == candidate_artist:
            score += 8
        return (score, lyrics, item, params)

    for _, params in ordered_queries:
        append_job_log(f"[INFO] lrclib query -> track={params['track_name']} artist={params['artist_name']} album={params['album_name']}")
        try:
            resp = session.get("https://lrclib.net/api/search", params=params, timeout=min(request_timeout(), 8))
            resp.raise_for_status()
            items = resp.json() or []
            append_job_log(f"[INFO] lrclib result count={len(items)} for artist={params['artist_name'] or '-'}")
            for item in items:
                scored = score_lrclib_item(params, item)
                if not scored:
                    continue
                if best is None or scored[0] > best[0]:
                    best = scored
            if best and best[0] >= 72:
                append_job_log(f"[INFO] lrclib early match score={best[0]} artist={params['artist_name'] or '-'}")
                break
        except Exception as exc:
            errors.append(str(exc))
            append_job_log(f"[WARN] lrclib query failed for artist={params['artist_name'] or '-'} :: {exc}")

    if not best or best[0] < 55:
        return {"ok": False, "error": "lrclib-no-confident-match", "context": context, "queries": query_variants, "errors": errors}
    return {
        "ok": True,
        "lyrics": best[1],
        "source": "lrclib",
        "context": context,
        "candidate": best[2],
        "query": best[3],
    }


def search_netease_lyrics(audio_path_str: str) -> dict:
    audio_path = Path(audio_path_str)
    context = track_search_context(audio_path)
    title = context["title"]
    artist = context["artist"]
    artist_parts = context.get("artist_parts") or []
    filename_candidates = context.get("filename_candidates") or []
    if not title:
        return {"ok": False, "error": "missing-title", "context": context}

    session = build_http_session()
    query_terms = []
    seen = set()

    def add_term(term: str):
        t = term.strip()
        if not t or t in seen:
            return
        seen.add(t)
        query_terms.append(t)

    for cand in filename_candidates:
        add_term(f"{cand['title']} {cand['artist']}")
        add_term(cand['title'])
    for part in artist_parts:
        add_term(f"{title} {part}")
    add_term(f"{title} {artist}")
    add_term(title)

    title_cf = title.casefold()
    artist_cf = artist.casefold()
    part_cfs = [_cf_text(p) for p in artist_parts]
    preferred_title = title
    preferred_artist = artist
    if filename_candidates:
        top = filename_candidates[0]
        preferred_title = str(top.get('title') or preferred_title).strip() or preferred_title
        preferred_artist = str(top.get('artist') or preferred_artist).strip() or preferred_artist
    preferred_title_cf = _cf_text(preferred_title)
    preferred_artist_cf = _cf_text(preferred_artist)
    best = None
    near_matches = []
    errors = []

    for term in query_terms:
        append_job_log(f"[INFO] netease query -> {term}")
        try:
            resp = session.get(
                "https://music.163.com/api/cloudsearch/pc",
                params={"s": term, "type": "1", "limit": "10", "offset": "0"},
                headers={"Referer": "https://music.163.com/"},
                timeout=min(request_timeout(), 8),
            )
            resp.raise_for_status()
            songs = ((resp.json() or {}).get("result") or {}).get("songs") or []
            append_job_log(f"[INFO] netease result count={len(songs)} for term={term}")
        except Exception as exc:
            errors.append(str(exc))
            append_job_log(f"[WARN] netease query failed for term={term} :: {exc}")
            continue

        for song in songs:
            song_name = str(song.get("name") or "").strip().casefold()
            candidate_title_raw = str(song.get("name") or "").strip()
            artists = [str(a.get("name") or "").strip() for a in (song.get("ar") or []) if a.get("name")]
            artists_cf = [a.casefold() for a in artists]
            score = 0
            if song_name == preferred_title_cf:
                score += 80
            elif song_name == title_cf:
                score += 60
            elif song_name.startswith(preferred_title_cf) or preferred_title_cf.startswith(song_name):
                score += 64
            elif song_name and (song_name in preferred_title_cf or preferred_title_cf in song_name):
                score += 48
            elif song_name.startswith(title_cf) or title_cf.startswith(song_name):
                score += 36
            elif song_name and (song_name in title_cf or title_cf in song_name):
                score += 24

            if any(a == preferred_artist_cf for a in artists_cf):
                score += 55
            elif any(a == artist_cf for a in artists_cf):
                score += 40
            elif any(any(a == p or a in p or p in a for p in part_cfs) for a in artists_cf):
                score += 32
            elif any(a in preferred_artist_cf or preferred_artist_cf in a for a in artists_cf):
                score += 28
            elif any(a in artist_cf or artist_cf in a for a in artists_cf):
                score += 20

            if term == f"{preferred_title} {preferred_artist}" and song_name == preferred_title_cf and any(a == preferred_artist_cf for a in artists_cf):
                score += 25

            if is_lyric_title_mismatch_guard(preferred_title, candidate_title_raw) or is_lyric_title_mismatch_guard(title, candidate_title_raw):
                score = min(score, 34)

            near_matches.append({"score": score, "song": song, "term": term})

            if _is_strict_lyric_match(title, artist, candidate_title_raw, artists, preferred_title, preferred_artist):
                best = (max(score, 140), song, term)
                break
        if best is not None:
            append_job_log(f"[INFO] netease strict match term={best[2]}")
            break

    near_matches.sort(key=lambda item: -int(item.get("score") or 0))

    if not best:
        if near_matches[:5]:
            append_job_log("[INFO] netease top near matches -> " + "; ".join([
                f"score={m.get('score')} title={str((m.get('song') or {}).get('name') or '').strip()} artists={'/'.join([str(a.get('name') or '').strip() for a in (((m.get('song') or {}).get('ar') or [])) if a.get('name')])}"
                for m in near_matches[:5]
            ]))
        return {"ok": False, "error": "netease-no-strict-match", "context": context, "errors": errors}

    song_id = best[1].get("id")
    if not song_id:
        return {"ok": False, "error": "netease-missing-song-id", "context": context}

    try:
        resp = session.get(
            "https://music.163.com/api/song/lyric",
            params={"id": str(song_id), "lv": "1", "kv": "1", "tv": "-1"},
            headers={"Referer": "https://music.163.com/"},
            timeout=min(request_timeout(), 8),
        )
        resp.raise_for_status()
        data = resp.json() or {}
        lyric = ((data.get("lrc") or {}).get("lyric") or "").strip()
        if not lyric:
            lyric = ((data.get("klyric") or {}).get("lyric") or "").strip()
    except Exception as exc:
        return {"ok": False, "error": f"netease-lyric-fetch-failed: {exc}", "context": context}

    if not lyric:
        return {"ok": False, "error": "netease-empty-lyric", "context": context}
    return {
        "ok": True,
        "lyrics": lyric,
        "source": "netease",
        "context": context,
        "candidate": best[1],
    }


try:
    from zhconv import convert as _zhconv_convert
except Exception:  # zhconv 缺失时退化为普通 casefold
    _zhconv_convert = None


def _cf_text(value: str) -> str:
    """匹配归一化：casefold + 繁体转简体（借鉴 music-tag-web match_score）"""
    text = str(value or "").strip().casefold()
    if _zhconv_convert is not None and text:
        try:
            text = _zhconv_convert(text, "zh-cn")
        except Exception:
            pass
    return text


def _kuwo_headers() -> dict:
    """酷我请求头：随机 token + sha1/md5 Cross，绕过 Hm 风控（借鉴 music-tag-web KuwoClient）"""
    import hashlib
    import random
    token = "".join(random.choices("0123456789abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ", k=32))
    cross = hashlib.md5(hashlib.sha1(token.encode("utf-8")).hexdigest().encode("utf-8")).hexdigest()
    return {
        "Referer": "https://www.kuwo.cn/",
        "User-Agent": "Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/114.0.0.0 Safari/537.36",
        "Accept": "application/json,text/plain,*/*",
        "Cross": cross,
        "Cookie": f"Hm_token={token}",
    }


def _kuwo_query_value(term: str) -> str:
    """酷我 r.s 老接口要求 GBK 编码查询词，UTF-8 会被判 0 命中；GBK 编不了的字符回退 UTF-8"""
    from urllib.parse import quote
    text = str(term or "").strip()
    if not text:
        return ""
    try:
        return quote(text.encode("gbk"))
    except UnicodeEncodeError:
        return quote(text)


def _kuwo_parse_search_payload(resp):
    """酷我 r.s 的 rformat=json 返回 GBK 编码的单引号 dict 字面量，标准 json 解不了"""
    import ast as _ast
    resp.encoding = "gbk"
    text = resp.text or ""
    try:
        return json.loads(text)
    except Exception:
        pass
    try:
        return _ast.literal_eval(text)
    except Exception:
        return {}


def _has_lyric_variant_marker(title: str) -> bool:
    text = str(title or "").strip().casefold()
    if not text:
        return False
    markers = [
        "live", "dj", "remix", "mix", "demo", "cover", "伴奏", "纯音乐", "instrumental",
        "版", "版本", "片段", "片尾", "片头", "主题曲", "插曲", "现场", "合唱", "对唱",
        "翻唱", "改编", "新版", "原版", "粤语", "国语", "英文版", "dj版", "live版",
    ]
    return any(marker in text for marker in markers)


def _strip_year_suffix(title: str) -> str:
    text = str(title or "").strip()
    if not text:
        return ""
    return re.sub(r"(?:\s*[-_（(【\[]?\s*)(19|20)\d{2}(?:\s*[）)】\]]?)$", "", text).strip()


def _is_strict_lyric_match(title: str, artist: str, candidate_title: str, candidate_artists: list[str], preferred_title: str = "", preferred_artist: str = "") -> bool:
    source_title = str(preferred_title or title or "").strip()
    source_artist = str(preferred_artist or artist or "").strip()
    source_title_cf = _cf_text(source_title)
    source_artist_cf = _cf_text(source_artist)
    candidate_title_cf = _cf_text(str(candidate_title or "").strip())
    candidate_artists_cf = [_cf_text(str(a or "").strip()) for a in (candidate_artists or []) if str(a or "").strip()]
    base_source_title = _strip_year_suffix(source_title)
    base_candidate_title = _strip_year_suffix(candidate_title)
    base_source_title_cf = _cf_text(base_source_title)
    base_candidate_title_cf = _cf_text(base_candidate_title)

    if not source_title_cf or not source_artist_cf or not candidate_title_cf or not candidate_artists_cf:
        return False
    if is_lyric_title_mismatch_guard(source_title, candidate_title):
        return False
    if _has_lyric_variant_marker(candidate_title) and candidate_title_cf != source_title_cf:
        return False
    if source_artist_cf not in candidate_artists_cf:
        return False
    if candidate_title_cf == source_title_cf:
        return True
    if base_source_title_cf and base_candidate_title_cf and base_source_title_cf == base_candidate_title_cf:
        return True
    return False


def _score_song_candidate(title_cf: str, artist_cf: str, part_cfs: list[str], preferred_title_cf: str, preferred_artist_cf: str, song_name: str, artists: list[str], boost_exact_combo: bool = False) -> int:
    song_name_cf = _cf_text(song_name)
    artists_cf = [_cf_text(a) for a in artists if a]
    score = 0
    if song_name_cf == preferred_title_cf:
        score += 80
    elif song_name_cf == title_cf:
        score += 60
    elif song_name_cf.startswith(preferred_title_cf) or preferred_title_cf.startswith(song_name_cf):
        score += 64
    elif song_name_cf and (song_name_cf in preferred_title_cf or preferred_title_cf in song_name_cf):
        score += 48
    elif song_name_cf.startswith(title_cf) or title_cf.startswith(song_name_cf):
        score += 36
    elif song_name_cf and (song_name_cf in title_cf or title_cf in song_name_cf):
        score += 24

    if any(a == preferred_artist_cf for a in artists_cf):
        score += 55
    elif any(a == artist_cf for a in artists_cf):
        score += 40
    elif any(any(a == p or a in p or p in a for p in part_cfs) for a in artists_cf):
        score += 32
    elif any(a in preferred_artist_cf or preferred_artist_cf in a for a in artists_cf):
        score += 28
    elif any(a in artist_cf or artist_cf in a for a in artists_cf):
        score += 20
    elif artist_cf or preferred_artist_cf:
        # 艺人惩罚项：本地有艺人名但候选完全对不上，强力降权防错配（借鉴 music-tag-web -2 惩罚）
        score -= 25

    if boost_exact_combo and song_name_cf == preferred_title_cf and any(a == preferred_artist_cf for a in artists_cf):
        score += 25
    return score


def is_lyric_title_mismatch_guard(source_title: str, candidate_title: str) -> bool:
    source_title = str(source_title or "").strip()
    candidate_title = str(candidate_title or "").strip()
    source_cf = source_title.casefold()
    candidate_cf = candidate_title.casefold()
    if not source_cf or not candidate_cf:
        return False
    if source_cf == candidate_cf:
        return False
    if candidate_cf in source_cf or source_cf in candidate_cf:
        return False
    if (source_title, candidate_title) == ("同船共渡情意深", "渡情"):
        return True
    if source_cf.endswith("情意深") and candidate_cf == "渡情":
        return True
    return False


def is_lyric_title_mismatch_guard(source_title: str, candidate_title: str) -> bool:
    source_cf = str(source_title or "").strip().casefold()
    candidate_cf = str(candidate_title or "").strip().casefold()
    if not source_cf or not candidate_cf:
        return False
    guarded_pairs = {
        ("同船共渡情意深", "渡情"),
    }
    if (source_title.strip(), candidate_title.strip()) in guarded_pairs:
        return True
    if source_cf == candidate_cf:
        return False
    if candidate_cf in source_cf or source_cf in candidate_cf:
        return False
    if source_cf.endswith("情意深") and candidate_cf == "渡情":
        return True
    return False


def _build_lyric_query_terms(context: dict) -> tuple[list[str], str, str, list[str], str, str]:
    title = context["title"]
    artist = context["artist"]
    artist_parts = context.get("artist_parts") or []
    filename_candidates = context.get("filename_candidates") or []
    query_terms = []
    seen = set()

    def add_term(term: str):
        t = term.strip()
        if not t or t in seen:
            return
        seen.add(t)
        query_terms.append(t)

    for cand in filename_candidates:
        add_term(f"{cand['title']} {cand['artist']}")
        add_term(cand['title'])
    for part in artist_parts:
        add_term(f"{title} {part}")
    add_term(f"{title} {artist}")
    add_term(title)

    preferred_title = title
    preferred_artist = artist
    if filename_candidates:
        top = filename_candidates[0]
        preferred_title = str(top.get('title') or preferred_title).strip() or preferred_title
        preferred_artist = str(top.get('artist') or preferred_artist).strip() or preferred_artist
    return query_terms, preferred_title, preferred_artist, artist_parts, title, artist


def _build_kuwo_query_terms(context: dict) -> tuple[list[str], str, str, list[str], str, str]:
    query_terms, preferred_title, preferred_artist, artist_parts, raw_title, raw_artist = _build_lyric_query_terms(context)
    seen = set()
    kuwo_terms = []

    def simplify_title(value: str) -> str:
        text = str(value or '').strip()
        if not text:
            return ''
        text = re.sub(r'[（(][^）)]*[）)]', ' ', text)
        text = re.sub(r'\b(?:single version|album version|japanese ver\.?|japanese version|ver\.?|version)\b', ' ', text, flags=re.I)
        text = text.replace('离开吧', ' ')
        text = re.sub(r'\s+', ' ', text).strip(' -_/')
        return text.strip()

    def add_term(term: str):
        t = str(term or '').strip()
        if not t or t in seen:
            return
        seen.add(t)
        kuwo_terms.append(t)

    for term in query_terms:
        add_term(term)
    simplified_title = simplify_title(preferred_title) or simplify_title(raw_title)
    if simplified_title:
        add_term(f"{simplified_title} {preferred_artist}".strip())
        for part in artist_parts:
            add_term(f"{simplified_title} {part}".strip())
        add_term(simplified_title)
    add_term(preferred_artist)
    for part in artist_parts:
        add_term(part)
    return kuwo_terms, preferred_title, preferred_artist, artist_parts, raw_title, raw_artist


def search_qq_song_candidates(audio_path_str: str, limit: int = 10) -> dict:
    audio_path = Path(audio_path_str)
    context = track_search_context(audio_path)
    title = context["title"]
    if not title:
        return {"ok": False, "error": "missing-title", "context": context}

    session = build_http_session()
    query_terms, preferred_title, preferred_artist, artist_parts, raw_title, raw_artist = _build_lyric_query_terms(context)
    title_cf = _cf_text(raw_title)
    artist_cf = _cf_text(raw_artist)
    part_cfs = [_cf_text(p) for p in artist_parts]
    preferred_title_cf = _cf_text(preferred_title)
    preferred_artist_cf = _cf_text(preferred_artist)
    matches = []
    seen = set()
    errors = []

    for term in query_terms[:6]:
        try:
            resp = session.get(
                "https://c6.y.qq.com/splcloud/fcgi-bin/smartbox_new.fcg",
                params={"key": term, "format": "json"},
                headers={"Referer": "https://y.qq.com/", "Origin": "https://y.qq.com"},
                timeout=min(request_timeout(), 8),
            )
            resp.raise_for_status()
            items = ((((resp.json() or {}).get("data") or {}).get("song") or {}).get("itemlist") or [])
        except Exception as exc:
            errors.append(str(exc))
            continue

        for raw_item in items:
            songmid = str(raw_item.get("mid") or raw_item.get("songmid") or "").strip()
            if not songmid or songmid in seen:
                continue
            seen.add(songmid)
            song_name = str(raw_item.get("name") or raw_item.get("songname") or raw_item.get("title") or "").strip()
            singer_text = str(raw_item.get("singer") or "").strip()
            artists = [part.strip() for part in singer_text.split("/") if part.strip()]
            item = {
                "songmid": songmid,
                "songname": song_name,
                "title": song_name,
                "singer": [{"name": artist} for artist in artists],
            }
            score = _score_song_candidate(title_cf, artist_cf, part_cfs, preferred_title_cf, preferred_artist_cf, song_name, artists, boost_exact_combo=True)
            matches.append({"score": score, "item": item, "term": term})

    matches.sort(key=lambda x: -int(x.get("score") or 0))
    if not matches:
        return {"ok": False, "error": "qq-no-candidates", "context": context, "errors": errors}
    return {"ok": True, "context": context, "matches": matches[:limit]}


def search_kugou_song_candidates(audio_path_str: str, limit: int = 10) -> dict:
    audio_path = Path(audio_path_str)
    context = track_search_context(audio_path)
    title = context["title"]
    if not title:
        return {"ok": False, "error": "missing-title", "context": context}

    session = build_http_session()
    query_terms, preferred_title, preferred_artist, artist_parts, raw_title, raw_artist = _build_lyric_query_terms(context)
    title_cf = _cf_text(raw_title)
    artist_cf = _cf_text(raw_artist)
    part_cfs = [_cf_text(p) for p in artist_parts]
    preferred_title_cf = _cf_text(preferred_title)
    preferred_artist_cf = _cf_text(preferred_artist)
    matches = []
    seen = set()
    errors = []

    for term in query_terms[:6]:
        try:
            resp = session.get(
                "http://lyrics.kugou.com/search",
                params={"keyword": term, "page": "1", "pagesize": str(limit), "ver": "1", "client": "pc"},
                timeout=min(request_timeout(), 8),
            )
            resp.raise_for_status()
            items = (resp.json() or {}).get("candidates") or []
        except Exception as exc:
            errors.append(str(exc))
            continue

        for item in items:
            candidate_id = f"{item.get('id') or ''}|{item.get('accesskey') or ''}"
            if candidate_id in seen:
                continue
            seen.add(candidate_id)
            song_name = str(item.get("song") or "").strip()
            artists = [str(item.get("singer") or "").strip()]
            score = _score_song_candidate(title_cf, artist_cf, part_cfs, preferred_title_cf, preferred_artist_cf, song_name, artists, boost_exact_combo=True)
            matches.append({"score": score, "item": item, "term": term})

    matches.sort(key=lambda x: -int(x.get("score") or 0))
    if not matches:
        return {"ok": False, "error": "kugou-no-candidates", "context": context, "errors": errors}
    return {"ok": True, "context": context, "matches": matches[:limit]}


def _normalize_kuwo_music_id(candidate: dict) -> str:
    raw = ""
    for key in ("rid", "musicrid", "id", "MUSICRID", "MUSICRIDID", "DC_TARGETID"):
        raw = str(candidate.get(key) or "").strip()
        if raw:
            break
    if raw.startswith("MUSIC_"):
        return raw.split("MUSIC_", 1)[1]
    if "_" in raw:
        tail = raw.rsplit("_", 1)[-1].strip()
        if tail.isdigit():
            return tail
    return raw


def _format_kuwo_time_tag(raw: str) -> str:
    raw = str(raw or "").strip()
    if not raw:
        return ""
    if ":" in raw:
        base, dot, frac = raw.partition(".")
        parts = [p.strip() for p in base.split(":") if p.strip() != ""]
        if len(parts) >= 2:
            minute = parts[-2].zfill(2)
            second = parts[-1].zfill(2)
            fraction = (frac[:2] if dot else "")
            if len(fraction) == 1:
                fraction += "0"
            if len(fraction) < 2:
                fraction = "00"
            return f"{minute}:{second}.{fraction}"
        return ""
    try:
        total = float(raw)
    except Exception:
        return ""
    minute = int(total // 60)
    second = int(total % 60)
    fraction = int(round((total - int(total)) * 100))
    if fraction >= 100:
        fraction = 0
        second += 1
    if second >= 60:
        second -= 60
        minute += 1
    return f"{minute:02d}:{second:02d}.{fraction:02d}"


def _extract_kuwo_music_items(payload) -> list:
    if isinstance(payload, dict):
        items = payload.get("abslist") or payload.get("data") or []
        return items if isinstance(items, list) else []
    if not isinstance(payload, str):
        return []
    text = payload.strip()
    if not text:
        return []
    rows = []
    current = {}
    for raw_line in text.splitlines():
        line = raw_line.strip()
        if not line or "=" not in line:
            continue
        key, value = line.split("=", 1)
        key = key.strip()
        value = value.strip()
        if key == "MUSICRID" and current:
            rows.append(current)
            current = {}
        current[key] = value
    if current:
        rows.append(current)
    return rows


def _extract_kuwo_lyric_text(data: dict) -> str:
    if not isinstance(data, dict):
        return ""
    payload = data.get("data") if isinstance(data.get("data"), dict) else data
    raw_lyric = str(payload.get("lrclist") or payload.get("lrcList") or "").strip()
    if raw_lyric and raw_lyric not in ("[]", "{}"):
        return raw_lyric
    lrclist = payload.get("lrclist") or payload.get("lrcList") or payload.get("lrclines") or []
    if not isinstance(lrclist, list):
        return ""
    rows = []
    for item in lrclist:
        line = str(item.get("lineLyric") or item.get("line_lyric") or item.get("text") or "").strip()
        if not line:
            continue
        time_str = _format_kuwo_time_tag(str(item.get("time") or item.get("lineTime") or item.get("startTime") or ""))
        rows.append(f"[{time_str}]{line}" if time_str else line)
    return "\n".join(rows).strip()


def search_kuwo_song_candidates(audio_path_str: str, limit: int = 10) -> dict:
    audio_path = Path(audio_path_str)
    context = track_search_context(audio_path)
    title = context["title"]
    if not title:
        return {"ok": False, "error": "missing-title", "context": context}

    session = build_http_session()
    session.headers.update(_kuwo_headers())
    query_terms, preferred_title, preferred_artist, artist_parts, raw_title, raw_artist = _build_kuwo_query_terms(context)
    title_cf = _cf_text(raw_title)
    artist_cf = _cf_text(raw_artist)
    part_cfs = [_cf_text(p) for p in artist_parts]
    preferred_title_cf = _cf_text(preferred_title)
    preferred_artist_cf = _cf_text(preferred_artist)
    matches = []
    seen = set()
    errors = []

    for term in query_terms[:10]:
        try:
            resp = session.get(
                f"https://search.kuwo.cn/r.s?ft=music&all={_kuwo_query_value(term)}&rn={limit}&pn=0&rformat=json&encoding=gbk",
                timeout=min(request_timeout(), 8),
            )
            resp.raise_for_status()
            payload = _kuwo_parse_search_payload(resp) or {}
            items = _extract_kuwo_music_items(payload)
        except Exception as exc:
            errors.append(str(exc))
            continue

        for item in items:
            candidate_id = _normalize_kuwo_music_id(item)
            if not candidate_id or candidate_id in seen:
                continue
            seen.add(candidate_id)
            song_name = str(item.get("SONGNAME") or item.get("name") or item.get("NAME") or "").strip()
            artists = [str(item.get("ARTIST") or item.get("artist") or item.get("ARTISTNAME") or "").strip()]
            normalized_item = dict(item)
            normalized_item["rid"] = candidate_id
            normalized_item["musicrid"] = candidate_id
            normalized_item["name"] = song_name
            normalized_item["artist"] = artists[0] if artists else ""
            score = _score_song_candidate(title_cf, artist_cf, part_cfs, preferred_title_cf, preferred_artist_cf, song_name, artists, boost_exact_combo=True)
            matches.append({"score": score, "item": normalized_item, "term": term})

    matches.sort(key=lambda x: -int(x.get("score") or 0))
    if not matches:
        return {"ok": False, "error": "kuwo-no-candidates", "context": context, "errors": errors}
    return {"ok": True, "context": context, "matches": matches[:limit]}


def fetch_qq_candidate_lyric(candidate: dict) -> str:
    session = build_http_session()
    songmid = str(candidate.get("songmid") or "").strip()
    if not songmid:
        return ""
    try:
        resp = session.get(
            "https://c.y.qq.com/lyric/fcgi-bin/fcg_query_lyric_new.fcg",
            params={"songmid": songmid, "format": "json", "nobase64": "1"},
            headers={"Referer": "https://y.qq.com/", "Origin": "https://y.qq.com"},
            timeout=min(request_timeout(), 8),
        )
        resp.raise_for_status()
        data = resp.json() or {}
        raw_lyric = str(data.get("lyric") or "").strip()
        if not raw_lyric or raw_lyric in ("[]", "{}"):
            return ""
        if "[" in raw_lyric and "]" in raw_lyric:
            return raw_lyric
        return base64.b64decode(raw_lyric).decode("utf-8", errors="ignore").strip()
    except Exception:
        return ""


def fetch_kugou_candidate_lyric(candidate: dict) -> str:
    session = requests.Session()
    session.headers.update({"User-Agent": "Mozilla/5.0"})
    lyric_id = str(candidate.get("id") or candidate.get("accesskey") or "")
    accesskey = str(candidate.get("accesskey") or "")
    if not lyric_id or not accesskey:
        return ""
    try:
        resp = session.get(
            "http://lyrics.kugou.com/download",
            params={"id": lyric_id, "accesskey": accesskey, "fmt": "lrc", "charset": "utf8", "ver": "1", "client": "pc"},
            timeout=min(request_timeout(), 8),
        )
        resp.raise_for_status()
        data = resp.json() or {}
        if int(data.get("error_code") or 0) != 0:
            return ""
        content = str(data.get("content") or "").strip()
        if not content:
            return ""
        payload = base64.b64decode(content)
        for encoding in ("utf-8", "gb18030", "gbk"):
            try:
                text = payload.decode(encoding).strip()
                if text:
                    return text
            except Exception:
                continue
        return payload.decode("utf-8", errors="ignore").strip()
    except Exception:
        return ""


def fetch_kuwo_candidate_lyric(candidate: dict) -> str:
    session = build_http_session()
    session.headers.update(_kuwo_headers())
    rid = _normalize_kuwo_music_id(candidate)
    if not rid:
        return ""
    try:
        resp = session.get(
            "https://kuwo.cn/newh5/singles/songinfoandlrc",
            params={"musicId": rid},
            timeout=min(request_timeout(), 8),
        )
        resp.raise_for_status()
        data = resp.json() or {}
        lyric = _extract_kuwo_lyric_text(data)
        if lyric:
            return lyric
    except Exception:
        pass
    try:
        resp = session.get(
            "https://www.kuwo.cn/openapi/v1/www/lyric/getlyric",
            params={"musicId": rid},
            timeout=min(request_timeout(), 8),
        )
        resp.raise_for_status()
        data = resp.json() or {}
        return _extract_kuwo_lyric_text(data)
    except Exception:
        return ""


def _format_duration_text(seconds: int | float | None) -> str:
    try:
        total = int(float(seconds or 0))
    except Exception:
        total = 0
    minutes = total // 60
    remain = total % 60
    return f"{minutes:02d}:{remain:02d}"


def _qq_keyword_rank_score(song_name: str, singer_text: str, keyword: str) -> int:
    """QQ 关键词搜索打分：歌名匹配为主，歌手命中加分，翻唱/DJ/Live 降权"""
    song_cf = _cf_text(song_name)
    keyword_cf = _cf_text(keyword)
    singer_cf = _cf_text(singer_text)
    score = 0
    if song_cf and song_cf == keyword_cf:
        score += 100
    elif keyword_cf and (song_cf.startswith(keyword_cf) or keyword_cf.startswith(song_cf)):
        score += 78
    elif keyword_cf and keyword_cf in song_cf:
        score += 60
    elif song_cf and song_cf in keyword_cf:
        score += 45
    else:
        score += 10
    # 关键词里的歌手名命中结果歌手，强力加分（原唱通常歌手完全一致）
    if singer_cf and singer_cf and (singer_cf in keyword_cf and len(singer_cf) >= 2):
        score += 35
    junk_signals = ("cover", "翻唱", "dj版", "伴奏", "铃声", "片段", "女版", "男版", "吉他版", "钢琴版")
    title_low = song_name.lower()
    if any(sig in title_low for sig in junk_signals):
        score -= 40
    return score


def _safe_music_result_id(source: str, raw_id: str) -> str:
    return f"{source}:{str(raw_id or '').strip()}"


def _build_music_result(
    *,
    source: str,
    source_label: str,
    result_id: str,
    title: str,
    artist: str,
    artists: list[str] | None = None,
    album: str = "",
    duration: int | float | None = None,
    cover_url: str = "",
    preview_url: str = "",
    download_url: str = "",
    external_url: str = "",
    score: int = 0,
    preview_status: str = "unknown",
    preview_reason: str = "",
    raw: Optional[dict] = None,
) -> dict:
    artists = [str(item).strip() for item in (artists or []) if str(item).strip()]
    artist_text = str(artist or "").strip() or (" / ".join(artists) if artists else "")
    duration_int = int(float(duration or 0)) if duration else 0
    return {
        "id": result_id,
        "source": source,
        "source_label": source_label,
        "title": str(title or "").strip(),
        "artist": artist_text,
        "artists": artists or ([artist_text] if artist_text else []),
        "album": str(album or "").strip(),
        "duration": duration_int,
        "duration_text": _format_duration_text(duration_int),
        "cover_url": str(cover_url or "").strip(),
        "preview_url": str(preview_url or "").strip(),
        "download_url": str(download_url or "").strip(),
        "external_url": str(external_url or "").strip(),
        "preview_available": bool(preview_url),
        "download_available": bool(download_url),
        "preview_status": str(preview_status or ("available" if preview_url else "unavailable")).strip(),
        "preview_reason": str(preview_reason or "").strip(),
        "score": int(score or 0),
        "raw": raw or {},
    }


def search_itunes_song_candidates(keyword: str, limit: int = 10) -> dict:
    keyword = str(keyword or "").strip()
    if not keyword:
        return {"ok": False, "error": "missing-keyword"}
    session = build_http_session()
    try:
        resp = session.get(
            "https://itunes.apple.com/search",
            params={"term": keyword, "limit": str(limit), "media": "music", "entity": "song", "country": "CN"},
            timeout=min(request_timeout(), 8),
        )
        resp.raise_for_status()
        payload = resp.json() or {}
        items = payload.get("results") or []
    except Exception as exc:
        return {"ok": False, "error": f"itunes-search-failed: {exc}"}

    results = []
    for item in items[:limit]:
        track_id = str(item.get("trackId") or "").strip()
        if not track_id:
            continue
        artwork = str(item.get("artworkUrl100") or item.get("artworkUrl60") or item.get("artworkUrl30") or "").strip()
        if artwork:
            artwork = artwork.replace("100x100bb", "600x600bb").replace("60x60bb", "600x600bb").replace("30x30bb", "600x600bb")
        results.append(
            _build_music_result(
                source="itunes",
                source_label="iTunes",
                result_id=_safe_music_result_id("itunes", track_id),
                title=str(item.get("trackName") or "").strip(),
                artist=str(item.get("artistName") or "").strip(),
                artists=[str(item.get("artistName") or "").strip()],
                album=str(item.get("collectionName") or "").strip(),
                duration=int((item.get("trackTimeMillis") or 0) / 1000),
                cover_url=artwork,
                preview_url=str(item.get("previewUrl") or "").strip(),
                download_url=str(item.get("previewUrl") or "").strip(),
                external_url=str(item.get("trackViewUrl") or "").strip(),
                score=100,
                preview_status="available" if str(item.get("previewUrl") or "").strip() else "unavailable",
                preview_reason="iTunes 预览流可直接试听" if str(item.get("previewUrl") or "").strip() else "iTunes 未返回预览流",
                raw=item,
            )
        )
    return {"ok": True, "results": results}


def search_netease_song_candidates_by_keyword(keyword: str, limit: int = 10) -> dict:
    keyword = str(keyword or "").strip()
    if not keyword:
        return {"ok": False, "error": "missing-keyword"}
    session = build_http_session()
    try:
        resp = session.get(
            "https://music.163.com/api/cloudsearch/pc",
            params={"s": keyword, "type": "1", "limit": str(limit), "offset": "0"},
            headers={"Referer": "https://music.163.com/", "User-Agent": "Mozilla/5.0"},
            timeout=min(request_timeout(), 8),
        )
        resp.raise_for_status()
        items = ((resp.json() or {}).get("result") or {}).get("songs") or []
    except Exception as exc:
        return {"ok": False, "error": f"netease-search-failed: {exc}"}

    results = []
    for item in items[:limit]:
        song_id = str(item.get("id") or "").strip()
        if not song_id:
            continue
        artists = [str(a.get("name") or "").strip() for a in (item.get("ar") or item.get("artists") or []) if str(a.get("name") or "").strip()]
        album = item.get("al") or item.get("album") or {}
        cover_url = str(album.get("picUrl") or "").strip()
        external_url = f"https://music.163.com/#/song?id={song_id}"
        results.append(
            _build_music_result(
                source="netease",
                source_label="网易云",
                result_id=_safe_music_result_id("netease", song_id),
                title=str(item.get("name") or "").strip(),
                artist=" / ".join(artists),
                artists=artists,
                album=str(album.get("name") or "").strip(),
                duration=int((item.get("dt") or 0) / 1000),
                cover_url=cover_url,
                external_url=external_url,
                score=92,
                preview_status="checking",
                preview_reason="网易云需进一步检测是否存在可用预览流",
                raw=item,
            )
        )
    return {"ok": True, "results": results}


def resolve_netease_song_media(song_id: str) -> dict:
    song_id = str(song_id or "").strip()
    if not song_id:
        return {"ok": False, "error": "missing-song-id"}
    session = build_http_session()
    try:
        detail_resp = session.get(
            "https://music.163.com/api/song/detail",
            params={"ids": f"[{song_id}]"},
            headers={"Referer": "https://music.163.com/", "User-Agent": "Mozilla/5.0"},
            timeout=min(request_timeout(), 8),
        )
        detail_resp.raise_for_status()
        detail_items = (detail_resp.json() or {}).get("songs") or []
        song = detail_items[0] if detail_items else {}
    except Exception as exc:
        return {"ok": False, "error": f"netease-detail-failed: {exc}"}

    try:
        media_resp = session.post(
            "https://music.163.com/api/song/enhance/player/url",
            data={"ids": f"[{song_id}]", "br": "320000"},
            headers={"Referer": "https://music.163.com/", "User-Agent": "Mozilla/5.0"},
            timeout=min(request_timeout(), 8),
        )
        media_resp.raise_for_status()
        media_items = (media_resp.json() or {}).get("data") or []
        media = media_items[0] if media_items else {}
    except Exception as exc:
        return {"ok": False, "error": f"netease-media-failed: {exc}"}

    media_url = str(media.get("url") or "").strip()
    if not media_url:
        return {"ok": False, "error": "netease-media-url-empty", "raw": media}

    artists = [str(a.get("name") or "").strip() for a in (song.get("artists") or song.get("ar") or []) if str(a.get("name") or "").strip()]
    album = song.get("album") or song.get("al") or {}
    cover_url = str(album.get("picUrl") or "").strip()
    duration = int((media.get("time") or song.get("duration") or song.get("dt") or 0) / 1000)
    return {
        "ok": True,
        **_build_music_result(
            source="netease",
            source_label="网易云",
            result_id=_safe_music_result_id("netease", song_id),
            title=str(song.get("name") or "").strip(),
            artist=" / ".join(artists),
            artists=artists,
            album=str(album.get("name") or "").strip(),
            duration=duration,
            cover_url=cover_url,
            preview_url=media_url,
            download_url=media_url,
            external_url=f"https://music.163.com/#/song?id={song_id}",
            score=95,
            preview_status="available",
            preview_reason="网易云已返回可用音频流",
            raw={"song": song, "media": media},
        ),
        "expires_in": int(media.get("expi") or 0),
        "mime_type": f"audio/{str(media.get('type') or 'mpeg').strip().lower()}",
    }


def enrich_netease_preview_availability(results: list[dict], max_checks: int = 6) -> list[dict]:
    """网易云试听预检：并发执行，避免串行请求把整次搜索拖到超时"""
    targets = [it for it in results if str(it.get("source") or "") == "netease"][:max_checks]
    target_ids = {id(it) for it in targets}
    media_map = {}

    def probe(item):
        sid = str(item.get("id") or "").split(":", 1)[1].strip() if ":" in str(item.get("id") or "") else ""
        if not sid:
            return item, None
        try:
            return item, resolve_netease_song_media(sid)
        except Exception:
            return item, None

    if targets:
        with ThreadPoolExecutor(max_workers=min(4, len(targets))) as pool:
            for item, media in pool.map(probe, targets):
                media_map[id(item)] = media

    checked = 0
    enriched = []
    for item in results:
        if id(item) not in target_ids:
            enriched.append(item)
            continue
        media = media_map.get(id(item))
        if str(item.get("source") or "") != "netease":
            enriched.append(item)
            continue
        if checked >= max_checks:
            item = dict(item)
            item["preview_available"] = False
            item["download_available"] = False
            item["preview_status"] = "unchecked"
            item["preview_reason"] = "为避免搜索过慢，这首网易云结果暂未预检；点击来源页可进一步确认"
            enriched.append(item)
            continue
        checked += 1
        if media and media.get("ok") and media.get("preview_url"):
            item = dict(item)
            item["preview_available"] = True
            item["download_available"] = True
            item["preview_status"] = "available"
            item["preview_reason"] = "网易云已预检通过，可直接试听"
            item["preview_url"] = str(media.get("preview_url") or "").strip()
            item["download_url"] = str(media.get("download_url") or "").strip()
        else:
            item = dict(item)
            item["preview_available"] = False
            item["download_available"] = False
            item["preview_status"] = "unavailable"
            item["preview_reason"] = str((media or {}).get("error") or "网易云当前未返回可用音频流").strip()
        enriched.append(item)
    return enriched


def search_music_by_keyword(keyword: str, limit: int = 24, sources: Optional[list[str]] = None) -> dict:
    keyword = str(keyword or "").strip()
    if not keyword:
        return {"ok": False, "error": "missing-keyword", "results": []}

    requested_sources = [str(item).strip().lower() for item in (sources or ["qq", "netease", "kugou", "kuwo", "itunes"]) if str(item).strip()]
    if not requested_sources:
        requested_sources = ["qq", "netease", "kugou", "kuwo", "itunes"]

    session = build_http_session()
    results: list[dict] = []
    seen_ids: set[str] = set()
    errors: list[dict] = []

    def add_result(item: dict):
        item_id = str(item.get("id") or "").strip()
        if not item_id or item_id in seen_ids:
            return
        seen_ids.add(item_id)
        results.append(item)

    if "itunes" in requested_sources:
        itunes_result = search_itunes_song_candidates(keyword, limit=min(limit, 8))
        if itunes_result.get("ok"):
            for item in itunes_result.get("results") or []:
                add_result(item)
        else:
            errors.append({"source": "itunes", "error": itunes_result.get("error")})

    if "netease" in requested_sources:
        netease_result = search_netease_song_candidates_by_keyword(keyword, limit=min(limit, 10))
        if netease_result.get("ok"):
            for item in netease_result.get("results") or []:
                add_result(item)
        else:
            errors.append({"source": "netease", "error": netease_result.get("error")})

    if "qq" in requested_sources:
        try:
            resp = session.get(
                "https://c6.y.qq.com/splcloud/fcgi-bin/smartbox_new.fcg",
                params={"key": keyword, "format": "json"},
                headers={"Referer": "https://y.qq.com/", "Origin": "https://y.qq.com"},
                timeout=min(request_timeout(), 8),
            )
            resp.raise_for_status()
            items = ((((resp.json() or {}).get("data") or {}).get("song") or {}).get("itemlist") or [])
            qq_items = []
            for raw_item in items[:limit]:
                songmid = str(raw_item.get("mid") or raw_item.get("songmid") or "").strip()
                if songmid:
                    qq_items.append((songmid, raw_item))
            # smartbox 不返回时长/专辑，这里并发补全详情
            details = fetch_qq_song_details([mid for mid, _ in qq_items])
            for songmid, raw_item in qq_items:
                info = details.get(songmid) or {}
                song_name = str(raw_item.get("name") or raw_item.get("songname") or raw_item.get("title") or "").strip()
                singer_text = str(raw_item.get("singer") or "").strip()
                artists = [part.strip() for part in singer_text.split("/") if part.strip()]
                add_result(
                    _build_music_result(
                        source="qq",
                        source_label="QQ音乐",
                        result_id=_safe_music_result_id("qq", songmid),
                        title=song_name,
                        artist=singer_text,
                        artists=artists,
                        album=str(info.get("album") or "").strip(),
                        duration=info.get("duration") or 0,
                        cover_url=str(raw_item.get("pic") or "").strip(),
                        score=_qq_keyword_rank_score(song_name, singer_text, keyword),
                        raw=raw_item,
                    )
                )
        except Exception as exc:
            errors.append({"source": "qq", "error": str(exc)})

    if "kugou" in requested_sources:
        try:
            resp = session.get(
                "https://songsearch.kugou.com/song_search_v2",
                params={"keyword": keyword, "page": "1", "pagesize": str(min(limit, 12)), "platform": "WebFilter", "format": "json"},
                timeout=min(request_timeout(), 8),
            )
            resp.raise_for_status()
            items = ((resp.json() or {}).get("data") or {}).get("lists") or []
            for raw_item in items[:limit]:
                song_hash = str(raw_item.get("FileHash") or raw_item.get("HQFileHash") or raw_item.get("SQFileHash") or "").strip()
                if not song_hash:
                    continue
                singer_text = str(raw_item.get("SingerName") or "").strip()
                add_result(
                    _build_music_result(
                        source="kugou",
                        source_label="酷狗",
                        result_id=_safe_music_result_id("kugou", song_hash),
                        title=str(raw_item.get("SongName") or "").strip(),
                        artist=singer_text,
                        artists=[part.strip() for part in singer_text.split("、") if part.strip()] or [singer_text],
                        album=str(raw_item.get("AlbumName") or "").strip(),
                        duration=raw_item.get("Duration") or raw_item.get("SQDuration") or raw_item.get("HQDuration") or 0,
                        score=84,
                        raw=raw_item,
                    )
                )
        except Exception as exc:
            errors.append({"source": "kugou", "error": str(exc)})

    if "kuwo" in requested_sources:
        try:
            resp = session.get(
                f"https://search.kuwo.cn/r.s?ft=music&all={_kuwo_query_value(keyword)}&rn={min(limit, 10)}&pn=0&rformat=json&encoding=gbk",
                headers=_kuwo_headers(),
                timeout=min(request_timeout(), 8),
            )
            resp.raise_for_status()
            payload = _kuwo_parse_search_payload(resp) or {}
            items = _extract_kuwo_music_items(payload)
            keyword_cf = _cf_text(keyword)
            for raw_item in items[:max(limit * 2, 20)]:
                rid = _normalize_kuwo_music_id(raw_item)
                if not rid:
                    continue
                singer_text = str(raw_item.get("ARTIST") or raw_item.get("artist") or raw_item.get("ARTISTNAME") or "").strip()
                song_title = str(raw_item.get("SONGNAME") or raw_item.get("name") or raw_item.get("NAME") or "").strip()
                album_text = str(raw_item.get("ALBUM") or raw_item.get("album") or "").strip()
                # 过滤播客/专栏/铃声/翻唱集这类垃圾结果
                junk_signals = ("专栏", "铃声", "DJ版", "伴奏", "片段")
                combined = f"{song_title} {singer_text} {album_text}"
                if any(sig in combined for sig in junk_signals):
                    continue
                title_norm = _cf_text(song_title)
                # 按歌名匹配度打分：完全相等最高，前缀次之，包含再次
                if title_norm == keyword_cf:
                    rank_score = 100
                elif title_norm.startswith(keyword_cf) or keyword_cf.startswith(title_norm):
                    rank_score = 80
                elif keyword_cf and keyword_cf in title_norm:
                    rank_score = 60
                elif title_norm and title_norm in keyword_cf:
                    rank_score = 40
                else:
                    rank_score = 5
                add_result(
                    _build_music_result(
                        source="kuwo",
                        source_label="酷我",
                        result_id=_safe_music_result_id("kuwo", rid),
                        title=song_title,
                        artist=singer_text,
                        artists=[part.strip() for part in singer_text.split("&") if part.strip()] or [singer_text],
                        album=album_text,
                        score=rank_score,
                        raw=raw_item,
                    )
                )
        except Exception as exc:
            errors.append({"source": "kuwo", "error": str(exc)})

    results = enrich_netease_preview_availability(results, max_checks=min(6, max(1, limit // 3)))
    lx_declared = set()
    for lx_item in lx_list_sources():
        for src_key in (lx_item.get("sources") or {}):
            lx_declared.add(str(src_key).strip().lower())
    source_alias_to_lx = {"kuwo": "kw", "kugou": "kg", "qq": "tx", "netease": "wy"}
    for item in results:
        item_source = str(item.get("source") or "").strip().lower()
        lx_key = source_alias_to_lx.get(item_source, item_source)
        item["lx_download_available"] = lx_key in lx_declared
        item["lx_key"] = lx_key

    # 排序：先按匹配分（QQ 搜索为主源），再用预览/可下载做次级排序，避免网易云翻唱靠"可试听"挤到榜首
    # 同分时让 QQ 主源优先（QQ 原唱覆盖最全），其次其他源
    _source_priority = {"qq": 0, "kugou": 1, "netease": 2, "kuwo": 3, "itunes": 4}
    results.sort(key=lambda item: (-int(item.get("score") or 0), _source_priority.get(str(item.get("source") or "").lower(), 9), -int(item.get("lx_download_available") or 0), -int(item.get("preview_available") or 0), item.get("title") or ""))
    return {"ok": True, "keyword": keyword, "results": results[:limit], "errors": errors, "lx_sources_count": len(lx_declared)}


_LX_KW_QUALITY_MAP = {"128k": "128kmp3", "320k": "320kmp3", "flac": "2000kflac", "hires": "4000kflac"}
_LX_KW_EXT_MAP = {"128k": "mp3", "320k": "mp3", "flac": "flac", "hires": "flac"}
_LX_KW_BITRATE_REVERSE = {128: "128k", 320: "320k", 2000: "flac", 4000: "hires"}

# 移植自 MeoProject/lx-music-api-server (MIT) modules/url/kw.py，酷我 mobi.s 解析核心
# ---------- 落雪音源脚本管理 ----------
LX_SOURCES_DIR = Path(os.environ.get("LX_SOURCES_DIR", "/config/lx_sources"))
LX_RUNNER_SCRIPT = Path(__file__).resolve().parent / "lx_source_runner.js"


def _lx_script_path(source_id: str) -> Path:
    safe = re.sub(r"[^\w-]+", "_", str(source_id or "").strip())
    return LX_SOURCES_DIR / f"{safe}.js"


def lx_list_sources() -> list[dict]:
    """列出已添加的音源脚本"""
    if not LX_SOURCES_DIR.exists():
        return []
    items = []
    for path in sorted(LX_SOURCES_DIR.glob("*.js")):
        meta_path = path.with_suffix(".json")
        meta = {}
        if meta_path.exists():
            try:
                meta = json.loads(meta_path.read_text(encoding="utf-8"))
            except Exception:
                meta = {}
        items.append({
            "id": path.stem,
            "name": meta.get("name") or path.stem,
            "description": meta.get("description") or "",
            "author": meta.get("author") or "",
            "version": meta.get("version") or "",
            "sources": meta.get("sources") or {},
            "added_at": meta.get("added_at") or "",
        })
    return items


def lx_save_source(source_id: str, code: str) -> dict:
    """保存音源脚本并探测其支持的源/音质"""
    if not str(code or "").strip():
        return {"ok": False, "error": "empty-script"}
    if not LX_RUNNER_SCRIPT.exists():
        return {"ok": False, "error": "runner-missing"}
    try:
        LX_SOURCES_DIR.mkdir(parents=True, exist_ok=True)
    except Exception as exc:
        return {"ok": False, "error": f"dir-error: {exc}"}
    safe = re.sub(r"[^\w-]+", "_", str(source_id or "").strip())
    if not safe:
        safe = f"src_{int(time.time())}"
    target = LX_SOURCES_DIR / f"{safe}.js"
    target.write_text(str(code), encoding="utf-8")
    probe = lx_probe_source(target)
    if not probe.get("ok"):
        target.unlink(missing_ok=True)
        return {"ok": False, "error": probe.get("error") or "probe-failed"}
    meta = {
        "name": probe.get("name") or safe,
        "description": probe.get("info", {}).get("description") or "",
        "author": probe.get("info", {}).get("author") or "",
        "version": probe.get("info", {}).get("version") or "",
        "sources": probe.get("sources") or {},
        "added_at": datetime.now().strftime("%Y-%m-%d %H:%M"),
    }
    (target.with_suffix(".json")).write_text(json.dumps(meta, ensure_ascii=False, indent=2), encoding="utf-8")
    return {"ok": True, "id": safe, "meta": meta}


def lx_probe_source(script_path: Path) -> dict:
    """运行脚本 --info 拿到 sources 声明"""
    try:
        proc = subprocess.run(
            ["node", str(LX_RUNNER_SCRIPT), str(script_path), "--info"],
            capture_output=True, text=True, timeout=45,
        )
    except Exception as exc:
        return {"ok": False, "error": f"runner-error: {exc}"}
    out = (proc.stdout or "").strip()
    if not out:
        return {"ok": False, "error": f"runner-no-output: {(proc.stderr or '')[:200]}"}
    try:
        data = json.loads(out.splitlines()[-1])
    except Exception:
        return {"ok": False, "error": "runner-bad-output"}
    if not data.get("ok"):
        return {"ok": False, "error": data.get("error") or "probe-failed"}
    if not data.get("sources"):
        return {"ok": False, "error": "script-no-sources"}
    return data


def lx_script_resolve_url(source: str, song_id: str, quality: str, attempts: int = 1) -> dict:
    """遍历已添加音源脚本，请求 musicUrl，成功即返回。
    attempts>1 时对脚本超时/无输出做重试（音源有随机失败概率）。"""
    last = None
    for i in range(max(1, int(attempts))):
        res = _lx_script_resolve_once(source, song_id, quality)
        if res.get("ok"):
            return res
        last = res
        if res.get("error") not in ("no-source-script-resolved", "script-timeout"):
            return res
        if i + 1 < attempts:
            time.sleep(1.0)
    return last or {"ok": False, "error": "no-source-script-resolved"}


def _lx_script_resolve_once(source: str, song_id: str, quality: str) -> dict:
    """单次遍历音源脚本解析"""
    candidates = [source]
    alias = {"kuwo": "kw", "kugou": "kg", "qq": "tx", "netease": "wy"}
    if source in alias:
        candidates.append(alias[source])
    for item in lx_list_sources():
        script_path = _lx_script_path(item["id"])
        if not script_path.exists():
            continue
        declared = item.get("sources") or {}
        for src_key in candidates:
            if src_key not in declared:
                continue
            qualitys = declared[src_key].get("qualitys") or ["128k"]
            use_quality = quality if quality in qualitys else qualitys[-1]
            req = {"source": src_key, "action": "musicUrl", "type": use_quality,
                   "musicInfo": {"songmid": song_id, "hash": song_id, "copyrightId": song_id}}
            try:
                proc = subprocess.run(
                    ["node", str(LX_RUNNER_SCRIPT), str(script_path)],
                    input=json.dumps(req) + "\n", capture_output=True, text=True, timeout=45,
                )
            except Exception as exc:
                print(f"[lx-source] runner failed for {item['id']} {src_key}: {exc}", file=sys.stderr, flush=True)
                continue
            out = (proc.stdout or "").strip()
            if not out:
                print(f"[lx-source] empty output from {item['id']} {src_key}, stderr: {(proc.stderr or '')[:200]}", file=sys.stderr, flush=True)
                continue
            try:
                data = json.loads(out.splitlines()[-1])
            except Exception:
                print(f"[lx-source] bad output from {item['id']} {src_key}: {out[:200]}", file=sys.stderr, flush=True)
                continue
            if data.get("ok") and data.get("url"):
                url = str(data["url"])
                # 预检链接有效性：死链不返回，继续试下一个音源
                try:
                    check_session = requests.Session()
                    check_session.trust_env = False
                    probe = check_session.get(url, stream=True, timeout=20,
                                              headers={"User-Agent": "okhttp/3.10.0", "Referer": "https://www.kuwo.cn/"})
                    probe.close()
                    if probe.status_code != 200:
                        print(f"[lx-source] dead url from {item['id']} {src_key}: HTTP {probe.status_code}", file=sys.stderr, flush=True)
                        continue
                except Exception as exc:
                    print(f"[lx-source] url probe failed for {item['id']} {src_key}: {exc}", file=sys.stderr, flush=True)
                    continue
                real_q = _guess_quality_from_url(url)
                return {"ok": True, "url": url, "quality": use_quality,
                        "requested_quality": quality, "real_quality": real_q or use_quality,
                        "downgraded": bool(real_q) and real_q != quality,
                        "lx_source": src_key, "via_script": item["id"]}
            print(f"[lx-source] resolve rejected by {item['id']} {src_key}: {out[:200]}", file=sys.stderr, flush=True)
    return {"ok": False, "error": "no-source-script-resolved", "message": f"{source.upper()} 音源解析失败（免费音源接口不稳定，可能已失效），可切换其它音源搜索同首歌重试"}


def lx_resolve_with_details(source: str, song_id: str, quality: str = "320k") -> dict:
    """解析下载链接并附带实际音质、文件体积信息"""
    resolved = lx_resolve_song_url(source, song_id, quality)
    if not resolved.get("ok"):
        return resolved
    url = resolved.get("url") or ""
    size_bytes = 0
    try:
        head = requests.head(url, timeout=15, allow_redirects=True, headers={"User-Agent": "okhttp/3.10.0"})
        size_bytes = int(head.headers.get("Content-Length") or 0)
        if not size_bytes:
            probe = requests.get(url, stream=True, timeout=15, headers={"User-Agent": "okhttp/3.10.0"})
            size_bytes = int(probe.headers.get("Content-Length") or 0)
            probe.close()
    except Exception:
        size_bytes = 0
    resolved["size_bytes"] = size_bytes
    resolved["size_text"] = _format_size_text(size_bytes)
    return resolved


def _format_size_text(size_bytes: int) -> str:
    size_bytes = int(size_bytes or 0)
    if size_bytes <= 0:
        return "大小未知"
    if size_bytes >= 1024 * 1024 * 1024:
        return f"{size_bytes / (1024 ** 3):.2f} GB"
    if size_bytes >= 1024 * 1024:
        return f"{size_bytes / (1024 ** 2):.1f} MB"
    return f"{max(1, size_bytes // 1024)} KB"


def lx_resolve_song_url(source: str, song_id: str, quality: str = "128k", attempts: int = 3) -> dict:
    """解析下载链接：只走已添加的音源脚本，未添加音源时提示"""
    if not lx_list_sources():
        return {"ok": False, "error": "no-lx-source", "message": "请先点击「音源」按钮添加音源脚本"}
    # 音源脚本有随机超时概率，解析阶段默认重试 3 次
    return lx_script_resolve_url(source, song_id, quality, attempts=attempts)
    """内置落雪音源解析：酷我 mobi.s 接口直接拿真实下载链接（免账号）"""
    if str(source or "").strip().lower() not in {"kw", "kuwo"}:
        return {"ok": False, "error": "lx-unsupported-source"}
    quality = str(quality or "128k").strip().lower()
    if quality not in _LX_KW_QUALITY_MAP:
        quality = "128k"
    song_id = str(song_id or "").strip()
    if not song_id:
        return {"ok": False, "error": "missing-song-id"}
    params = {
        "user": "359307055300426",
        "source": "",
        "type": "convert_url_with_sign",
        "br": _LX_KW_QUALITY_MAP[quality],
        "format": _LX_KW_EXT_MAP[quality],
        "sig": "0",
        "rid": song_id,
        "network": "WIFI",
        "f": "web",
    }
    target_url = "https://mobi.kuwo.cn/mobi.s?" + "&".join(f"{k}={v}" for k, v in params.items())
    try:
        # 酷我接口国内直连可用，走代理出口反而被拒，强制不走代理
        session = requests.Session()
        session.trust_env = False
        resp = session.get(target_url, headers={"User-Agent": "okhttp/3.10.0"}, timeout=15)
        resp.raise_for_status()
        data = resp.json()
    except Exception as exc:
        return {"ok": False, "error": f"kw-api-error: {exc}"}
    if int(data.get("code") or 0) != 200:
        return {"ok": False, "error": f"kw-api-reject: {data.get('msg') or data.get('message') or 'unknown'}"}
    body = data.get("data") or {}
    url = str(body.get("url") or "").split("?")[0]
    if not url:
        return {"ok": False, "error": "kw-no-url"}
    bitrate = int(body.get("bitrate") or 0)
    actual_quality = _LX_KW_BITRATE_REVERSE.get(bitrate, "128k")
    return {"ok": True, "url": url, "quality": actual_quality, "lx_source": "kw"}


DOWNLOAD_PROGRESS: dict[str, dict] = {}


def _progress_set(ticket: str, **kw):
    if not ticket:
        return
    entry = DOWNLOAD_PROGRESS.setdefault(ticket, {})
    entry.update(kw)


def _write_basic_tags(audio_path: Path, title: str, artist: str) -> bool:
    """下载落盘后把标题/歌手写进文件 tags，避免 Unknown Artist。失败不影响下载结果。"""
    if not title and not artist:
        return False
    try:
        suffix = audio_path.suffix.lower()
        if suffix == ".mp3":
            try:
                tags = ID3(str(audio_path))
            except ID3NoHeaderError:
                tags = ID3()
            if title:
                tags.delall("TIT2")
                tags.add(TIT2(encoding=3, text=title))
            if artist:
                tags.delall("TPE1")
                tags.add(TPE1(encoding=3, text=artist))
            tags.save(str(audio_path))
        elif suffix == ".m4a":
            audio = MP4(str(audio_path))
            if title:
                audio["\xa9nam"] = [title]
            if artist:
                audio["\xa9ART"] = [artist]
            audio.save()
        elif suffix == ".flac":
            audio = FLAC(str(audio_path))
            if title:
                audio["title"] = title
            if artist:
                audio["artist"] = artist
                audio["albumartist"] = artist
            audio.save()
        else:
            return False
        clear_audio_metadata_flags_cache()
        return True
    except Exception as exc:
        append_job_log(f"[WARN] basic tag write -> {audio_path} :: {exc}")
        return False


def _auto_scrape_downloaded_song(audio_path: Path, ticket: str = "", title: str = "", artist: str = "") -> dict:
    """下载完成后自动补内嵌封面与歌词（不覆盖已有），并写基础 tags。结果只记日志。"""
    result = {"tags": False, "cover": False, "lyrics": False, "errors": []}
    # 1) 基础 tags（封面/歌词匹配都依赖标题+歌手）
    result["tags"] = _write_basic_tags(audio_path, title, artist)
    # 2) 内嵌封面
    try:
        _progress_set(ticket, stage="scraping-cover", stage_text="正在刮削专辑封面", percent=100)
        cover = write_online_song_cover(overwrite=False, only_audio_path=str(audio_path))
        result["cover"] = bool(cover.get("written")) or bool(cover.get("skipped_existing"))
        if not result["cover"]:
            result["errors"].append(f"cover:{' | '.join(cover.get('manual_candidates') or {}) and 'no-confident-match' or 'all-providers-failed'}")
    except Exception as exc:
        result["errors"].append(f"cover:{exc}")
    # 3) 歌词
    try:
        _progress_set(ticket, stage="scraping-lyrics", stage_text="正在刮削歌词", percent=100)
        lyric = try_auto_scrape_lyric_once(audio_path, overwrite=False)
        result["lyrics"] = bool(lyric.get("ok"))
        if not result["lyrics"]:
            result["errors"].append(f"lyrics:{lyric.get('error')}")
    except Exception as exc:
        result["errors"].append(f"lyrics:{exc}")
    append_job_log(f"[INFO] auto-scrape after download -> {audio_path} :: tags={result['tags']} cover={result['cover']} lyrics={result['lyrics']} errors={result['errors']}")
    return result


def lx_download_song(source: str, song_id: str, title: str, artist: str, quality: str = "128k", ticket: str = "") -> dict:
    """解析链接并下载音频到音乐下载目录，返回落盘路径（带进度记到 DOWNLOAD_PROGRESS）"""
    _progress_set(ticket, stage="resolving", stage_text="正在解析音源链接", percent=2)
    resolved = lx_resolve_song_url(source, song_id, quality=quality)
    if not resolved.get("ok"):
        _progress_set(ticket, stage="failed", stage_text=str(resolved.get("message") or "解析失败"), percent=100)
        return resolved
    url = resolved["url"]
    real_q = str(resolved.get("real_quality") or _guess_quality_from_url(url) or "")
    want_lossless = str(quality or "").lower().startswith("flac")
    got_lossless = "flac" in real_q
    if want_lossless and not got_lossless:
        if not real_q:
            # 拿不到格式信息（脚本无输出/异常），不代表音源没无损，属于临时失败
            _progress_set(ticket, stage="failed", percent=100,
                          stage_text="音源响应异常，未能确认无损文件，请重试",
                          reason="resolve-uncertain")
            return {"ok": False, "error": "resolve-uncertain",
                    "message": "音源响应异常，未能确认是否提供无损文件。这是临时性故障，请再点一次下载重试。"}
        # 明确拿到有损文件：音源确实没有无损，拒绝落盘
        _progress_set(ticket, stage="failed", percent=100,
                      stage_text=f"音源只提供 {real_q.upper()}，无法获取无损 FLAC，已取消下载（未写入音乐库）",
                      reason="lossless-unavailable", real_quality=real_q)
        return {"ok": False, "error": "lossless-unavailable",
                "message": f"音源只提供 {real_q.upper()} 文件，没有真无损。已取消下载，未写入音乐库。可改选「高品 320k」下载。"}
    if "flac" in real_q:
        ext = "flac"
    elif real_q in ("m4a", "aac"):
        ext = "m4a"
    else:
        ext = "mp3"
    safe_title = re.sub(r"[^\w\-. \u4e00-\u9fff]+", "_", str(title or "song")).strip("._ ") or "song"
    safe_artist = re.sub(r"[^\w\-. \u4e00-\u9fff]+", "_", str(artist or "")).strip("._ ")
    base_name = f"{safe_artist} - {safe_title}" if safe_artist else safe_title
    download_dir = Path(os.environ.get("MUSIC_DOWNLOAD_DIR", "/music/自己下载"))
    try:
        download_dir.mkdir(parents=True, exist_ok=True)
    except Exception as exc:
        return {"ok": False, "error": f"download-dir-error: {exc}"}
    target = download_dir / f"{base_name}.{ext}"
    counter = 2
    while target.exists():
        target = download_dir / f"{base_name} ({counter}).{ext}"
        counter += 1
    try:
        session = requests.Session()
        session.trust_env = False
        _progress_set(ticket, stage="downloading", stage_text="正在下载", percent=5, quality=resolved.get("quality") or quality)
        with session.get(url, stream=True, timeout=60, headers={"User-Agent": "okhttp/3.10.0", "Referer": "https://www.kuwo.cn/"}) as resp:
            resp.raise_for_status()
            total = int(resp.headers.get("Content-Length") or 0)
            written = 0
            with open(target, "wb") as fh:
                for chunk in resp.iter_content(chunk_size=131072):
                    if chunk:
                        fh.write(chunk)
                        written += len(chunk)
                        pct = int(written * 100 / total) if total else 50
                        _progress_set(ticket, percent=max(5, min(99, pct)), downloaded=written,
                                      total=total, downloaded_text=_format_size_text(written),
                                      total_text=_format_size_text(total) if total else "未知")
    except Exception as exc:
        try:
            target.unlink(missing_ok=True)
        except Exception:
            pass
        return {"ok": False, "error": f"download-failed: {exc}"}
    size_mb = target.stat().st_size / 1048576
    if size_mb < 0.05:
        target.unlink(missing_ok=True)
        return {"ok": False, "error": "downloaded-file-too-small"}
    _progress_set(ticket, stage="done", stage_text="下载完成", percent=100,
                  downloaded_text=_format_size_text(target.stat().st_size), total_text=_format_size_text(target.stat().st_size))
    # 下载完成即自动补 tags/封面/歌词（不覆盖已有；失败只记日志，不影响下载成功结果）
    scrape_result = _auto_scrape_downloaded_song(audio_path, ticket=ticket, title=str(title or ""), artist=str(artist or ""))
    _progress_set(ticket, stage="done", stage_text="下载完成" + (" · 已刮削封面" if scrape_result.get("cover") else "") + (" · 已嵌入歌词" if scrape_result.get("lyrics") else ""), percent=100)
    return {"ok": True, "path": str(target), "size_mb": round(size_mb, 2), "quality": quality,
            "source": resolved.get("lx_source"), "real_quality": _guess_quality_from_url(url) or quality}


def resolve_music_preview(result_id: str, keyword: str = "") -> dict:
    result_id = str(result_id or "").strip()
    if not result_id or ":" not in result_id:
        return {"ok": False, "error": "invalid-id"}
    source = result_id.split(":", 1)[0].strip().lower()
    if source == "itunes":
        search_result = search_itunes_song_candidates(keyword, limit=10) if keyword else {"ok": False, "results": []}
        if search_result.get("ok"):
            for item in search_result.get("results") or []:
                if str(item.get("id") or "") == result_id and item.get("preview_url"):
                    return {"ok": True, **item}
        return {"ok": False, "error": "preview-not-found"}
    if source == "netease":
        song_id = result_id.split(":", 1)[1].strip()
        return resolve_netease_song_media(song_id)
    # 排行榜曲目：QQ 用 songMid，网易云用 song_id，直接解析试听流
    if source == "toplist-qq":
        return resolve_qq_toplist_preview(result_id.split(":", 1)[1].strip())
    if source == "toplist-ne":
        return resolve_netease_song_media(result_id.split(":", 1)[1].strip())
    return {"ok": False, "error": "preview-unavailable-for-source"}


def resolve_qq_toplist_preview(song_id: str) -> dict:
    """用 songId 查详情拿歌名/歌手，试听流走网易云同曲匹配兜底。"""
    if not song_id:
        return {"ok": False, "error": "missing-song-id"}
    try:
        resp = requests.post(
            "https://u.y.qq.com/cgi-bin/musicu.fcg",
            headers={"Referer": "https://y.qq.com/", "User-Agent": _UA_PREVIEW,
                     "Content-Type": "application/json"},
            json={"comm": {"ct": 24, "cv": 0},
                  "req": {"module": "music.pf_song_detail_svr", "method": "get_song_detail",
                          "param": {"song_id": int(song_id)}}},
            timeout=10,
        )
        info = ((resp.json().get("req") or {}).get("data") or {}).get("track_info") or {}
    except Exception as exc:
        return {"ok": False, "error": f"qq-detail-failed: {exc}"}
    if not info:
        return {"ok": False, "error": "qq-song-not-found"}
    title = str(info.get("name") or "").strip()
    singers = "/".join(str(s.get("name") or "").strip() for s in (info.get("singer") or []) if str(s.get("name") or "").strip())
    album = info.get("album") or {}
    return {
        "ok": True,
        "source": "toplist-qq",
        "source_label": "QQ榜单",
        "title": title,
        "artist": singers,
        "album": str(album.get("name") or ""),
        "cover_url": f"https://y.gtimg.cn/music/photo_new/T002R500x500M000{album.get('mid')}.jpg" if album.get("mid") else "",
        "preview_url": "",
        "netease_fallback_keyword": f"{title} {singers}".strip(),
    }


_UA_PREVIEW = "Mozilla/5.0 (iPhone; CPU iPhone OS 17_0 like Mac OS X) AppleWebKit/605.1.15"


def stream_remote_music_preview(url: str, filename: str = "preview.m4a"):
    parsed = urlparse(str(url or "").strip())
    if parsed.scheme not in {"http", "https"}:
        abort(400)
    allowed_hosts = {
        "audio-ssl.itunes.apple.com",
        "audio-ssl.itunes.apple.com.akadns.net",
        "m701.music.126.net",
        "m702.music.126.net",
        "m703.music.126.net",
        "m704.music.126.net",
        "m705.music.126.net",
        "m706.music.126.net",
        "m707.music.126.net",
        "m708.music.126.net",
        "m709.music.126.net",
        "m710.music.126.net",
    }
    hostname = (parsed.hostname or "").strip().lower()
    if hostname not in allowed_hosts and not hostname.endswith(".music.126.net"):
        abort(403)
    session = build_http_session()
    upstream = session.get(url, stream=True, timeout=request_timeout())
    upstream.raise_for_status()
    response = Response(upstream.iter_content(chunk_size=65536), mimetype=str(upstream.headers.get("Content-Type") or "audio/mp4"))
    safe_ascii_name = re.sub(r"[^A-Za-z0-9_.-]+", "_", str(filename or "preview.m4a")).strip("._") or "preview.m4a"
    if "." not in safe_ascii_name:
        safe_ascii_name = f"{safe_ascii_name}.m4a"
    response.headers["Content-Disposition"] = f'inline; filename="{safe_ascii_name}"'
    if upstream.headers.get("Content-Length"):
        response.headers["Content-Length"] = str(upstream.headers.get("Content-Length"))
    return response


def search_kuwo_lyrics(audio_path_str: str) -> dict:
    audio_path = Path(audio_path_str)
    context = track_search_context(audio_path)
    title = context["title"]
    if not title:
        return {"ok": False, "error": "missing-title", "context": context}

    query_terms, preferred_title, preferred_artist, artist_parts, raw_title, raw_artist = _build_lyric_query_terms(context)
    candidate_result = search_kuwo_song_candidates(audio_path_str, limit=10)
    if not candidate_result.get("ok"):
        return {"ok": False, "error": "kuwo-no-confident-match", "context": context, "errors": candidate_result.get("errors") or []}

    best = None
    for match in candidate_result.get("matches") or []:
        item = match.get("item") or {}
        score = int(match.get("score") or 0)
        if best is None or score > best[0]:
            best = (score, item, match.get("term") or "")
        if score >= 100:
            break

    if not best or not _is_strict_lyric_match(raw_title, raw_artist, str(best[1].get("name") or "").strip(), [str(best[1].get("artist") or "").strip()], preferred_title, preferred_artist):
        return {"ok": False, "error": "kuwo-no-strict-match", "context": context}

    rid = _normalize_kuwo_music_id(best[1])
    if not rid:
        return {"ok": False, "error": "kuwo-missing-rid", "context": context}

    append_job_log(f"[INFO] kuwo best match score={best[0]} term={best[2]} rid={rid}")
    lyric = fetch_kuwo_candidate_lyric(best[1])
    if not lyric:
        return {"ok": False, "error": "kuwo-empty-lyric", "context": context}
    return {"ok": True, "lyrics": lyric, "source": "kuwo", "context": context, "candidate": best[1]}


def search_kugou_lyrics(audio_path_str: str) -> dict:
    audio_path = Path(audio_path_str)
    context = track_search_context(audio_path)
    title = context["title"]
    if not title:
        return {"ok": False, "error": "missing-title", "context": context}

    query_terms, preferred_title, preferred_artist, artist_parts, raw_title, raw_artist = _build_lyric_query_terms(context)
    candidate_result = search_kugou_song_candidates(audio_path_str, limit=10)
    if not candidate_result.get("ok"):
        return {"ok": False, "error": "kugou-no-confident-match", "context": context, "errors": candidate_result.get("errors") or []}

    best = None
    for match in candidate_result.get("matches") or []:
        item = match.get("item") or {}
        score = int(match.get("score") or 0)
        if best is None or score > best[0]:
            best = (score, item, match.get("term") or "")
        if score >= 100:
            break

    if not best or not _is_strict_lyric_match(raw_title, raw_artist, str(best[1].get("song") or "").strip(), [str(best[1].get("singer") or "").strip()], preferred_title, preferred_artist):
        return {"ok": False, "error": "kugou-no-strict-match", "context": context}

    lyric = fetch_kugou_candidate_lyric(best[1])

    if not lyric:
        return {"ok": False, "error": "kugou-empty-lyric", "context": context}
    return {"ok": True, "lyrics": lyric, "source": "kugou", "context": context, "candidate": best[1]}


def search_qq_lyrics(audio_path_str: str) -> dict:
    audio_path = Path(audio_path_str)
    context = track_search_context(audio_path)
    title = context["title"]
    if not title:
        return {"ok": False, "error": "missing-title", "context": context}

    query_terms, preferred_title, preferred_artist, artist_parts, raw_title, raw_artist = _build_lyric_query_terms(context)
    candidate_result = search_qq_song_candidates(audio_path_str, limit=10)
    if not candidate_result.get("ok"):
        return {"ok": False, "error": "qq-no-confident-match", "context": context, "errors": candidate_result.get("errors") or []}

    best = None
    for match in candidate_result.get("matches") or []:
        item = match.get("item") or {}
        score = int(match.get("score") or 0)
        if best is None or score > best[0]:
            best = (score, item, match.get("term") or "")
        if score >= 100:
            break

    best_artists = [str(s.get("name") or "").strip() for s in ((best[1].get("singer") or [])) if s.get("name")]
    best_title = str(best[1].get("songname") or best[1].get("title") or "").strip()
    if not best or not _is_strict_lyric_match(raw_title, raw_artist, best_title, best_artists, preferred_title, preferred_artist):
        return {"ok": False, "error": "qq-no-strict-match", "context": context}

    lyric = fetch_qq_candidate_lyric(best[1])

    if not lyric:
        return {"ok": False, "error": "qq-lyric-unavailable", "context": context}
    return {"ok": True, "lyrics": lyric, "source": "qq", "context": context, "candidate": best[1]}


def search_multisource_lyrics(audio_path_str: str) -> dict:
    audio_path = Path(audio_path_str)
    prefer_netease = should_prefer_netease_lyrics(audio_path)
    providers = [
        ("lrclib", search_lrclib_lyrics),
        ("netease", search_netease_lyrics),
        ("qq", search_qq_lyrics),
        ("kugou", search_kugou_lyrics),
        ("kuwo", search_kuwo_lyrics),
    ]
    if prefer_netease:
        providers = [
            ("netease", search_netease_lyrics),
            ("qq", search_qq_lyrics),
            ("kugou", search_kugou_lyrics),
            ("kuwo", search_kuwo_lyrics),
            ("lrclib", search_lrclib_lyrics),
        ]

    last_error = None
    errors = []
    for source_name, func in providers:
        result = func(audio_path_str)
        if result.get("ok"):
            return result
        last_error = result.get("error") or f"{source_name}-unknown-error"
        errors.append({"source": source_name, "error": last_error})
        append_job_log(f"[WARN] {source_name} fallback -> {audio_path} :: {last_error}")
    return {"ok": False, "error": last_error or "all-providers-failed", "errors": errors}


def _download_image_bytes(url: str, headers: Optional[dict] = None) -> tuple[bytes, str]:
    session = build_http_session()
    resp = session.get(url, headers=headers or {}, timeout=request_timeout())
    resp.raise_for_status()
    return resp.content, str(resp.headers.get("Content-Type") or "").strip()


def search_netease_album_art(audio_path_str: str) -> dict:
    audio_path = Path(audio_path_str)
    context = track_search_context(audio_path)
    title = context["title"]
    if not title:
        return {"ok": False, "error": "missing-title", "context": context}

    session = build_http_session()
    query_terms, preferred_title, preferred_artist, artist_parts, raw_title, raw_artist = _build_lyric_query_terms(context)
    title_cf = _cf_text(raw_title)
    artist_cf = _cf_text(raw_artist)
    part_cfs = [_cf_text(p) for p in artist_parts]
    preferred_title_cf = _cf_text(preferred_title)
    preferred_artist_cf = _cf_text(preferred_artist)
    best = None
    near_matches = []
    errors = []

    for term in query_terms[:6]:
        try:
            resp = session.get(
                "https://music.163.com/api/cloudsearch/pc",
                params={"s": term, "type": "1", "limit": "10", "offset": "0"},
                headers={"Referer": "https://music.163.com/"},
                timeout=min(request_timeout(), 8),
            )
            resp.raise_for_status()
            songs = ((resp.json() or {}).get("result") or {}).get("songs") or []
        except Exception as exc:
            errors.append(str(exc))
            continue

        for song in songs:
            candidate_title = str(song.get("name") or "").strip()
            artists = [str(a.get("name") or "").strip() for a in (song.get("ar") or []) if a.get("name")]
            score = _score_song_candidate(
                title_cf,
                artist_cf,
                part_cfs,
                preferred_title_cf,
                preferred_artist_cf,
                candidate_title,
                artists,
                boost_exact_combo=True,
            )
            near_matches.append({"score": score, "song": song, "term": term})
            if _is_strict_lyric_match(raw_title, raw_artist, candidate_title, artists, preferred_title, preferred_artist):
                if best is None or score > best[0]:
                    best = (max(score, 140), song, term)
                if score >= 100:
                    break
        if best is not None and best[0] >= 100:
            break

    if not best:
        near_matches.sort(key=lambda item: -int(item.get("score") or 0))
        if near_matches:
            top_song = near_matches[0].get("song") or {}
            album_info = top_song.get("al") or {}
            pic_url = str(album_info.get("picUrl") or "").strip()
            if pic_url and int(near_matches[0].get("score") or 0) >= 90:
                best = (int(near_matches[0].get("score") or 0), top_song, near_matches[0].get("term") or "")

    if not best:
        return {"ok": False, "error": "netease-no-strict-match", "context": context, "errors": errors}

    album_info = (best[1].get("al") or {}) if isinstance(best[1], dict) else {}
    pic_url = str(album_info.get("picUrl") or "").strip()
    if not pic_url:
        return {"ok": False, "error": "netease-picurl-missing", "context": context, "candidate": best[1]}

    art_url = pic_url.replace("http://", "https://")
    if "?" not in art_url:
        art_url = f"{art_url}?param=1200y1200"

    try:
        image_bytes, content_type = _download_image_bytes(art_url, headers={"Referer": "https://music.163.com/"})
    except Exception as exc:
        return {"ok": False, "error": f"netease-image-download-failed: {exc}", "context": context, "candidate": best[1]}

    return {
        "ok": True,
        "image_bytes": image_bytes,
        "mime_type": content_type,
        "source": "netease",
        "context": context,
        "candidate": best[1],
        "art_url": art_url,
    }


def search_kugou_album_art(audio_path_str: str) -> dict:
    audio_path = Path(audio_path_str)
    context = track_search_context(audio_path)
    title = context["title"]
    if not title:
        return {"ok": False, "error": "missing-title", "context": context}

    query_terms, preferred_title, preferred_artist, _artist_parts, raw_title, raw_artist = _build_lyric_query_terms(context)
    candidate_result = search_kugou_song_candidates(audio_path_str, limit=10)
    if not candidate_result.get("ok"):
        return {"ok": False, "error": "kugou-no-confident-match", "context": context, "errors": candidate_result.get("errors") or []}

    best = None
    for match in candidate_result.get("matches") or []:
        item = match.get("item") or {}
        score = int(match.get("score") or 0)
        song_title = str(item.get("song") or "").strip()
        artists = [str(item.get("singer") or "").strip()]
        if not _is_strict_lyric_match(raw_title, raw_artist, song_title, artists, preferred_title, preferred_artist):
            continue
        if best is None or score > best[0]:
            best = (score, item)
        if score >= 100:
            break

    if not best:
        return {"ok": False, "error": "kugou-no-strict-match", "context": context}

    session = build_http_session()
    for term in query_terms[:6]:
        try:
            resp = session.get(
                "http://mobilecdn.kugou.com/api/v3/search/song",
                params={"format": "json", "keyword": term, "page": "1", "pagesize": "10", "showtype": "1"},
                timeout=min(request_timeout(), 8),
            )
            resp.raise_for_status()
            items = (((resp.json() or {}).get("data") or {}).get("info") or [])
        except Exception:
            continue

        strict_matches = []
        for item in items:
            candidate_title = str(item.get("songname") or item.get("filename") or "").strip()
            singer_name = str(item.get("singername") or "").strip()
            artists = [part.strip() for part in re.split(r"[、/,;&]", singer_name) if part.strip()] or [singer_name]
            if not _is_strict_lyric_match(raw_title, raw_artist, candidate_title, artists, preferred_title, preferred_artist):
                continue
            strict_matches.append(item)

        if not strict_matches:
            continue

        cover_item = strict_matches[0]
        img_url = str(cover_item.get("imgurl") or cover_item.get("album_img") or "").strip()
        if not img_url:
            continue
        art_url = img_url.replace("{size}", "1200").replace("/400/", "/1200/")
        art_url = art_url.replace("http://", "https://")
        try:
            image_bytes, content_type = _download_image_bytes(art_url)
        except Exception as exc:
            return {"ok": False, "error": f"kugou-image-download-failed: {exc}", "context": context, "candidate": cover_item}
        return {
            "ok": True,
            "image_bytes": image_bytes,
            "mime_type": content_type,
            "source": "kugou",
            "context": context,
            "candidate": cover_item,
            "art_url": art_url,
        }

    return {"ok": False, "error": "kugou-cover-url-missing", "context": context, "candidate": best[1]}


def search_kuwo_album_art(audio_path_str: str) -> dict:
    audio_path = Path(audio_path_str)
    context = track_search_context(audio_path)
    title = context["title"]
    if not title:
        return {"ok": False, "error": "missing-title", "context": context}

    query_terms, preferred_title, preferred_artist, _artist_parts, raw_title, raw_artist = _build_lyric_query_terms(context)
    candidate_result = search_kuwo_song_candidates(audio_path_str, limit=10)
    if not candidate_result.get("ok"):
        return {"ok": False, "error": "kuwo-no-confident-match", "context": context, "errors": candidate_result.get("errors") or []}

    best = None
    for match in candidate_result.get("matches") or []:
        item = match.get("item") or {}
        score = int(match.get("score") or 0)
        song_title = str(item.get("name") or "").strip()
        artists = [str(item.get("artist") or "").strip()]
        if not _is_strict_lyric_match(raw_title, raw_artist, song_title, artists, preferred_title, preferred_artist):
            continue
        if best is None or score > best[0]:
            best = (score, item)
        if score >= 100:
            break

    if not best:
        return {"ok": False, "error": "kuwo-no-strict-match", "context": context}

    session = build_http_session()
    session.headers.update(_kuwo_headers())
    for term in query_terms[:6]:
        try:
            resp = session.get(
                f"https://search.kuwo.cn/r.s?ft=music&all={_kuwo_query_value(term)}&rn=10&pn=0&rformat=json&encoding=gbk",
                timeout=min(request_timeout(), 8),
            )
            resp.raise_for_status()
            items = (_kuwo_parse_search_payload(resp) or {}).get("abslist") or []
        except Exception:
            continue

        strict_matches = []
        for item in items:
            candidate_title = str(item.get("SONGNAME") or item.get("name") or item.get("NAME") or "").strip()
            artist_name = str(item.get("ARTIST") or item.get("artist") or item.get("ARTISTNAME") or "").strip()
            artists = [artist_name] if artist_name else []
            if not _is_strict_lyric_match(raw_title, raw_artist, candidate_title, artists, preferred_title, preferred_artist):
                continue
            strict_matches.append(item)

        if not strict_matches:
            continue

        cover_item = strict_matches[0]
        pic = str(cover_item.get("web_albumpic_short") or cover_item.get("hts_MVPIC") or cover_item.get("MVPIC") or "").strip()
        if not pic:
            continue
        art_url = pic
        if art_url.startswith("//"):
            art_url = f"https:{art_url}"
        elif art_url.startswith("/"):
            art_url = f"https://img4.kuwo.cn{art_url}"
        elif not art_url.startswith("http://") and not art_url.startswith("https://"):
            art_url = f"https://img4.kuwo.cn/star/albumcover/{art_url}"
        art_url = art_url.replace("http://", "https://")
        try:
            image_bytes, content_type = _download_image_bytes(art_url, headers={"Referer": "https://www.kuwo.cn/"})
        except Exception as exc:
            return {"ok": False, "error": f"kuwo-image-download-failed: {exc}", "context": context, "candidate": cover_item}
        return {
            "ok": True,
            "image_bytes": image_bytes,
            "mime_type": content_type,
            "source": "kuwo",
            "context": context,
            "candidate": cover_item,
            "art_url": art_url,
        }

    return {"ok": False, "error": "kuwo-cover-url-missing", "context": context, "candidate": best[1]}


def search_qq_album_art(audio_path_str: str) -> dict:
    audio_path = Path(audio_path_str)
    context = track_search_context(audio_path)
    title = context["title"]
    if not title:
        return {"ok": False, "error": "missing-title", "context": context}

    query_terms, preferred_title, preferred_artist, artist_parts, raw_title, raw_artist = _build_lyric_query_terms(context)
    candidate_result = search_qq_song_candidates(audio_path_str, limit=10)
    if not candidate_result.get("ok"):
        return {"ok": False, "error": "qq-no-confident-match", "context": context, "errors": candidate_result.get("errors") or []}

    best = None
    for match in candidate_result.get("matches") or []:
        item = match.get("item") or {}
        score = int(match.get("score") or 0)
        song_title = str(item.get("songname") or item.get("title") or "").strip()
        artists = [str(s.get("name") or "").strip() for s in (item.get("singer") or []) if s.get("name")]
        if not _is_strict_lyric_match(raw_title, raw_artist, song_title, artists, preferred_title, preferred_artist):
            continue
        if best is None or score > best[0]:
            best = (score, item)
        if score >= 100:
            break

    if not best:
        return {"ok": False, "error": "qq-no-strict-match", "context": context}

    item = best[1]
    album_mid = str(item.get("albummid") or item.get("albumMid") or item.get("albumMID") or "").strip()
    if not album_mid:
        # smartbox 搜索不返回专辑 ID，改用详情接口按 songmid 补全
        songmid = str(item.get("mid") or item.get("songmid") or "").strip()
        if songmid:
            detail = fetch_qq_song_details([songmid]).get(songmid) or {}
            album_mid = str(detail.get("album_mid") or "").strip()

    if not album_mid:
        return {"ok": False, "error": "qq-album-mid-missing", "context": context, "candidate": item}

    art_url = f"https://y.qq.com/music/photo_new/T002R1200x1200M000{album_mid}.jpg"
    try:
        image_bytes, content_type = _download_image_bytes(
            art_url,
            headers={"Referer": "https://y.qq.com/", "Origin": "https://y.qq.com"},
        )
    except Exception as exc:
        return {"ok": False, "error": f"qq-image-download-failed: {exc}", "context": context, "candidate": item}

    return {
        "ok": True,
        "image_bytes": image_bytes,
        "mime_type": content_type,
        "source": "qq",
        "context": context,
        "candidate": item,
        "art_url": art_url,
    }


def search_itunes_album_art(audio_path_str: str) -> dict:
    audio_path = Path(audio_path_str)
    context = track_search_context(audio_path)
    term = f"{context['artist']} {context['album']}"
    if not context['artist'] or not context['album']:
        return {"ok": False, "error": "missing-artist-or-album", "context": context}
    session = build_http_session()
    params = {
        "term": term,
        "entity": "album",
        "limit": 10,
        "country": "CN",
    }
    try:
        resp = session.get("https://itunes.apple.com/search", params=params, timeout=request_timeout())
        resp.raise_for_status()
        items = (resp.json() or {}).get("results") or []
    except Exception as exc:
        return {"ok": False, "error": f"itunes-request-failed: {exc}", "context": context}

    best = None
    for item in items:
        art = item.get("artworkUrl100") or item.get("artworkUrl60")
        if not art:
            continue
        cand_artist = str(item.get("artistName") or "").strip().casefold()
        cand_album = str(item.get("collectionName") or "").strip().casefold()
        score = 0
        if cand_artist == context['artist'].casefold():
            score += 45
        elif cand_artist and (cand_artist in context['artist'].casefold() or context['artist'].casefold() in cand_artist):
            score += 20
        if cand_album == context['album'].casefold():
            score += 55
        elif cand_album and (cand_album in context['album'].casefold() or context['album'].casefold() in cand_album):
            score += 25
        if best is None or score > best[0]:
            best = (score, art.replace('100x100bb', '1200x1200bb'), item)
    if not best or best[0] < 55:
        return {"ok": False, "error": "itunes-no-confident-match", "context": context}
    try:
        image_bytes, content_type = _download_image_bytes(best[1])
    except Exception as exc:
        return {"ok": False, "error": f"itunes-image-download-failed: {exc}", "context": context}
    return {
        "ok": True,
        "image_bytes": image_bytes,
        "mime_type": content_type,
        "source": "itunes",
        "context": context,
        "candidate": best[2],
    }


    candidates = [
        folder_path / "cover.jpg",
        folder_path / "cover.png",
        folder_path / "Cover.jpg",
        folder_path / "Cover.png",
        folder_path / "folder.jpg",
        folder_path / "folder.png",
        folder_path / "Folder.jpg",
        folder_path / "Folder.png",
    ]
    return any(p.exists() and p.is_file() for p in candidates)


def should_prefer_netease_lyrics(audio_path: Path) -> bool:
    context = track_search_context(audio_path)
    filename_candidates = context.get("filename_candidates") or []
    title = str(context.get("title") or "").strip()
    artist = str(context.get("artist") or "").strip()
    if '《' in title and '》' in title:
        return True
    if filename_candidates:
        top = filename_candidates[0]
        if top.get('artist') and top.get('artist') != artist:
            return True
        if top.get('title') and top.get('title') != title:
            return True
    return False


def is_mixed_album_art_folder(folder_path: Path) -> bool:
    folder_str = str(folder_path.resolve() if folder_path.exists() else folder_path).strip()
    return folder_str in MIXED_FOLDER_EXACT_PATHS


def album_art_target_path(folder_path: Path) -> Path:
    return folder_path / "cover.jpg"


def has_album_art_file(folder_path: Path) -> bool:
    candidates = [
        folder_path / "cover.jpg",
        folder_path / "cover.png",
        folder_path / "Cover.jpg",
        folder_path / "Cover.png",
        folder_path / "folder.jpg",
        folder_path / "folder.png",
        folder_path / "Folder.jpg",
        folder_path / "Folder.png",
    ]
    return any(p.exists() and p.is_file() for p in candidates)


def has_album_art(audio_path: Path, folder_path: Optional[Path] = None, include_embedded: bool = True) -> bool:
    if folder_path and has_album_art_file(folder_path):
        return True
    if not include_embedded:
        return False
    flags = read_audio_metadata_flags(str(audio_path.resolve()))
    return bool(flags.get("has_embedded_cover"))


def detect_image_mime(image_bytes: bytes, fallback: str = "image/jpeg") -> str:
    if image_bytes.startswith(b"\x89PNG\r\n\x1a\n"):
        return "image/png"
    if image_bytes.startswith(b"\xff\xd8\xff"):
        return "image/jpeg"
    if image_bytes.startswith((b"GIF87a", b"GIF89a")):
        return "image/gif"
    if image_bytes[:4] == b"RIFF" and image_bytes[8:12] == b"WEBP":
        return "image/webp"
    return fallback


def write_cover_to_audio_file(audio_path: Path, image_bytes: bytes, mime_type: Optional[str] = None, overwrite: bool = False) -> tuple[bool, str]:
    suffix = audio_path.suffix.lower()
    normalized_mime = detect_image_mime(image_bytes, mime_type or "image/jpeg")

    if suffix == '.mp3':
        try:
            try:
                tags = ID3(str(audio_path))
            except ID3NoHeaderError:
                tags = ID3()
            existing_apic_keys = [key for key in tags.keys() if str(key).startswith('APIC') and getattr(tags.get(key), 'data', None)]
            if existing_apic_keys and not overwrite:
                return False, 'embedded cover already exists'
            for key in list(tags.keys()):
                if str(key).startswith('APIC'):
                    del tags[key]
            tags.add(APIC(encoding=3, mime=normalized_mime, type=3, desc='Cover', data=image_bytes))
            tags.save(str(audio_path))
            return True, 'embedded mp3 cover written'
        except Exception as exc:
            return False, str(exc)

    if suffix == '.flac':
        try:
            audio = FLAC(str(audio_path))
            if getattr(audio, 'pictures', None) and not overwrite:
                return False, 'embedded cover already exists'
            audio.clear_pictures()
            picture = Picture()
            picture.type = 3
            picture.mime = normalized_mime
            picture.desc = 'Cover'
            picture.data = image_bytes
            audio.add_picture(picture)
            audio.save()
            return True, 'embedded flac cover written'
        except Exception as exc:
            return False, str(exc)

    if suffix in {'.m4a', '.mp4', '.aac'}:
        try:
            audio = MP4(str(audio_path))
            if audio.get('covr') and not overwrite:
                return False, 'embedded cover already exists'
            cover_format = MP4Cover.FORMAT_PNG if normalized_mime == 'image/png' else MP4Cover.FORMAT_JPEG
            audio['covr'] = [MP4Cover(image_bytes, imageformat=cover_format)]
            audio.save()
            return True, 'embedded mp4 cover written'
        except Exception as exc:
            return False, str(exc)

    return False, f'unsupported embedded cover format: {suffix}'


def collect_missing_lyrics_rows(music_root: Path, extensions: set[str], skip_dirs: List[str], limit: int = 200, include_embedded: bool = True) -> dict:
    missing_rows = []
    total_missing = 0
    for current_root, dirnames, filenames in os.walk(music_root):
        dirnames[:] = [d for d in dirnames if d not in skip_dirs]
        current = Path(current_root)
        matched = sorted([current / name for name in filenames if (current / name).suffix.lower() in extensions])
        if not matched:
            continue
        artist_name = current.name
        for audio_path in matched:
            if has_any_lyric(audio_path, include_embedded=include_embedded):
                continue
            total_missing += 1
            stem_name = audio_path.stem
            search_hint = f"{current.name} {stem_name} 歌词"
            if len(missing_rows) < limit:
                missing_rows.append({
                    "artist": artist_name,
                    "title": stem_name,
                    "filename": audio_path.name,
                    "source_file": str(audio_path),
                    "folder_path": str(current),
                    "search_hint": search_hint,
                    "target_mode": "embedded-lyrics-preferred",
                })
    return {
        "missing_lyrics_count": total_missing,
        "missing_lyrics_rows": missing_rows,
    }


def collect_missing_album_art_rows(music_root: Path, extensions: set[str], skip_dirs: List[str], limit: int = 200, include_embedded: bool = True) -> dict:
    missing_rows = []
    skipped_mixed_rows = []
    missing_song_rows = []
    mtw_available_song_rows = []
    no_embedded_song_rows = []
    total_missing = 0
    total_skipped_mixed = 0
    total_missing_songs = 0
    total_mtw_available_songs = 0
    total_embedded_cover_songs = 0
    total_no_embedded_cover_songs = 0
    mtw_cover_lookup = load_music_tag_web_cover_lookup()
    for current_root, dirnames, filenames in os.walk(music_root):
        dirnames[:] = [d for d in dirnames if d not in skip_dirs]
        current = Path(current_root)
        matched = sorted([current / name for name in filenames if (current / name).suffix.lower() in extensions])
        if not matched:
            continue

        if has_album_art_file(current):
            continue

        target_file = album_art_target_path(current)
        explicit_mixed_folder = is_mixed_album_art_folder(current)
        mtw_cover_item = mtw_cover_lookup.get(str(current.resolve())) or mtw_cover_lookup.get(str(current))
        mtw_is_mixed_folder = explicit_mixed_folder or bool((mtw_cover_item or {}).get("mtw_folder_is_mixed"))
        mtw_has_cover = bool(mtw_cover_item) and not mtw_is_mixed_folder

        first_embedded_audio = None
        embedded_cover_count = 0
        for audio_path in matched:
            song_embedded_cover = False
            if include_embedded:
                flags = read_audio_metadata_flags(str(audio_path.resolve()))
                song_embedded_cover = bool(flags.get("has_embedded_cover"))
                if song_embedded_cover:
                    embedded_cover_count += 1
                    total_embedded_cover_songs += 1
                    if first_embedded_audio is None:
                        first_embedded_audio = audio_path
                else:
                    total_no_embedded_cover_songs += 1
                    if len(no_embedded_song_rows) < max(limit * 5, 500):
                        no_embedded_song_rows.append({
                            "artist": current.name,
                            "title": audio_path.stem,
                            "filename": audio_path.name,
                            "source_file": str(audio_path),
                            "folder_path": str(current),
                            "target_file": str(target_file),
                            "has_embedded_cover": False,
                            "mixed_folder": mtw_is_mixed_folder,
                        })

            base_row = {
                "artist": current.name,
                "title": audio_path.stem,
                "filename": audio_path.name,
                "source_file": str(audio_path),
                "folder_path": str(current),
                "target_file": str(target_file),
                "has_embedded_cover": song_embedded_cover,
            }
            if mtw_has_cover:
                total_mtw_available_songs += 1
                if len(mtw_available_song_rows) < max(limit * 5, 500):
                    mtw_available_song_rows.append({
                        **base_row,
                        "mtw_attachment_source": str(mtw_cover_item.get("attachment_source") or ""),
                        "mtw_album_name": str(mtw_cover_item.get("album_name") or ""),
                    })
            else:
                total_missing_songs += 1
                if len(missing_song_rows) < max(limit * 5, 500):
                    missing_song_rows.append({
                        **base_row,
                        "mixed_folder": mtw_is_mixed_folder,
                    })

        source_audio = first_embedded_audio or matched[0]
        mixed_folder = explicit_mixed_folder or mtw_is_mixed_folder or (len(matched) > 1 and embedded_cover_count not in (0, len(matched)))
        if mixed_folder:
            navidrome_cover_status = "mixed-folder-skip"
            total_skipped_mixed += 1
        else:
            total_missing += 1

        row_payload = {
            "artist": current.name,
            "source_file": str(source_audio),
            "folder_path": str(current),
            "target_file": str(target_file),
            "has_embedded_cover": embedded_cover_count > 0,
            "has_mtw_cover": mtw_has_cover,
            "navidrome_cover_status": navidrome_cover_status,
            "mtw_attachment_source": str((mtw_cover_item or {}).get("attachment_source") or ""),
            "mtw_album_name": str((mtw_cover_item or {}).get("album_name") or ""),
            "mixed_folder": mixed_folder,
            "embedded_cover_count": embedded_cover_count,
            "audio_file_count": len(matched),
            "mtw_folder_candidate_count": int((mtw_cover_item or {}).get("mtw_folder_candidate_count") or 0),
            "mtw_folder_album_id_count": int((mtw_cover_item or {}).get("mtw_folder_album_id_count") or 0),
            "mtw_folder_album_name_count": int((mtw_cover_item or {}).get("mtw_folder_album_name_count") or 0),
            "mtw_folder_album_names": list((mtw_cover_item or {}).get("mtw_folder_album_names") or []),
        }

        if mixed_folder:
            if len(skipped_mixed_rows) < limit:
                skipped_mixed_rows.append(row_payload)
        elif len(missing_rows) < limit:
            if embedded_cover_count > 0:
                navidrome_cover_status = "embedded-available"
            elif mtw_has_cover:
                navidrome_cover_status = "mtw-available"
            else:
                navidrome_cover_status = "needs-online-scrape"
            row_payload["navidrome_cover_status"] = navidrome_cover_status
            missing_rows.append(row_payload)

    return {
        "missing_album_art_count": total_missing,
        "missing_album_art_rows": missing_rows,
        "skipped_mixed_album_art_count": total_skipped_mixed,
        "skipped_mixed_album_art_rows": skipped_mixed_rows,
        "missing_album_art_song_count": total_missing_songs,
        "missing_album_art_song_rows": missing_song_rows,
        "mtw_album_art_song_count": total_mtw_available_songs,
        "mtw_album_art_song_rows": mtw_available_song_rows,
        "embedded_album_art_song_count": total_embedded_cover_songs,
        "no_embedded_album_art_song_count": total_no_embedded_cover_songs,
        "no_embedded_album_art_song_rows": no_embedded_song_rows,
    }


def collect_music_tag_web_cover_candidates(limit: int = 200, include_existing: bool = True) -> dict:
    rows = []
    if not MUSIC_TAG_WEB_DB.exists():
        return {"count": 0, "rows": rows, "source": "db-missing"}

    try:
        conn = sqlite3.connect(MUSIC_TAG_WEB_DB)
        cur = conn.cursor()
        cur.execute(
            '''
            SELECT a.id, a.name, at.file, t.path
            FROM music_album a
            LEFT JOIN music_attachment at ON at.id = a.attachment_cover_id
            LEFT JOIN music_track t ON t.album_id = a.id
            WHERE a.attachment_cover_id IS NOT NULL
              AND at.file IS NOT NULL
              AND t.path IS NOT NULL
            ORDER BY a.id ASC
            '''
        )
        seen_targets = set()
        seen_album_ids = set()
        for album_id, album_name, attachment_rel, track_path in cur.fetchall():
            if album_id in seen_album_ids:
                continue
            track_path = str(track_path)
            if not track_path.startswith('/app/media/'):
                continue
            relative_track = track_path.removeprefix('/app/media/').lstrip('/')
            host_track = (MUSIC_TAG_WEB_MEDIA_ROOT / relative_track).resolve()
            folder_path = host_track.parent
            target_file = album_art_target_path(folder_path).resolve()
            attachment_host = (MUSIC_TAG_WEB_MEDIA_ROOT / attachment_rel).resolve()
            if not attachment_host.exists():
                continue
            if not include_existing and target_file.exists():
                continue
            if str(target_file) in seen_targets:
                continue
            seen_targets.add(str(target_file))
            seen_album_ids.add(album_id)
            rows.append({
                "album_id": album_id,
                "album_name": album_name,
                "track_path": str(host_track),
                "folder_path": str(folder_path),
                "attachment_source": str(attachment_host),
                "target_file": str(target_file),
                "target_exists": target_file.exists(),
            })
            if len(rows) >= limit:
                break
        conn.close()
    except Exception as exc:
        return {"count": 0, "rows": rows, "source": f"error:{exc}"}

    return {"count": len(rows), "rows": rows, "source": "music-tag-web-db"}


def load_music_tag_web_cover_lookup() -> dict[str, dict]:
    plan = collect_music_tag_web_cover_candidates(limit=100000, include_existing=True)
    lookup: dict[str, dict] = {}
    grouped: dict[str, list[dict]] = {}
    for item in plan.get("rows", []):
        folder_path = str(item.get("folder_path") or "").strip()
        if not folder_path:
            continue
        grouped.setdefault(folder_path, []).append(item)

    for folder_path, items in grouped.items():
        album_ids = {str(item.get("album_id") or "").strip() for item in items if str(item.get("album_id") or "").strip()}
        album_names = {str(item.get("album_name") or "").strip() for item in items if str(item.get("album_name") or "").strip()}
        mixed = len(items) > 1 and (len(album_ids) > 1 or len(album_names) > 1)
        primary = dict(items[0])
        primary["mtw_folder_candidate_count"] = len(items)
        primary["mtw_folder_album_id_count"] = len(album_ids)
        primary["mtw_folder_album_name_count"] = len(album_names)
        primary["mtw_folder_is_mixed"] = mixed
        primary["mtw_folder_album_names"] = sorted(album_names)
        lookup[folder_path] = primary
    return lookup


def write_music_tag_web_album_art(overwrite: bool = False) -> dict:
    plan = collect_music_tag_web_cover_candidates(limit=100000, include_existing=True)
    rows = plan.get("rows", [])
    result = {
        "ok": True,
        "source": plan.get("source", ""),
        "planned": len(rows),
        "written": 0,
        "skipped_existing": 0,
        "failed": 0,
    }
    append_job_log(f"[INFO] music-tag-web cover plan source: {result['source']}")
    append_job_log(f"[INFO] planned cover targets: {result['planned']}")

    for item in rows:
        source = Path(item["attachment_source"])
        target = Path(item["target_file"])
        album_name = item.get("album_name") or target.parent.name
        if target.exists() and not overwrite:
            result["skipped_existing"] += 1
            append_job_log(f"[SKIP] {album_name} -> {target} (cover.jpg already exists)")
            continue
        try:
            target.parent.mkdir(parents=True, exist_ok=True)
            cmd = [
                "ffmpeg", "-y",
                "-i", str(source),
                "-an",
                "-q:v", "2",
                str(target),
            ]
            proc = subprocess.run(cmd, stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True)
            if proc.returncode != 0:
                raise RuntimeError(proc.stdout.strip() or f"ffmpeg exit {proc.returncode}")
            result["written"] += 1
            append_job_log(f"[WRITE] {album_name} -> {target}")
        except Exception as exc:
            result["failed"] += 1
            append_job_log(f"[FAIL] {album_name} -> {target} :: {exc}")

    append_job_log(
        f"[DONE] written={result['written']} skipped_existing={result['skipped_existing']} failed={result['failed']}"
    )
    result["ok"] = result["failed"] == 0
    return result


def write_lyric_to_audio_file(audio_path: Path, lyrics: str, overwrite: bool = False) -> tuple[bool, str]:
    suffix = audio_path.suffix.lower()
    if suffix == '.mp3':
        try:
            try:
                tags = ID3(str(audio_path))
            except ID3NoHeaderError:
                tags = ID3()
            if not overwrite:
                for key in tags.keys():
                    if str(key).startswith('USLT') and str(tags.get(key)).strip():
                        return False, 'embedded lyrics already exist'
            for key in list(tags.keys()):
                if str(key).startswith('USLT'):
                    del tags[key]
            tags.add(USLT(encoding=3, lang='eng', desc='', text=lyrics))
            tags.save(str(audio_path))
            return True, 'embedded mp3 lyrics written'
        except Exception as exc:
            return False, str(exc)

    if suffix == '.flac':
        try:
            audio = FLAC(str(audio_path))
            if not overwrite and audio.get('LYRICS'):
                existing = ' '.join(audio.get('LYRICS', [])).strip()
                if existing:
                    return False, 'embedded lyrics already exist'
            audio['LYRICS'] = [lyrics]
            audio.save()
            return True, 'embedded flac lyrics written'
        except Exception as exc:
            return False, str(exc)

    if suffix in {'.m4a', '.mp4', '.aac'}:
        try:
            audio = MP4(str(audio_path))
            if not overwrite and audio.get('©lyr'):
                existing = ' '.join(str(x) for x in audio.get('©lyr', [])).strip()
                if existing:
                    return False, 'embedded mp4 lyrics already exist'
            audio['©lyr'] = [lyrics]
            audio.save()
            return True, 'embedded mp4 lyrics written'
        except Exception as exc:
            return False, str(exc)

    return False, f'unsupported embedded lyric format: {suffix}'


def write_music_tag_web_lyrics(overwrite: bool = False) -> dict:
    lyrics_map = load_music_tag_web_lyrics_map()
    result = {
        'ok': True,
        'planned': len(lyrics_map),
        'written_embedded': 0,
        'written_sidecar': 0,
        'skipped_existing': 0,
        'failed': 0,
    }
    append_job_log(f"[INFO] music-tag-web lyric tracks: {result['planned']}")

    for track_path, lyrics in lyrics_map.items():
        if not track_path.startswith('/app/media/'):
            continue
        relative_track = track_path.removeprefix('/app/media/').lstrip('/')
        audio_path = (MUSIC_TAG_WEB_MEDIA_ROOT / relative_track).resolve()
        if not audio_path.exists():
            result['failed'] += 1
            append_job_log(f"[FAIL] missing audio file :: {audio_path}")
            continue

        ok, reason = write_lyric_to_audio_file(audio_path, lyrics, overwrite=overwrite)
        if ok:
            clear_audio_metadata_flags_cache()
            result['written_embedded'] += 1
            append_job_log(f"[WRITE] embedded lyrics -> {audio_path}")
            continue
        if 'already exist' in reason and not overwrite:
            result['skipped_existing'] += 1
            append_job_log(f"[SKIP] {audio_path} ({reason})")
            continue

        try:
            sidecar = audio_path.with_suffix('.lrc')
            if sidecar.exists() and not overwrite:
                result['skipped_existing'] += 1
                append_job_log(f"[SKIP] {sidecar} (sidecar lyric already exists)")
                continue
            sidecar.write_text(lyrics, encoding='utf-8')
            clear_audio_metadata_flags_cache()
            result['written_sidecar'] += 1
            append_job_log(f"[WRITE] sidecar lyric -> {sidecar}")
        except Exception as exc:
            result['failed'] += 1
            append_job_log(f"[FAIL] lyric write -> {audio_path} :: {reason}; sidecar fallback failed: {exc}")

    append_job_log(
        f"[DONE] embedded={result['written_embedded']} sidecar={result['written_sidecar']} skipped_existing={result['skipped_existing']} failed={result['failed']}"
    )
    result['ok'] = result['failed'] == 0
    return result


def write_online_lyrics(overwrite: bool = False, limit: int = 200, only_audio_path: Optional[str] = None, search_keyword: Optional[str] = None) -> dict:
    config = get_config()
    music_root = resolve_music_root(config)
    extensions = set(s.lower() for s in config.get("audio_extensions", []))
    skip_dirs = list(config.get("skip_dirs", []))
    result = {
        'ok': True,
        'planned': 0,
        'written_embedded': 0,
        'written_sidecar': 0,
        'skipped_existing': 0,
        'failed': 0,
        'fetched': 0,
    }
    if only_audio_path:
        rows = [{"source_file": only_audio_path}]
    else:
        scan = collect_missing_lyrics_rows(music_root, extensions, skip_dirs, limit=limit, include_embedded=True)
        rows = scan.get('missing_lyrics_rows', [])
    result['planned'] = len(rows)
    append_job_log(f"[INFO] online lyric targets: {result['planned']}")

    for item in rows:
        actual_audio_path = Path(item['source_file'])
        lookup_audio_path = actual_audio_path
        if search_keyword:
            try:
                lookup_audio_path = actual_audio_path.with_name(f"{search_keyword}{actual_audio_path.suffix or '.mp3'}")
            except Exception:
                lookup_audio_path = actual_audio_path

        if search_keyword:
            candidate_rows = build_lyric_candidates(lookup_audio_path, store_audio_path=actual_audio_path)
            if candidate_rows:
                result.setdefault('manual_candidates', {})[str(actual_audio_path)] = candidate_rows
                result['fetched'] += 1
                append_job_log(f"[INFO] settings lyric candidates -> {actual_audio_path} :: {len(candidate_rows)}")
                continue
            result['failed'] += 1
            append_job_log(f"[FAIL] no lyric candidates for settings search -> {actual_audio_path} :: keyword={search_keyword}")
            continue

        fetched = search_multisource_lyrics(str(lookup_audio_path.resolve()))
        if not fetched.get('ok'):
            result['failed'] += 1
            candidate_rows = build_lyric_candidates(lookup_audio_path, store_audio_path=actual_audio_path)
            if candidate_rows:
                result.setdefault('manual_candidates', {})[str(actual_audio_path)] = candidate_rows
                append_job_log(f"[INFO] lyric candidates available -> {actual_audio_path} :: {len(candidate_rows)}")
            append_job_log(f"[FAIL] lyric fetch -> {actual_audio_path} :: {fetched.get('error')}")
            continue
        result['fetched'] += 1
        lyrics = str(fetched.get('lyrics') or '').strip()
        if not lyrics:
            result['failed'] += 1
            append_job_log(f"[FAIL] empty lyric payload -> {actual_audio_path}")
            continue
        ok, reason = write_lyric_to_audio_file(actual_audio_path, lyrics, overwrite=overwrite)
        if ok:
            clear_audio_metadata_flags_cache()
            result['written_embedded'] += 1
            remove_song_from_lyrics_scan_cache(actual_audio_path)
            append_job_log(f"[WRITE] online embedded lyrics -> {actual_audio_path}")
            continue
        if 'already exist' in reason and not overwrite:
            result['skipped_existing'] += 1
            remove_song_from_lyrics_scan_cache(actual_audio_path)
            append_job_log(f"[SKIP] {actual_audio_path} ({reason})")
            continue
        try:
            sidecar = actual_audio_path.with_suffix('.lrc')
            if sidecar.exists() and not overwrite:
                result['skipped_existing'] += 1
                remove_song_from_lyrics_scan_cache(actual_audio_path)
                append_job_log(f"[SKIP] {sidecar} (sidecar lyric already exists)")
                continue
            sidecar.write_text(lyrics, encoding='utf-8')
            clear_audio_metadata_flags_cache()
            result['written_sidecar'] += 1
            remove_song_from_lyrics_scan_cache(actual_audio_path)
            append_job_log(f"[WRITE] online sidecar lyric -> {sidecar}")
        except Exception as exc:
            result['failed'] += 1
            append_job_log(f"[FAIL] online lyric write -> {audio_path} :: {reason}; sidecar fallback failed: {exc}")

    append_job_log(
        f"[DONE] fetched={result['fetched']} embedded={result['written_embedded']} sidecar={result['written_sidecar']} skipped_existing={result['skipped_existing']} failed={result['failed']}"
    )
    result['ok'] = result['failed'] == 0
    return result


def write_online_song_cover(overwrite: bool = False, only_audio_path: Optional[str] = None) -> dict:
    result = {
        'ok': True,
        'planned': 0,
        'fetched': 0,
        'written': 0,
        'skipped_existing': 0,
        'failed': 0,
    }
    rows = [{"source_file": only_audio_path}] if only_audio_path else []
    result['planned'] = len(rows)
    append_job_log(f"[INFO] online embedded cover targets: {result['planned']}")

    for item in rows:
        audio_path = Path(str(item.get('source_file') or '')).resolve()
        if not audio_path.exists() or not audio_path.is_file():
            result['failed'] += 1
            append_job_log(f"[FAIL] embedded cover write -> {audio_path} :: audio file missing")
            continue
        fetched = None
        fetch_errors = []
        for source_name, func in (("qq", search_qq_album_art), ("netease", search_netease_album_art), ("kugou", search_kugou_album_art), ("kuwo", search_kuwo_album_art), ("itunes", search_itunes_album_art)):
            candidate = func(str(audio_path))
            if candidate.get('ok'):
                fetched = candidate
                append_job_log(f"[INFO] embedded cover source -> {audio_path} :: {source_name}")
                break
            fetch_errors.append(f"{source_name}:{candidate.get('error')}")
            append_job_log(f"[WARN] embedded cover fallback -> {audio_path} :: {source_name} {candidate.get('error')}")
        if not fetched:
            candidate_rows = build_song_cover_candidates(audio_path)
            if candidate_rows:
                result.setdefault('manual_candidates', {})[str(audio_path)] = candidate_rows
                append_job_log(f"[INFO] song cover candidates available -> {audio_path} :: {len(candidate_rows)}")
                continue
            result['failed'] += 1
            append_job_log(f"[FAIL] embedded cover fetch -> {audio_path} :: {' | '.join(fetch_errors) or 'all-providers-failed'}")
            continue
        result['fetched'] += 1
        ok, reason = write_cover_to_audio_file(
            audio_path,
            fetched.get('image_bytes') or b'',
            mime_type=str(fetched.get('mime_type') or ''),
            overwrite=overwrite,
        )
        if ok:
            clear_audio_metadata_flags_cache()
            remove_song_from_album_art_scan_cache(audio_path)
            result['written'] += 1
            append_job_log(f"[WRITE] embedded cover -> {audio_path} :: {fetched.get('source')}")
            continue
        if 'already exists' in reason and not overwrite:
            result['skipped_existing'] += 1
            append_job_log(f"[SKIP] {audio_path} ({reason})")
            continue
        result['failed'] += 1
        append_job_log(f"[FAIL] embedded cover write -> {audio_path} :: {reason}")

    append_job_log(
        f"[DONE] fetched={result['fetched']} written={result['written']} skipped_existing={result['skipped_existing']} failed={result['failed']}"
    )
    result['ok'] = result['failed'] == 0
    return result


def write_online_album_art(overwrite: bool = False, limit: int = 120, only_audio_path: Optional[str] = None, only_folder_path: Optional[str] = None) -> dict:
    config = get_config()
    music_root = resolve_music_root(config)
    extensions = set(s.lower() for s in config.get("audio_extensions", []))
    skip_dirs = list(config.get("skip_dirs", []))
    result = {
        'ok': True,
        'planned': 0,
        'written': 0,
        'skipped_existing': 0,
        'failed': 0,
        'fetched': 0,
    }
    if only_audio_path and only_folder_path:
        rows = [{
            'source_file': only_audio_path,
            'folder_path': only_folder_path,
        }]
    else:
        scan = collect_missing_album_art_rows(music_root, extensions, skip_dirs, limit=limit, include_embedded=True)
        rows = scan.get('missing_album_art_rows', [])
    result['planned'] = len(rows)
    append_job_log(f"[INFO] online album art targets: {result['planned']}")

    for item in rows:
        audio_path = Path(item['source_file'])
        folder_path = Path(item['folder_path'])
        target = album_art_target_path(folder_path)
        if is_mixed_album_art_folder(folder_path):
            result['failed'] += 1
            append_job_log(f"[SKIP] {target} (mixed folder is excluded from directory-level album art auto-write)")
            continue
        if target.exists() and not overwrite:
            result['skipped_existing'] += 1
            append_job_log(f"[SKIP] {target} (cover.jpg already exists)")
            continue
        fetched = search_itunes_album_art(str(audio_path.resolve()))
        if not fetched.get('ok'):
            result['failed'] += 1
            append_job_log(f"[FAIL] album art fetch -> {folder_path} :: {fetched.get('error')}")
            continue
        result['fetched'] += 1
        try:
            target.parent.mkdir(parents=True, exist_ok=True)
            tmp = target.with_suffix('.tmp.jpg')
            tmp.write_bytes(fetched['image_bytes'])
            cmd = ['ffmpeg', '-y', '-i', str(tmp), '-an', '-q:v', '2', str(target)]
            proc = subprocess.run(cmd, stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True)
            tmp.unlink(missing_ok=True)
            if proc.returncode != 0:
                raise RuntimeError(proc.stdout.strip() or f'ffmpeg exit {proc.returncode}')
            result['written'] += 1
            append_job_log(f"[WRITE] online album art -> {target}")
        except Exception as exc:
            result['failed'] += 1
            append_job_log(f"[FAIL] album art write -> {target} :: {exc}")

    append_job_log(
        f"[DONE] fetched={result['fetched']} written={result['written']} skipped_existing={result['skipped_existing']} failed={result['failed']}"
    )
    result['ok'] = result['failed'] == 0
    return result


def get_report() -> dict:
    if REPORT_PATH.exists():
        try:
            return json.loads(REPORT_PATH.read_text(encoding="utf-8"))
        except Exception:
            return {}
    return {}


def build_report_state() -> dict:
    config = get_config()
    music_root = resolve_music_root(config)
    cache_dir = resolve_cache_dir(config)
    export_dir = resolve_export_dir(config)
    report = get_report()
    report_artists = report.get("artists", {}) or {}
    resolver = ArtistImageResolver(config=config, cache_dir=cache_dir)

    artist_rows = []
    success_folders = []
    missing_folders = []
    failed_folders = []
    export_rows = []
    success_artist_count = 0
    failed_artist_count = 0

    for artist, report_item in sorted(report_artists.items()):
        folders = report_item.get("folders", []) or []
        written = set(report_item.get("written", []) or [])
        skipped = set(report_item.get("skipped", []) or [])
        cache_file = resolver._find_cached(artist, sha1_text(artist))
        cache_preview = str(cache_file) if cache_file else None
        exported_files = [str(Path(p).resolve()) for p in (report_item.get("navidrome_exported", []) or [])]
        folder_rows = []
        preview = cache_preview

        for folder_path in folders:
            existing_image = None
            for ext in IMAGE_EXTENSIONS:
                candidate = Path(folder_path) / f"artist{ext}"
                if candidate.exists():
                    existing_image = candidate
                    break
            target_path = str((Path(folder_path) / f"artist{report_item.get('ext', '.jpg')}").resolve())
            status = "success" if existing_image else ("failed" if report_item.get("ok") is False else "missing")
            if target_path in written or target_path in skipped:
                status = "success" if report_item.get("ok") else status
            row = {
                "path": str(folder_path),
                "source_file": "",
                "has_artist_image": bool(existing_image),
                "existing_image": str(existing_image) if existing_image else None,
                "status": status,
            }
            if existing_image and not preview:
                preview = str(existing_image)
            if status == "success":
                success_folders.append({"artist": artist, **row})
            elif status == "failed":
                failed_folders.append({"artist": artist, **row, "error": report_item.get("error", "")})
            else:
                missing_folders.append({"artist": artist, **row})
            folder_rows.append(row)

        status = "success" if (any(r["has_artist_image"] for r in folder_rows) or exported_files) else ("failed" if report_item.get("ok") is False else "missing")
        if status == "success":
            success_artist_count += 1
        elif status == "failed":
            failed_artist_count += 1
        artist_rows.append({
            "artist": artist,
            "status": status,
            "folder_count": len(folders),
            "folders": folder_rows,
            "report": report_item,
            "preview": preview,
            "cache_preview": cache_preview,
        })
        export_rows.append({
            "artist": artist,
            "aliases": report_item.get("navidrome_aliases", []) or [],
            "files": exported_files,
            "count": len(exported_files),
            "preview": exported_files[0] if exported_files else cache_preview,
        })

    stats = {
        "artists": report.get("stats", {}).get("artists", len(report_artists)),
        "success_artists": success_artist_count,
        "failed_artists": failed_artist_count,
        "last_run_success_artists": report.get("stats", {}).get("resolved", 0),
        "report_written": report.get("stats", {}).get("written", 0),
        "report_failed_artists": report.get("stats", {}).get("failed", 0),
        "report_skipped_existing": report.get("stats", {}).get("skipped_existing", 0),
        "navidrome_exported_files": sum(item["count"] for item in export_rows),
    }

    return {
        "config_path": str(CONFIG_PATH),
        "report_path": str(REPORT_PATH),
        "music_root": str(music_root),
        "cache_dir": str(cache_dir),
        "navidrome_export_dir": str(export_dir) if export_dir else "",
        "stats": stats,
        "artists": artist_rows,
        "navidrome_exports": export_rows,
        "success_folders": success_folders,
        "missing_folders": missing_folders,
        "failed_folders": failed_folders,
        "report": report,
        "job": dict(job_state),
        "data_mode": "report",
    }


def load_scan_cache(path: Path) -> dict:
    data = load_json_file(path, default={})
    return data if isinstance(data, dict) else {}


def save_scan_cache(path: Path, payload: dict) -> None:
    write_json_file(path, payload)


def is_scan_cache_stale(data: Optional[dict], ttl_seconds: int = 300) -> bool:
    if not isinstance(data, dict) or not data:
        return True
    updated_at = str(data.get("updated_at") or "").strip()
    if not updated_at:
        return True
    try:
        updated = datetime.strptime(updated_at, "%Y-%m-%d %H:%M:%S")
    except Exception:
        return True
    return (datetime.now() - updated).total_seconds() > ttl_seconds


def remove_song_from_album_art_scan_cache(audio_path: Path) -> None:
    """单曲补封面成功后，把这首歌从「无内嵌封面」缓存里移除"""
    try:
        cache = load_scan_cache(ALBUM_ART_SCAN_CACHE_PATH)
    except Exception:
        return
    if not cache:
        return
    key_candidates = ("missing_album_art_song_rows", "no_embedded_album_art_song_rows")
    source_file = str(audio_path)
    changed = False
    for key in key_candidates:
        rows = list(cache.get(key) or [])
        if not rows:
            continue
        filtered = [r for r in rows if str(r.get("source_file") or "") != source_file]
        if len(filtered) != len(rows):
            cache[key] = filtered
            changed = True
    if "no_embedded_album_art_songs" in cache:
        rows = cache.get("missing_album_art_song_rows") or cache.get("no_embedded_album_art_song_rows") or []
        try:
            cache["no_embedded_album_art_songs"] = len(rows)
            changed = True
        except Exception:
            pass
    if "no_embedded_album_art_song_count" in cache:
        rows = cache.get("no_embedded_album_art_song_rows") or []
        try:
            cache["no_embedded_album_art_song_count"] = len(rows)
            changed = True
        except Exception:
            pass
    if "missing_album_art_song_count" in cache and "missing_album_art_song_rows" in cache:
        try:
            cache["missing_album_art_song_count"] = len(cache.get("missing_album_art_song_rows") or [])
            changed = True
        except Exception:
            pass
    if changed:
        cache["updated_at"] = datetime.now().strftime("%Y-%m-%d %H:%M:%S")
        try:
            save_scan_cache(ALBUM_ART_SCAN_CACHE_PATH, cache)
        except Exception:
            pass


def remove_song_from_lyrics_scan_cache(audio_path: Path) -> None:
    cache = load_scan_cache(LYRICS_SCAN_CACHE_PATH)
    if not cache:
        return
    rows = list(cache.get("missing_lyrics_rows") or [])
    source_file = str(audio_path)
    filtered_rows = [row for row in rows if str(row.get("source_file") or "") != source_file]
    removed = len(rows) - len(filtered_rows)
    if removed <= 0:
        attempts = dict(cache.get("auto_lyrics_attempts") or {})
        if source_file in attempts:
            attempts.pop(source_file, None)
            cache["auto_lyrics_attempts"] = attempts
            cache["updated_at"] = datetime.now().strftime("%Y-%m-%d %H:%M:%S")
            save_scan_cache(LYRICS_SCAN_CACHE_PATH, cache)
        return
    cache["missing_lyrics_rows"] = filtered_rows
    cache["missing_lyrics_count"] = max(0, int(cache.get("missing_lyrics_count") or 0) - removed)
    attempts = dict(cache.get("auto_lyrics_attempts") or {})
    if source_file in attempts:
        attempts.pop(source_file, None)
        cache["auto_lyrics_attempts"] = attempts
    cache["updated_at"] = datetime.now().strftime("%Y-%m-%d %H:%M:%S")
    save_scan_cache(LYRICS_SCAN_CACHE_PATH, cache)


def try_auto_scrape_lyric_once(audio_path: Path, overwrite: bool = False) -> dict:
    fetched = search_multisource_lyrics(str(audio_path.resolve()))
    if not fetched.get("ok"):
        return {
            "ok": False,
            "error": str(fetched.get("error") or "lyric-fetch-failed"),
            "source": str(fetched.get("source") or ""),
        }

    lyrics = str(fetched.get("lyrics") or "").strip()
    if not lyrics:
        return {"ok": False, "error": "empty-lyrics-payload", "source": str(fetched.get("source") or "")}

    ok, reason = write_lyric_to_audio_file(audio_path, lyrics, overwrite=overwrite)
    if ok:
        clear_audio_metadata_flags_cache()
        return {"ok": True, "write_mode": "embedded", "source": str(fetched.get("source") or "")}

    if 'already exist' in reason and not overwrite:
        clear_audio_metadata_flags_cache()
        return {"ok": True, "write_mode": "already-exists", "source": str(fetched.get("source") or "")}

    try:
        sidecar = audio_path.with_suffix('.lrc')
        if sidecar.exists() and not overwrite:
            clear_audio_metadata_flags_cache()
            return {"ok": True, "write_mode": "sidecar-already-exists", "source": str(fetched.get("source") or "")}
        sidecar.write_text(lyrics, encoding='utf-8')
        clear_audio_metadata_flags_cache()
        return {"ok": True, "write_mode": "sidecar", "source": str(fetched.get("source") or "")}
    except Exception as exc:
        return {"ok": False, "error": f"{reason}; sidecar fallback failed: {exc}", "source": str(fetched.get("source") or "")}


def run_lyrics_scan_job() -> dict:
    config = get_config()
    music_root = resolve_music_root(config)
    extensions = set(s.lower() for s in config.get("audio_extensions", []))
    skip_dirs = list(config.get("skip_dirs", []))
    append_job_log("[INFO] starting lyrics scan job")
    scan = collect_missing_lyrics_rows(music_root, extensions, skip_dirs, limit=1000, include_embedded=True)
    previous_cache = load_scan_cache(LYRICS_SCAN_CACHE_PATH)
    auto_attempts = dict(previous_cache.get("auto_lyrics_attempts") or {})
    failed_rows = []
    auto_attempted_now = 0
    auto_fixed_now = 0
    auto_failed_now = 0

    for row in scan.get("missing_lyrics_rows", []) or []:
        source_file = str(row.get("source_file") or "")
        if not source_file:
            continue
        audio_path = Path(source_file)
        attempt_info = auto_attempts.get(source_file)

        if attempt_info:
            failed_rows.append({
                **row,
                "auto_attempted": True,
                "auto_attempt_status": str(attempt_info.get("status") or "failed"),
                "auto_attempted_at": str(attempt_info.get("attempted_at") or ""),
                "auto_attempt_error": str(attempt_info.get("error") or ""),
            })
            continue

        auto_attempted_now += 1
        append_job_log(f"[INFO] auto lyric scrape -> {audio_path}")
        result = try_auto_scrape_lyric_once(audio_path)
        if result.get("ok"):
            auto_fixed_now += 1
            append_job_log(f"[WRITE] auto lyric success -> {audio_path} :: {result.get('write_mode')}")
            continue

        auto_failed_now += 1
        error_text = str(result.get("error") or "lyric-auto-scrape-failed")
        attempted_at = datetime.now().strftime("%Y-%m-%d %H:%M:%S")
        auto_attempts[source_file] = {
            "status": "failed",
            "attempted_at": attempted_at,
            "error": error_text,
        }
        append_job_log(f"[FAIL] auto lyric scrape -> {audio_path} :: {error_text}")
        failed_rows.append({
            **row,
            "auto_attempted": True,
            "auto_attempt_status": "failed",
            "auto_attempted_at": attempted_at,
            "auto_attempt_error": error_text,
        })

    stale_attempts = {str(row.get("source_file") or "") for row in failed_rows if str(row.get("source_file") or "")}
    auto_attempts = {k: v for k, v in auto_attempts.items() if k in stale_attempts}

    payload = {
        "ok": True,
        "scan_type": "lyrics",
        "updated_at": datetime.now().strftime("%Y-%m-%d %H:%M:%S"),
        "missing_lyrics_count": len(failed_rows),
        "missing_lyrics_rows": failed_rows,
        "auto_lyrics_attempts": auto_attempts,
        "auto_lyrics_attempted_now": auto_attempted_now,
        "auto_lyrics_fixed_now": auto_fixed_now,
        "auto_lyrics_failed_now": auto_failed_now,
        "raw_missing_lyrics_count": scan.get("missing_lyrics_count", 0),
    }
    save_scan_cache(LYRICS_SCAN_CACHE_PATH, payload)
    append_job_log(
        f"[DONE] lyrics scan raw_missing={payload['raw_missing_lyrics_count']} auto_attempted={auto_attempted_now} auto_fixed={auto_fixed_now} failed_list={payload['missing_lyrics_count']}"
    )
    return payload


def run_album_art_scan_job() -> dict:
    config = get_config()
    music_root = resolve_music_root(config)
    extensions = set(s.lower() for s in config.get("audio_extensions", []))
    skip_dirs = list(config.get("skip_dirs", []))
    append_job_log("[INFO] starting album art scan job")
    scan = collect_missing_album_art_rows(music_root, extensions, skip_dirs, limit=200, include_embedded=True)
    payload = {
        "ok": True,
        "scan_type": "album-art",
        "updated_at": datetime.now().strftime("%Y-%m-%d %H:%M:%S"),
        "library_signature": collect_library_mtime_signature(music_root, extensions, skip_dirs),
        "missing_album_art_count": scan.get("missing_album_art_count", 0),
        "missing_album_art_rows": scan.get("missing_album_art_rows", []),
        "skipped_mixed_album_art_count": scan.get("skipped_mixed_album_art_count", 0),
        "skipped_mixed_album_art_rows": scan.get("skipped_mixed_album_art_rows", []),
        "missing_album_art_song_count": scan.get("missing_album_art_song_count", 0),
        "missing_album_art_song_rows": scan.get("missing_album_art_song_rows", []),
        "mtw_album_art_song_count": scan.get("mtw_album_art_song_count", 0),
        "mtw_album_art_song_rows": scan.get("mtw_album_art_song_rows", []),
        "embedded_album_art_song_count": scan.get("embedded_album_art_song_count", 0),
        "no_embedded_album_art_song_count": scan.get("no_embedded_album_art_song_count", 0),
        "no_embedded_album_art_song_rows": scan.get("no_embedded_album_art_song_rows", []),
    }
    save_scan_cache(ALBUM_ART_SCAN_CACHE_PATH, payload)
    append_job_log(f"[DONE] album art scan missing={payload['missing_album_art_count']} skipped_mixed={payload['skipped_mixed_album_art_count']}")
    return payload


def collect_library_mtime_signature(music_root: Path, extensions: set[str], skip_dirs: List[str]) -> float:
    """轻量曲库签名：所有音频文件 mtime+size 的加权和，文件增删改都会让签名变化"""
    signature = 0.0
    for current_root, dirnames, filenames in os.walk(music_root):
        dirnames[:] = [d for d in dirnames if d not in skip_dirs]
        current = Path(current_root)
        for name in filenames:
            if (current / name).suffix.lower() not in extensions:
                continue
            try:
                stat = (current / name).stat()
            except OSError:
                continue
            signature += stat.st_mtime_ns + stat.st_size * 1_000_000
    return signature


def get_album_art_scan_freshness(music_root: Path, extensions: set[str], skip_dirs: List[str]) -> dict:
    """对比专辑图扫描缓存时间与曲库当前签名，判断缓存是否已过期
    （曲库在扫描后新增/修改过文件）。同时给出实时歌曲总数。
    """
    cache = load_scan_cache(ALBUM_ART_SCAN_CACHE_PATH)
    updated_at = str(cache.get("updated_at") or "").strip()
    if not updated_at:
        return {"stale": True, "reason": "no-cache", "updated_at": ""}
    try:
        updated = datetime.strptime(updated_at, "%Y-%m-%d %H:%M:%S")
    except Exception:
        return {"stale": True, "reason": "bad-timestamp", "updated_at": updated_at}
    signature_now = collect_library_mtime_signature(music_root, extensions, skip_dirs)
    cached_signature = cache.get("library_signature")
    if cached_signature is None:
        # 旧缓存没有签名：用缓存写入时间与曲库最新 mtime 对比，任一音频文件比缓存新即过期
        try:
            latest_mtime = 0.0
            for current_root, dirnames, filenames in os.walk(music_root):
                dirnames[:] = [d for d in dirnames if d not in skip_dirs]
                current = Path(current_root)
                for name in filenames:
                    if (current / name).suffix.lower() not in extensions:
                        continue
                    try:
                        latest_mtime = max(latest_mtime, (current / name).stat().st_mtime)
                    except OSError:
                        continue
            if latest_mtime > updated.timestamp() + 5:
                return {"stale": True, "reason": "library-changed", "updated_at": updated_at}
            return {"stale": False, "reason": "ok", "updated_at": updated_at}
        except Exception:
            return {"stale": False, "reason": "unknown", "updated_at": updated_at}
    try:
        stale = abs(float(cached_signature) - signature_now) > 0.5
    except Exception:
        stale = False
    return {"stale": stale, "reason": "library-changed" if stale else "ok", "updated_at": updated_at}


def build_library_state(scan_live: bool = False, lyrics_scan_only: bool = False) -> dict:
    config = get_config()
    music_root = resolve_music_root(config)
    cache_dir = resolve_cache_dir(config)
    report = get_report()
    report_artists = report.get("artists", {}) or {}
    resolver = ArtistImageResolver(config=config, cache_dir=cache_dir)
    extensions = set(s.lower() for s in config.get("audio_extensions", []))
    skip_dirs = list(config.get("skip_dirs", []))

    if not scan_live:
        artist_rows = []
        success_folders = []
        missing_folders = []
        failed_folders = []
        album_rows = []
        success_artist_count = 0
        failed_artist_count = 0

        for artist, report_item in sorted(report_artists.items()):
            folders = report_item.get("folders", []) or []
            cache_file = resolver._find_cached(artist, sha1_text(artist))
            cache_preview = str(cache_file) if cache_file else None
            preview = cache_preview
            folder_rows = []

            for folder_path in folders:
                existing_image = None
                for ext in IMAGE_EXTENSIONS:
                    candidate = Path(folder_path) / f"artist{ext}"
                    if candidate.exists():
                        existing_image = candidate
                        break
                status = "success" if existing_image else ("failed" if report_item.get("ok") is False else "missing")
                row = {
                    "path": str(folder_path),
                    "source_file": "",
                    "has_artist_image": bool(existing_image),
                    "existing_image": str(existing_image) if existing_image else None,
                    "status": status,
                }
                if existing_image and not preview:
                    preview = str(existing_image)
                if status == "success":
                    success_folders.append({"artist": artist, **row})
                elif status == "failed":
                    failed_folders.append({"artist": artist, **row, "error": report_item.get("error", "")})
                else:
                    missing_folders.append({"artist": artist, **row})
                folder_rows.append(row)
                album_rows.append({
                    "artist": artist,
                    "path": str(folder_path),
                    "source_file": "",
                    "status": status,
                    "mode": "report-snapshot",
                    "has_artist_image": bool(existing_image),
                })

            exported_files = [str(f) for f in (report_item.get("navidrome_exported") or []) if f]
            status = "success" if (any(r["has_artist_image"] for r in folder_rows) or exported_files) else ("failed" if report_item.get("ok") is False else "missing")
            if status == "success":
                success_artist_count += 1
            elif status == "failed":
                failed_artist_count += 1
            artist_rows.append({
                "artist": artist,
                "status": status,
                "folder_count": len(folders),
                "folders": folder_rows,
                "report": report_item,
                "preview": preview,
                "cache_preview": cache_preview,
            })

        file_stats = collect_library_file_stats(music_root, extensions, skip_dirs)
        preview_rows = collect_library_preview_rows(music_root, extensions, skip_dirs, limit=120)
        lyric_scan = load_scan_cache(LYRICS_SCAN_CACHE_PATH)
        if not lyric_scan:
            lyric_scan = run_lyrics_scan_job()
        album_art_scan = load_scan_cache(ALBUM_ART_SCAN_CACHE_PATH)
        music_tag_cover_plan = collect_music_tag_web_cover_candidates(limit=200)
        lyric_scan_mode = True

        stats = {
            "artists": report.get("stats", {}).get("artists", len(report_artists)),
            "songs": file_stats.get("songs", 0),
            "album_dirs": file_stats.get("album_dirs", len(album_rows)),
            "missing_lyrics": lyric_scan.get("missing_lyrics_count", 0),
            "lyrics_with_count": max(file_stats.get("songs", 0) - lyric_scan.get("missing_lyrics_count", 0), 0),
            "embedded_album_art_songs": album_art_scan.get("embedded_album_art_song_count", 0),
            "no_embedded_album_art_songs": album_art_scan.get("no_embedded_album_art_song_count", 0),
            "music_tag_cover_candidates": music_tag_cover_plan.get("count", 0),
            "success_artists": success_artist_count,
            "failed_artists": failed_artist_count,
            "missing_artists": max(len(report_artists) - success_artist_count - failed_artist_count, 0),
            "last_run_success_artists": report.get("stats", {}).get("resolved", 0),
            "report_written": report.get("stats", {}).get("written", 0),
            "report_failed_artists": report.get("stats", {}).get("failed", 0),
            "report_skipped_existing": report.get("stats", {}).get("skipped_existing", 0),
            "folder_modes": {"report-snapshot": len(album_rows)},
        }

        roadmap = [
            {
                "title": "歌词刮削",
                "status": "coming-soon",
                "description": "后续这里会加扫描歌曲缺失歌词、批量刮削歌词、查看失败项。",
            },
            {
                "title": "专辑图片刮削",
                "status": "coming-soon",
                "description": "后续这里会加扫描专辑封面缺失情况，并支持批量补齐专辑图片。",
            },
        ]

        future_actions = [
            {
                "title": "扫描歌词刮削失败",
                "status": "ready",
                "description": f"最近一次后台扫描结果显示有 {lyric_scan.get('missing_lyrics_count', 0)} 首自动刮削失败、待手动处理歌曲。",
                "action_url": "/?page=music-library&view=lyrics#missing-lyrics",
                "action_label": "查看刮削失败结果",
            },
            {
                "title": "扫描缺失专辑图片",
                "status": "ready",
                "description": f"最近一次后台扫描结果显示有 {album_art_scan.get('embedded_album_art_song_count', 0)} 首歌自带内嵌封面，另有 {album_art_scan.get('no_embedded_album_art_song_count', 0)} 首歌没有内嵌封面。",
                "action_url": "/?page=music-library&view=album-art",
                "action_label": "查看专辑图结果",
            },
            {
                "title": "复用 Music Tag Web 专辑图",
                "status": "ready",
                "description": f"已找到 {music_tag_cover_plan.get('count', 0)} 条可复用专辑图映射，可继续写回专辑目录 cover.jpg。",
                "action_url": "/?page=music-library#music-tag-cover-plan",
                "action_label": "查看复用计划",
            },
            {
                "title": "媒体资料完整度检查",
                "status": "planning",
                "description": "后续整合歌手头像、歌词、专辑图、失败重试，做成一键巡检。",
            },
        ]

        return {
            "config_path": str(CONFIG_PATH),
            "report_path": str(REPORT_PATH),
            "music_root": str(music_root),
            "cache_dir": str(cache_dir),
            "stats": stats,
            "artists": artist_rows,
            "success_folders": success_folders,
            "missing_folders": missing_folders,
            "failed_folders": failed_folders,
            "report": report,
            "job": dict(job_state),
            "library_preview": artist_rows[:12],
            "roadmap": roadmap,
            "future_actions": future_actions,
            "song_rows": preview_rows.get("song_rows", []),
            "album_rows": album_rows[:120] or preview_rows.get("album_rows", []),
            "missing_lyrics_rows": lyric_scan.get("missing_lyrics_rows", []),
            "missing_album_art_rows": album_art_scan.get("missing_album_art_rows", []),
            "skipped_mixed_album_art_rows": album_art_scan.get("skipped_mixed_album_art_rows", []),
            "missing_album_art_song_rows": album_art_scan.get("missing_album_art_song_rows", []),
            "mtw_album_art_song_rows": album_art_scan.get("mtw_album_art_song_rows", []),
            "no_embedded_album_art_song_rows": album_art_scan.get("no_embedded_album_art_song_rows", []),
            "music_tag_cover_plan_rows": music_tag_cover_plan.get("rows", []),
            "music_tag_cover_plan_source": music_tag_cover_plan.get("source", ""),
            "lyrics_scan_mode": lyric_scan_mode,
            "lyrics_scan_updated_at": lyric_scan.get("updated_at", ""),
            "album_art_scan_updated_at": album_art_scan.get("updated_at", ""),
            "data_mode": "report",
        }

    artist_aliases = build_artist_alias_map(config)
    album_folders: List[AlbumFolder] = collect_album_folders(music_root, extensions, skip_dirs, alias_map=artist_aliases)

    grouped: Dict[str, List[AlbumFolder]] = {}
    for item in album_folders:
        grouped.setdefault(item.artist, []).append(item)

    artist_rows = []
    pending_artist_rows = []
    success_folders = []
    missing_folders = []
    failed_folders = []
    success_artist_count = 0
    failed_artist_count = 0

    source_file_paths = []
    folder_modes = Counter()
    song_rows = []
    album_rows = []

    for artist, folders in sorted(grouped.items()):
        report_item = report_artists.get(artist, {})
        cache_file = resolver._find_cached(artist, sha1_text(artist))
        cache_preview = str(cache_file) if cache_file else None
        preview = None
        folder_rows = []
        has_any_image = False
        for folder in folders:
            source_file_paths.append(str(folder.source_file))
            folder_modes[folder.mode or "unknown"] += 1
            existing_image = None
            for ext in IMAGE_EXTENSIONS:
                candidate = folder.path / f"artist{ext}"
                if candidate.exists():
                    existing_image = candidate
                    break
            row = {
                "path": str(folder.path),
                "source_file": str(folder.source_file),
                "has_artist_image": bool(existing_image),
                "existing_image": str(existing_image) if existing_image else None,
                "status": "success" if existing_image else ("failed" if report_item.get("ok") is False else "missing"),
            }
            song_rows.append({
                "artist": artist,
                "source_file": str(folder.source_file),
                "folder_path": str(folder.path),
                "status": row["status"],
                "has_artist_image": row["has_artist_image"],
            })
            album_rows.append({
                "artist": artist,
                "path": str(folder.path),
                "source_file": str(folder.source_file),
                "status": row["status"],
                "mode": folder.mode,
                "has_artist_image": row["has_artist_image"],
            })
            if existing_image and not preview:
                preview = str(existing_image)
            if existing_image:
                has_any_image = True
                success_folders.append({"artist": artist, **row})
            elif report_item.get("ok") is False:
                failed_folders.append({"artist": artist, **row, "error": report_item.get("error", "")})
            else:
                missing_folders.append({"artist": artist, **row})
            folder_rows.append(row)

        if not preview and cache_preview:
            preview = cache_preview

        status = "success" if has_any_image else ("failed" if report_item.get("ok") is False else "missing")
        if status == "success":
            success_artist_count += 1
        elif status == "failed":
            failed_artist_count += 1
        artist_row = {
            "artist": artist,
            "status": status,
            "folder_count": len(folders),
            "folders": folder_rows,
            "report": report_item,
            "preview": preview,
            "cache_preview": cache_preview,
        }
        artist_rows.append(artist_row)
        if artist not in report_artists:
            pending_artist_rows.append(artist_row)

    unique_song_files = sorted(set(source_file_paths))
    unique_album_dirs = sorted({row["path"] for row in album_rows})
    lyric_scan = load_scan_cache(LYRICS_SCAN_CACHE_PATH)
    album_art_scan = load_scan_cache(ALBUM_ART_SCAN_CACHE_PATH)
    music_tag_cover_plan = collect_music_tag_web_cover_candidates(limit=200)
    lyric_scan_mode = True

    stats = {
        "artists": len(grouped),
        "songs": len(unique_song_files),
        "album_dirs": len(unique_album_dirs),
        "missing_lyrics": lyric_scan.get("missing_lyrics_count", 0),
        "embedded_album_art_songs": album_art_scan.get("embedded_album_art_song_count", 0),
        "no_embedded_album_art_songs": album_art_scan.get("no_embedded_album_art_song_count", 0),
        "music_tag_cover_candidates": music_tag_cover_plan.get("count", 0),
        "success_artists": success_artist_count,
        "failed_artists": failed_artist_count,
        "missing_artists": max(len(grouped) - success_artist_count - failed_artist_count, 0),
        "last_run_success_artists": report.get("stats", {}).get("resolved", 0),
        "report_written": report.get("stats", {}).get("written", 0),
        "report_failed_artists": report.get("stats", {}).get("failed", 0),
        "report_skipped_existing": report.get("stats", {}).get("skipped_existing", 0),
        "folder_modes": dict(folder_modes),
    }

    roadmap = [
        {
            "title": "歌词刮削",
            "status": "coming-soon",
            "description": "后续这里会加扫描歌曲缺失歌词、批量刮削歌词、查看失败项。",
        },
        {
            "title": "专辑图片刮削",
            "status": "coming-soon",
            "description": "后续这里会加扫描专辑封面缺失情况，并支持批量补齐专辑图片。",
        },
    ]

    future_actions = [
        {
            "title": "扫描歌词刮削失败",
            "status": "ready",
            "description": f"最近一次后台扫描结果显示有 {lyric_scan.get('missing_lyrics_count', 0)} 首自动刮削失败、待手动处理歌曲。",
            "action_url": "/?page=music-library&view=lyrics#missing-lyrics",
            "action_label": "查看刮削失败结果",
        },
        {
            "title": "扫描缺失专辑图片",
            "status": "ready",
            "description": f"最近一次后台扫描结果显示有 {album_art_scan.get('embedded_album_art_song_count', 0)} 首歌自带内嵌封面，另有 {album_art_scan.get('no_embedded_album_art_song_count', 0)} 首歌没有内嵌封面。",
            "action_url": "/?page=music-library&view=album-art",
            "action_label": "查看专辑图结果",
        },
        {
            "title": "复用 Music Tag Web 专辑图",
            "status": "ready",
            "description": f"已找到 {music_tag_cover_plan.get('count', 0)} 条可复用专辑图映射，可继续写回专辑目录 cover.jpg。",
            "action_url": "/?page=music-library&scan=1#music-tag-cover-plan",
            "action_label": "查看复用计划",
        },
        {
            "title": "媒体资料完整度检查",
            "status": "planning",
            "description": "后续整合歌手头像、歌词、专辑图、失败重试，做成一键巡检。",
        },
    ]

    return {
        "config_path": str(CONFIG_PATH),
        "report_path": str(REPORT_PATH),
        "music_root": str(music_root),
        "cache_dir": str(cache_dir),
        "stats": stats,
        "artists": artist_rows,
        "pending_artist_rows": pending_artist_rows,
        "success_folders": success_folders,
        "missing_folders": missing_folders,
        "failed_folders": failed_folders,
        "report": report,
        "job": dict(job_state),
        "library_preview": artist_rows[:12],
        "roadmap": roadmap,
        "future_actions": future_actions,
        "song_rows": song_rows[:120],
        "album_rows": album_rows[:120],
        "missing_lyrics_rows": lyric_scan.get("missing_lyrics_rows", []),
        "missing_album_art_rows": album_art_scan.get("missing_album_art_rows", []),
        "skipped_mixed_album_art_rows": album_art_scan.get("skipped_mixed_album_art_rows", []),
        "missing_album_art_song_rows": album_art_scan.get("missing_album_art_song_rows", []),
        "mtw_album_art_song_rows": album_art_scan.get("mtw_album_art_song_rows", []),
        "no_embedded_album_art_song_rows": album_art_scan.get("no_embedded_album_art_song_rows", []),
        "music_tag_cover_plan_rows": music_tag_cover_plan.get("rows", []),
        "music_tag_cover_plan_source": music_tag_cover_plan.get("source", ""),
        "lyrics_scan_mode": lyric_scan_mode,
        "lyrics_scan_updated_at": lyric_scan.get("updated_at", ""),
        "album_art_scan_updated_at": album_art_scan.get("updated_at", ""),
        "data_mode": "report",
    }


def allowed_file(path: Path, roots: List[Path]) -> bool:
    try:
        resolved = path.resolve()
    except Exception:
        return False
    for root in roots:
        try:
            resolved.relative_to(root.resolve())
            return True
        except Exception:
            continue
    return False


def append_job_log(line: str, state=None):
    log_list = (state or job_state)["log"]
    log_list.append(line.rstrip())
    if len(log_list) > 500:
        (state or job_state)["log"] = log_list[-500:]


def save_scan_cache(path: Path, payload: dict) -> None:
    write_json_file(path, payload)


def load_artist_scan_count_cache() -> dict:
    data = load_json_file(ARTIST_SCAN_COUNT_CACHE_PATH, default={})
    return data if isinstance(data, dict) else {}


def get_artist_scan_cache_age_seconds(data: Optional[dict]) -> Optional[int]:
    if not isinstance(data, dict):
        return None
    updated_at = data.get("updated_at")
    if not updated_at:
        return None
    try:
        dt = datetime.strptime(updated_at, "%Y-%m-%d %H:%M:%S")
        return max(int(time.time() - dt.timestamp()), 0)
    except Exception:
        return None


def is_artist_scan_cache_stale(data: Optional[dict]) -> bool:
    age = get_artist_scan_cache_age_seconds(data)
    if age is None:
        return True
    return age >= ARTIST_SCAN_COUNT_CACHE_MAX_AGE_SECONDS


def run_artist_scan_count_job() -> dict:
    append_job_log("[INFO] starting artist scan count job")
    result = build_scan_count_state()
    payload = dict(result)
    payload["updated_at"] = datetime.now().strftime("%Y-%m-%d %H:%M:%S")
    save_scan_cache(ARTIST_SCAN_COUNT_CACHE_PATH, payload)
    stats = payload.get("stats", {}) or {}
    append_job_log(
        f"[DONE] artists={stats.get('artists', 0)} success={stats.get('success_artists', 0)} failed={stats.get('failed_artists', 0)}"
    )
    return payload


def ensure_home_bootstrap_started() -> bool:
    if home_bootstrap_state.get("running"):
        return False
    if home_bootstrap_state.get("done"):
        # 进程生命周期内只跑一次：避免用户每次刷新首页都重启整套扫描、长期占用任务锁
        return False
    home_bootstrap_state.update({
        "running": True,
        "stage": "scrape",
        "started_at": int(time.time()),
        "finished_at": None,
        "done": False,
        "error": "",
    })

    def worker():
        try:
            deadline = time.time() + 900
            launched_scrape = False
            launched_lyrics = False
            launched_album_art = False
            while time.time() < deadline:
                # scrape 走写入槽 job_state；lyrics-scan/album-art-scan 走扫描槽 scan_state
                if not launched_scrape:
                    if not job_state.get("running") and run_job("scrape"):
                        launched_scrape = True
                        home_bootstrap_state["stage"] = "scrape"
                elif launched_scrape and not launched_lyrics:
                    if not job_state.get("running") and (job_state.get("mode") in {None, "scrape"}):
                        if run_job("lyrics-scan"):
                            launched_lyrics = True
                            home_bootstrap_state["stage"] = "lyrics-scan"
                elif launched_lyrics and not launched_album_art:
                    if not job_state.get("running") and not scan_state.get("running"):
                        if run_job("album-art-scan"):
                            launched_album_art = True
                            home_bootstrap_state["stage"] = "album-art-scan"
                elif launched_album_art:
                    if not job_state.get("running") and not scan_state.get("running"):
                        home_bootstrap_state["done"] = True
                        break
                time.sleep(0.5)
        except Exception as exc:
            home_bootstrap_state["error"] = str(exc)
        finally:
            home_bootstrap_state["running"] = False
            home_bootstrap_state["finished_at"] = int(time.time())

    threading.Thread(target=worker, daemon=True).start()
    return True


def run_job(mode: str, overwrite: bool = False, target: Optional[dict] = None, allow_queue: bool = False):
    """启动任务。轻量扫描类（SCAN_LIGHT_MODES）跑 scan_state 槽，与写入类（job_state 槽）并行；同类仍互斥+排队。"""
    is_scan_light = mode in SCAN_LIGHT_MODES
    state = scan_state if is_scan_light else job_state
    lock = scan_lock if is_scan_light else job_lock
    queue = scan_queue if is_scan_light else job_queue
    qlock = job_queue_lock if is_scan_light else scan_queue_lock
    with lock:
        if state["running"]:
            if not allow_queue:
                return False
            # 排队：FIFO，最多 JOB_QUEUE_MAX 条，同模式同目标去重
            with qlock:
                for item in queue:
                    if item["mode"] == mode and item.get("overwrite") == overwrite and item.get("target") == target:
                        return "queued"
                if len(queue) >= JOB_QUEUE_MAX:
                    return "full"
                queue.append({"mode": mode, "overwrite": overwrite, "target": target, "queued_at": int(time.time())})
            return "queued"
        auto_configure = mode in {"write", "scrape"}
        state.update({
            "running": True,
            "mode": mode,
            "started_at": int(time.time()),
            "finished_at": None,
            "returncode": None,
            "log": [],
            "command": None,
            "auto_configure": auto_configure,
            "target": target,
        })

    def worker():
        try:
            if mode == "artist-scan-count":
                state["command"] = ["artist-scan-count"]
                result = run_artist_scan_count_job()
                state["returncode"] = 0 if result.get("ok") else 1
                return

            if mode == "lyrics-scan":
                state["command"] = ["lyrics-scan"]
                result = run_lyrics_scan_job()
                state["returncode"] = 0 if result.get("ok") else 1
                return

            if mode == "album-art-scan":
                state["command"] = ["album-art-scan"]
                result = run_album_art_scan_job()
                state["returncode"] = 0 if result.get("ok") else 1
                return

            if mode in {"album-art-write", "album-art-write-overwrite"}:
                state["command"] = ["music-tag-web-cover-write", f"overwrite={overwrite}"]
                append_job_log("[INFO] starting album art write job from Music Tag Web attachments", state)
                result = write_music_tag_web_album_art(overwrite=overwrite)
                state["returncode"] = 0 if result.get("ok") else 1
                return

            if mode in {"lyrics-online-write", "lyrics-online-write-overwrite"}:
                state["command"] = ["online-lyrics-write", f"overwrite={overwrite}"]
                append_job_log("[INFO] starting online lyric scrape job", state)
                only_audio_path = (target or {}).get("audio_path") if target else None
                search_keyword = (target or {}).get("search_keyword") if target else None
                result = write_online_lyrics(overwrite=overwrite, only_audio_path=only_audio_path, search_keyword=search_keyword)
                if isinstance(result, dict):
                    for key, value in result.items():
                        if key not in {"ok", "log"}:
                            state[key] = value
                state["returncode"] = 0 if result.get("ok") else 1
                return

            if mode in {"album-art-online-write", "album-art-online-write-overwrite"}:
                state["command"] = ["online-album-art-write", f"overwrite={overwrite}"]
                append_job_log("[INFO] starting online album art scrape job", state)
                only_audio_path = (target or {}).get("audio_path") if target else None
                only_folder_path = (target or {}).get("folder_path") if target else None
                result = write_online_album_art(overwrite=overwrite, only_audio_path=only_audio_path, only_folder_path=only_folder_path)
                state["returncode"] = 0 if result.get("ok") else 1
                return

            if mode in {"song-cover-online-write", "song-cover-online-write-overwrite"}:
                state["command"] = ["online-song-cover-write", f"overwrite={overwrite}"]
                append_job_log("[INFO] starting online embedded cover scrape job", state)
                only_audio_path = (target or {}).get("audio_path") if target else None
                result = write_online_song_cover(overwrite=overwrite, only_audio_path=only_audio_path)
                if isinstance(result, dict):
                    for key, value in result.items():
                        if key not in {"ok", "log"}:
                            state[key] = value
                state["returncode"] = 0 if result.get("ok") else 1
                return

            actual_mode = "write" if mode in {"scrape", "artist-online-write"} else mode
            args = [sys.executable, str(APP_DIR / "scrape_artist_images.py"), "--config", str(CONFIG_PATH), "--report", str(REPORT_PATH)]
            only_artist = (target or {}).get("artist") if target else None
            if actual_mode == "dry-run":
                args.append("--dry-run")
            if overwrite:
                args.append("--overwrite")
            if only_artist:
                args.extend(["--artist", str(only_artist)])
            state["command"] = args
            if auto_configure:
                append_job_log("[INFO] auto-configure: enabled (successful scrape will export to configured Navidrome artist image folder)", state)
            proc = subprocess.Popen(args, stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True, bufsize=1)
            assert proc.stdout is not None
            for line in proc.stdout:
                append_job_log(line, state)
            proc.wait()
            state["returncode"] = proc.returncode
            if proc.returncode == 0 and auto_configure:
                export_dir = resolve_export_dir(get_config())
                if export_dir:
                    append_job_log(f"[INFO] auto-configure complete: Navidrome export dir updated -> {export_dir}", state)
                else:
                    append_job_log("[WARN] auto-configure skipped: navidrome_export_dir is not configured", state)
        except Exception as exc:
            append_job_log(f"[ERROR] {exc}", state)
            state["returncode"] = 1
        finally:
            state["running"] = False
            state["finished_at"] = int(time.time())
            # 队列有等待任务则自动接续执行（FIFO，仅同类槽）
            nxt = None
            with qlock:
                if queue:
                    nxt = queue.pop(0)
            if nxt is not None:
                def queued_runner(item):
                    try:
                        time.sleep(0.5)  # 给状态查询留个间隙
                        append_job_log(f"[INFO] queued job starting: {item['mode']}", state)
                        run_job(mode=item["mode"], overwrite=item.get("overwrite", False), target=item.get("target"))
                    except Exception as exc:
                        append_job_log(f"[ERROR] queued job failed to start: {exc}", state)
                threading.Thread(target=queued_runner, args=(nxt,), daemon=True).start()

    threading.Thread(target=worker, daemon=True).start()
    return True


def merge_scan_stats_into_report_state(data: dict, scan_stats: Optional[dict]) -> dict:
    if not scan_stats:
        return data
    merged = dict(data)
    merged_stats = dict(merged.get("stats", {}))
    merged_stats.update({
        "artists": scan_stats.get("artists", merged_stats.get("artists", 0)),
        "success_artists": scan_stats.get("success_artists", merged_stats.get("success_artists", 0)),
        "failed_artists": scan_stats.get("failed_artists", merged_stats.get("failed_artists", 0)),
        "last_run_success_artists": scan_stats.get("last_run_success_artists", merged_stats.get("last_run_success_artists", 0)),
    })
    merged["stats"] = merged_stats
    return merged


@app.route("/")
def index():
    page = request.args.get("page", "music-library")
    if page not in {"artist-images", "music-library", "settings"}:
        page = "artist-images"

    current_filter = request.args.get("filter", "all")
    scan = request.args.get("scan")
    scan_error = request.args.get("scan_error", "")

    if page == "settings":
        config = get_config()
        music_root = resolve_music_root(config)
        extensions = set(s.lower() for s in config.get("audio_extensions", []))
        skip_dirs = list(config.get("skip_dirs", []))
        songs = collect_song_detail_rows(music_root, extensions, skip_dirs, limit=300)
        selected_path = str(request.args.get("selected") or request.args.get("path") or "").strip()
        selected_song = songs[0] if songs else None
        if selected_path and songs:
            selected_path_resolved = str(Path(selected_path).resolve())
            for song in songs:
                song_source = str(song.get("source_file") or "").strip()
                song_id = str(song.get("id") or "").strip()
                if song_id == selected_path_resolved or str(Path(song_source).resolve()) == selected_path_resolved:
                    selected_song = song
                    break
        resolved_paths = {
            "config_path": str(CONFIG_PATH),
            "music_root": str(resolve_music_root(config)),
            "cache_dir": str(resolve_cache_dir(config)),
            "navidrome_export_dir": str(resolve_export_dir(config)) if resolve_export_dir(config) else "",
        }
        return render_template(
            "index.html",
            page=page,
            data={"config": config, "resolved_paths": resolved_paths, "songs": songs, "selected_song": selected_song},
            current_filter=current_filter,
            asset_version=ASSET_VERSION,
            page_updated_at=PAGE_UPDATED_AT,
            scan_error=scan_error,
            scan_mode=False,
            lyrics_scan_mode=False,
            album_art_scan_mode=False,
            auto_lyrics_scan_wait=False,
            auto_home_bootstrap_wait=False,
            auto_artist_scrape_wait=False,
        )

    if page == "music-library":
        live_scan = False
        view = request.args.get("view", "home")
        lyrics_scan = view == "lyrics"
        album_art_scan = view == "album-art"
        music_search_view = view == "music-search"
        fix_tags_view = view == "fix-tags"
        deep_media_scan = False
        auto_home_bootstrap_wait = False
        album_art_scan_auto_triggered = False
        home_bootstrap_done = request.args.get("home_bootstrap_done") == "1"
        if not lyrics_scan and not album_art_scan and not music_search_view and not fix_tags_view and not home_bootstrap_done:
            auto_home_bootstrap_wait = bool(ensure_home_bootstrap_started() or home_bootstrap_state.get("running") or home_bootstrap_state.get("done"))
        if album_art_scan:
            # 缓存过期（扫描后曲库有变动）且当前没有扫描在跑：自动补一次扫描，页面提示已自动触发
            try:
                config_auto = get_config()
                freshness = get_album_art_scan_freshness(
                    resolve_music_root(config_auto),
                    set(s.lower() for s in config_auto.get("audio_extensions", [])),
                    list(config_auto.get("skip_dirs", [])),
                )
            except Exception:
                freshness = {"stale": False, "reason": "unknown", "updated_at": ""}
            album_art_scan_freshness = freshness
            if freshness.get("stale") and not scan_state.get("running"):
                if run_job("album-art-scan"):
                    album_art_scan_auto_triggered = True
        else:
            album_art_scan_freshness = None
        try:
            data = build_library_state(scan_live=live_scan, lyrics_scan_only=deep_media_scan)
        except Exception as exc:
            scan_error = str(exc)
            data = build_library_state(scan_live=False, lyrics_scan_only=False)
        return render_template(
            "index.html",
            page=page,
            data=data,
            current_filter=current_filter,
            asset_version=ASSET_VERSION,
            page_updated_at=PAGE_UPDATED_AT,
            scan_error=scan_error,
            scan_mode=live_scan,
            lyrics_scan_mode=lyrics_scan,
            album_art_scan_mode=album_art_scan,
            album_art_scan_freshness=album_art_scan_freshness,
            album_art_scan_auto_triggered=album_art_scan_auto_triggered,
            auto_lyrics_scan_wait=False,
            auto_home_bootstrap_wait=auto_home_bootstrap_wait,
        )

    # 构建报告数据
    data = build_report_state()

    # 自动触发扫描计数任务（如果缓存过期且任务未运行）
    scan_cache = load_artist_scan_count_cache()
    cache_stale = is_artist_scan_cache_stale(scan_cache)
    data["artist_scan_count_updated_at"] = scan_cache.get("updated_at", "") if scan_cache else ""
    data["artist_scan_count_cache_stale"] = cache_stale
    if cache_stale and not job_state["running"]:
        # 启动后台线程执行扫描任务
        import threading
        def run_scan_bg():
            try:
                result = run_artist_scan_count_job()
                job_state["last_scan_count_result"] = result
                job_state["last_scan_count_at"] = datetime.now().strftime("%Y-%m-%d %H:%M:%S")
            except Exception as e:
                job_state["last_scan_count_error"] = str(e)
        threading.Thread(target=run_scan_bg, daemon=True).start()

    if scan_cache:
        data = merge_scan_stats_into_report_state(data, scan_cache.get("stats", {}))
    stats = data.get("stats", {})
    raw_report_artists = data.get("artists", {}) or {}
    report_artists = raw_report_artists if isinstance(raw_report_artists, dict) else {}
    resolved_names = {
        artist
        for artist, report_item in report_artists.items()
        if isinstance(report_item, dict) and (report_item.get("ok") is True or report_item.get("navidrome_exported"))
    }
    failed_names = [
        artist
        for artist, report_item in report_artists.items()
        if isinstance(report_item, dict) and report_item.get("ok") is False
    ]
    cached_pending_names = scan_cache.get("pending_artist_names", []) if scan_cache else []
    pending_artist_names = []
    seen_pending_names = set()
    for name in [*cached_pending_names, *failed_names]:
        if name in resolved_names or name in seen_pending_names:
            continue
        seen_pending_names.add(name)
        pending_artist_names.append(name)
    pending_artist_names.sort()
    total_artists = int(stats.get("artists") or 0)
    success_artists = int(stats.get("success_artists") or 0)
    failed_artists = int(stats.get("failed_artists") or 0)
    pending_from_stats = max(total_artists - success_artists - failed_artists, 0)
    data["pending_artists"] = len(pending_artist_names) if pending_artist_names else int(stats.get("pending_artists") or pending_from_stats)
    data["pending_artist_names"] = pending_artist_names
    pending_artist_rows = []
    if data["pending_artist_names"]:
        pending_artist_rows = [
            {"artist": name, "folder_count": None, "from_failed": name in failed_names}
            for name in data["pending_artist_names"]
        ]
    elif failed_names:
        pending_artist_rows = [
            {"artist": name, "folder_count": None, "from_failed": True}
            for name in failed_names
        ]
        data["pending_artist_names"] = failed_names
        data["pending_artists"] = len(failed_names)
    elif int(stats.get("failed_artists") or 0) > 0:
        raw_report = get_report()
        raw_failed_names = []
        raw_artists = raw_report.get("artists") or {}
        if isinstance(raw_artists, dict):
            raw_failed_names = [
                name for name, item in raw_artists.items()
                if isinstance(item, dict) and item.get("ok") is False
            ]
        if raw_failed_names:
            raw_failed_names = sorted(dict.fromkeys(raw_failed_names))
            pending_artist_rows = [
                {"artist": name, "folder_count": None, "from_failed": True}
                for name in raw_failed_names
            ]
            data["pending_artist_names"] = raw_failed_names
            data["pending_artists"] = len(raw_failed_names)
    data["pending_artist_rows"] = pending_artist_rows
    return render_template(
        "index.html",
        page=page,
        data=data,
        current_filter=current_filter,
        asset_version=ASSET_VERSION,
        page_updated_at=PAGE_UPDATED_AT,
        scan_error=scan_error,
        scan_mode=(scan == "1"),
        lyrics_scan_mode=False,
        album_art_scan_mode=False,
        auto_lyrics_scan_wait=False,
        auto_home_bootstrap_wait=False,
        auto_artist_scrape_wait=False,
    )


def build_scan_count_state() -> dict:
    config = get_config()
    music_root = resolve_music_root(config)
    extensions = set(s.lower() for s in config.get("audio_extensions", []))
    skip_dirs = list(config.get("skip_dirs", []))
    artist_aliases = build_artist_alias_map(config)
    album_folders: List[AlbumFolder] = collect_album_folders(music_root, extensions, skip_dirs, alias_map=artist_aliases, config=config)
    report = get_report()
    raw_report_artists = report.get("artists", {}) or {}
    report_artists = raw_report_artists if isinstance(raw_report_artists, dict) else {}

    grouped: Dict[str, List[AlbumFolder]] = {}
    for item in album_folders:
        grouped.setdefault(item.artist, []).append(item)

    success_artist_count = 0
    failed_artist_count = 0
    pending_artist_names: List[str] = []
    for artist, folders in grouped.items():
        report_item = report_artists.get(artist, {})
        exported_files = report_item.get("navidrome_exported", []) or []
        has_any_image = False
        for folder in folders:
            for ext in IMAGE_EXTENSIONS:
                candidate = folder.path / f"artist{ext}"
                if candidate.exists():
                    has_any_image = True
                    break
            if has_any_image:
                break
        status = "success" if (has_any_image or exported_files) else ("failed" if report_item.get("ok") is False else "missing")
        if status == "success":
            success_artist_count += 1
        elif status == "failed":
            failed_artist_count += 1
        else:
            pending_artist_names.append(artist)

    pending_artist_names.sort()
    return {
        "ok": True,
        "stats": {
            "artists": len(grouped),
            "success_artists": success_artist_count,
            "failed_artists": failed_artist_count,
            "pending_artists": len(pending_artist_names),
            "last_run_success_artists": report.get("stats", {}).get("resolved", 0),
        },
        "pending_artist_names": pending_artist_names,
    }


@app.route("/api/state")
def api_state():
    return jsonify(build_library_state())


@app.route("/api/config", methods=["GET", "POST"])
def api_config():
    config = get_config()
    if request.method == "GET":
        return jsonify({"ok": True, "config": config})
    
    # POST - 保存配置
    try:
        new_config = request.get_json()
        if not new_config or not isinstance(new_config, dict):
            return jsonify({"ok": False, "error": "invalid config format"}), 400
        
        # 验证必要字段
        if "music_root" not in new_config:
            return jsonify({"ok": False, "error": "music_root is required"}), 400
        
        # 备份原配置
        backup_path = CONFIG_PATH.parent / f"config.backup.{int(time.time())}.json"
        import shutil
        shutil.copy2(CONFIG_PATH, backup_path)
        
        # 保存新配置
        write_json_file(CONFIG_PATH, new_config)
        
        # 重新加载配置
        clear_audio_metadata_flags_cache()
        
        return jsonify({"ok": True, "message": "配置已保存", "backup": str(backup_path.name)})
    except Exception as e:
        return jsonify({"ok": False, "error": f"保存失败: {str(e)}"}), 500


def _recover_mojibake_path(raw_value: str) -> str:
    value = str(raw_value or "").strip()
    if not value:
        return ""
    decoded = unquote(value)
    if Path(decoded).exists():
        return decoded
    try:
        repaired = decoded.encode("latin-1").decode("utf-8")
        if Path(repaired).exists():
            return repaired
    except Exception:
        pass
    return decoded


@app.route("/api/song-cover", methods=["GET", "HEAD"])
def api_song_cover():
    audio_path_raw = str(request.args.get("path") or "").strip()
    if not audio_path_raw:
        abort(400)
    audio_path = Path(_recover_mojibake_path(audio_path_raw))
    if not audio_path.exists() or not audio_path.is_file():
        abort(404)

    folder = audio_path.parent
    for candidate in [
        folder / "cover.jpg",
        folder / "cover.png",
        folder / "folder.jpg",
        folder / "folder.png",
        folder / "Cover.jpg",
        folder / "Cover.png",
        folder / "Folder.jpg",
        folder / "Folder.png",
    ]:
        if candidate.exists() and candidate.is_file():
            return send_file(candidate)

    try:
        audio = MutagenFile(audio_path)
        if audio is not None:
            pictures = getattr(audio, "pictures", None)
            if pictures:
                pic = pictures[0]
                mime = getattr(pic, "mime", None) or "image/jpeg"
                response = Response(pic.data, mimetype=mime)
                response.headers["Content-Type"] = mime
                response.headers["Content-Disposition"] = 'inline; filename="cover.jpg"'
                response.headers["Cache-Control"] = "public, max-age=86400"
                response.headers["Content-Length"] = str(len(pic.data))
                return response
            tags = getattr(audio, "tags", None)
            if tags:
                for key in tags.keys():
                    upper = str(key).upper()
                    if "APIC" in upper:
                        value = tags.get(key)
                        data = getattr(value, "data", None)
                        if data:
                            mime = getattr(value, "mime", None) or "image/jpeg"
                            response = Response(data, mimetype=mime)
                            response.headers["Content-Type"] = mime
                            response.headers["Content-Disposition"] = 'inline; filename="cover.jpg"'
                            response.headers["Cache-Control"] = "public, max-age=86400"
                            response.headers["Content-Length"] = str(len(data))
                            return response
                    if "COVR" in upper:
                        value = tags.get(key)
                        if value:
                            blob = value[0]
                            data = bytes(blob)
                            response = Response(data, mimetype="image/jpeg")
                            response.headers["Content-Type"] = "image/jpeg"
                            response.headers["Content-Disposition"] = 'inline; filename="cover.jpg"'
                            response.headers["Cache-Control"] = "public, max-age=86400"
                            response.headers["Content-Length"] = str(len(data))
                            return response
    except Exception:
        pass

    if audio_path.suffix.lower() == ".mp3":
        try:
            tags = ID3(str(audio_path))
            for key in tags.keys():
                if not str(key).upper().startswith("APIC"):
                    continue
                value = tags.get(key)
                data = getattr(value, "data", None)
                if not data:
                    continue
                mime = getattr(value, "mime", None) or "image/jpeg"
                response = Response(data, mimetype=mime)
                response.headers["Content-Type"] = mime
                response.headers["Content-Disposition"] = 'inline; filename="cover.jpg"'
                response.headers["Cache-Control"] = "public, max-age=86400"
                response.headers["Content-Length"] = str(len(data))
                return response
        except Exception:
            pass
    abort(404)


def build_song_cover_candidates(audio_path: Path, max_candidates: int = 12) -> list[dict]:
    context = track_search_context(audio_path)
    title = str(context.get("title") or "").strip()
    artist = str(context.get("artist") or "").strip()
    filename_candidates = context.get("filename_candidates") or []

    search_terms: list[str] = []
    seen_terms: set[str] = set()

    def add_term(term: str):
        value = str(term or "").strip()
        if value and value not in seen_terms:
            seen_terms.add(value)
            search_terms.append(value)

    add_term(f"{artist} {title}")
    add_term(f"{title} {artist}")
    if title:
        add_term(title)
    for cand in filename_candidates:
        cand_artist = str(cand.get("artist") or "").strip()
        cand_title = str(cand.get("title") or "").strip()
        add_term(f"{cand_artist} {cand_title}")
        add_term(f"{cand_title} {cand_artist}")

    results: list[dict] = []
    seen_ids: set[str] = set()
    for term in search_terms[:6]:
        search_result = search_music_by_keyword(term, limit=12)
        for item in search_result.get("results") or []:
            item_id = str(item.get("id") or "").strip()
            if not item_id or item_id in seen_ids:
                continue
            item_title = str(item.get("title") or "").strip()
            item_artist = str(item.get("artist") or "").strip()
            if title and is_lyric_title_mismatch_guard(title, item_title):
                continue
            score = int(item.get("score") or 0)
            if title and item_title:
                if item_title.casefold() == title.casefold():
                    score += 40
                elif item_title.casefold() in title.casefold() or title.casefold() in item_title.casefold():
                    score += 18
            if artist and item_artist:
                item_artist_cf = item_artist.casefold()
                artist_cf = artist.casefold()
                if item_artist_cf == artist_cf:
                    score += 25
                elif item_artist_cf in artist_cf or artist_cf in item_artist_cf:
                    score += 12
            token = safe_candidate_token(audio_path, str(item.get("source") or "unknown"), item_id)
            payload = dict(item)
            payload["score"] = score
            payload["token"] = token
            payload["source_file"] = str(audio_path.resolve())
            results.append(payload)
            song_cover_candidate_store[token] = {
                "audio_path": str(audio_path.resolve()),
                "source": str(item.get("source") or "").strip(),
                "source_label": str(item.get("source_label") or item.get("source") or "未知来源").strip(),
                "title": item_title,
                "artist": item_artist,
                "album": str(item.get("album") or "").strip(),
                "cover_url": str(item.get("cover_url") or "").strip(),
                "external_url": str(item.get("external_url") or "").strip(),
            }
            seen_ids.add(item_id)
    results.sort(key=lambda item: (-int(item.get("score") or 0), str(item.get("source") or ""), str(item.get("title") or "")))
    return results[:max_candidates]


def write_selected_song_cover_candidate(audio_path_str: str, candidate_token: str, overwrite: bool = True) -> dict:
    audio_path = Path(audio_path_str).resolve()
    payload = song_cover_candidate_store.get(candidate_token)
    if not payload:
        return {"ok": False, "error": "candidate-not-found"}
    if str(audio_path) != str(payload.get("audio_path") or ""):
        return {"ok": False, "error": "candidate-audio-mismatch"}
    cover_url = str(payload.get("cover_url") or "").strip()
    if not cover_url:
        return {"ok": False, "error": "candidate-cover-url-missing"}
    try:
        image_bytes, content_type = _download_image_bytes(cover_url)
    except Exception as exc:
        return {"ok": False, "error": f"candidate-image-download-failed: {exc}"}
    ok, reason = write_cover_to_audio_file(audio_path, image_bytes, mime_type=content_type, overwrite=overwrite)
    if ok:
        clear_audio_metadata_flags_cache()
        remove_song_from_album_art_scan_cache(audio_path)
        append_job_log(f"[WRITE] selected {payload.get('source')} embedded cover -> {audio_path}")
        return {
            "ok": True,
            "written": True,
            "source": payload.get("source"),
            "source_label": payload.get("source_label"),
            "title": payload.get("title"),
            "artist": payload.get("artist"),
            "album": payload.get("album"),
            "cover_url": cover_url,
        }
    return {"ok": False, "error": reason, "source": payload.get("source")}


def write_selected_lyric_candidate(audio_path_str: str, candidate_token: str, overwrite: bool = True) -> dict:
    audio_path = Path(audio_path_str).resolve()
    payload = lyrics_candidate_store.get(candidate_token)
    if not payload:
        return {"ok": False, "error": "candidate-not-found"}
    if str(audio_path) != str(payload.get("audio_path") or ""):
        return {"ok": False, "error": "candidate-audio-mismatch"}
    lyrics = str(payload.get("lyrics") or "").strip()
    if not lyrics:
        return {"ok": False, "error": "candidate-empty-lyrics"}
    ok, reason = write_lyric_to_audio_file(audio_path, lyrics, overwrite=overwrite)
    if ok:
        clear_audio_metadata_flags_cache()
        remove_song_from_lyrics_scan_cache(audio_path)
        append_job_log(f"[WRITE] selected {payload.get('source')} lyrics -> {audio_path}")
        return {
            "ok": True,
            "written": True,
            "source": payload.get("source"),
            "source_label": {
                "lrclib": "LRCLIB",
                "netease": "网易云",
                "qq": "QQ音乐",
                "kugou": "酷狗",
                "kuwo": "酷我",
            }.get(str(payload.get("source") or ""), payload.get("source") or "未知来源"),
            "title": payload.get("title"),
            "artists": payload.get("artists") or [],
            "album": payload.get("album") or "",
        }
    return {"ok": False, "error": reason, "source": payload.get("source")}


@app.route("/api/scan-count")
def api_scan_count():
    data = load_artist_scan_count_cache()
    if not data:
        data = {
            "ok": True,
            "stats": {
                "artists": 0,
                "success_artists": 0,
                "failed_artists": 0,
                "pending_artists": 0,
                "last_run_success_artists": 0,
            },
            "pending_artist_names": [],
            "updated_at": None,
        }
    data["stale"] = is_artist_scan_cache_stale(data)
    data["cache_max_age_seconds"] = ARTIST_SCAN_COUNT_CACHE_MAX_AGE_SECONDS
    data["cache_age_seconds"] = get_artist_scan_cache_age_seconds(data)
    return jsonify(data)


def fetch_qq_song_details(songmids: list[str], timeout: int = 6) -> dict:
    """并发拉取 QQ 歌曲详情（时长/专辑），返回 {songmid: {"duration": int, "album": str}}"""
    mids = [m for m in dict.fromkeys(songmids) if m][:24]
    if not mids:
        return {}
    out: dict[str, dict] = {}

    def one(mid: str):
        try:
            payload = {"comm": {"ct": 24, "cv": 0},
                       "req": {"module": "music.pf_song_detail_svr", "method": "get_song_detail",
                               "param": {"song_mid": mid}}}
            s = requests.Session()
            s.trust_env = False
            r = s.post("https://u.y.qq.com/cgi-bin/musicu.fcg", json=payload,
                       headers={"Referer": "https://y.qq.com/", "Origin": "https://y.qq.com",
                                "User-Agent": "Mozilla/5.0"}, timeout=timeout)
            info = (((r.json() or {}).get("req") or {}).get("data") or {}).get("track_info") or {}
            if not info:
                return
            album_obj = info.get("album") or {}
            out[mid] = {
                "duration": int(info.get("interval") or 0),
                "album": str(album_obj.get("name") or "").strip(),
                "album_mid": str(album_obj.get("mid") or "").strip(),
            }
        except Exception:
            return

    try:
        with ThreadPoolExecutor(max_workers=min(6, len(mids))) as pool:
            list(pool.map(one, mids))
    except Exception:
        pass
    return out


def lx_probe_song_formats(source: str, song_id: str) -> dict:
    """探测各音质真实可下载的档位与体积（与实际下载共用同一解析路径）"""
    formats = []
    seen_sig = {}
    # 320k 与 无损 并发解析，单个档位只试 1 次（失败由前端重试，避免服务端二次串行等待）
    def resolve_one(quality: str):
        try:
            info = lx_resolve_song_url(source, song_id, quality, attempts=1)
        except Exception:
            return quality, None
        return quality, (info if info and info.get("ok") else None)

    wanted = (("320k", "320k MP3"), ("flac", "无损 FLAC"))
    with ThreadPoolExecutor(max_workers=2) as pool:
        resolved_map = dict(pool.map(resolve_one, [q for q, _ in wanted]))
    for quality, label in wanted:
        info = resolved_map.get(quality)
        if not info:
            continue
        url = str(info.get("url") or "")
        size_bytes = _remote_content_length(url)
        real_quality = _guess_quality_from_url(url) or quality
        sig = (url.split("?")[0], size_bytes)
        entry = {
            "quality": quality,
            "label": label,
            "size_bytes": size_bytes,
            "size_text": _format_size_text(size_bytes),
            "real_quality": real_quality,
            "downgraded": real_quality != quality,
        }
        if sig in seen_sig:
            entry["size_text"] = "同一文件"
            entry["downgraded"] = True
            entry["real_quality"] = seen_sig[sig]
            entry["note"] = "音源实际只返回了较低音质"
        else:
            seen_sig[sig] = real_quality
        formats.append(entry)
    return {"ok": bool(formats), "formats": formats}


def _remote_content_length(url: str) -> int:
    url = str(url or "").strip()
    if not url:
        return 0
    try:
        session = requests.Session()
        session.trust_env = False
        head = session.head(url, timeout=15, allow_redirects=True, headers={"User-Agent": "okhttp/3.10.0"})
        length = int(head.headers.get("Content-Length") or 0)
        if length:
            return length
        probe = session.get(url, stream=True, timeout=15, headers={"User-Agent": "okhttp/3.10.0"})
        length = int(probe.headers.get("Content-Length") or 0)
        probe.close()
        return length
    except Exception:
        return 0


def _guess_quality_from_url(url: str) -> str:
    """按链接文件名/后缀推断真实音质档位"""
    low = str(url or "").lower()
    base = low.split("?")[0]
    if base.endswith(".flac") or "flac" in base:
        return "flac"
    if base.endswith(".m4a") or base.endswith(".aac"):
        return "m4a"
    if base.endswith(".mp3"):
        return "mp3"
    return ""




SEARCH_JOBS: dict[str, dict] = {}


@app.route("/api/toplists")
def api_toplists():
    return jsonify({"ok": True, "toplists": toplist_data.list_toplists()})


TOPLIST_JOBS: Dict[str, dict] = {}


@app.route("/api/toplist-songs-async")
def api_toplist_songs_async():
    """异步拉榜单曲目，避免长连接被网关掊断（同 4l 模式）"""
    list_id = str(request.args.get("list") or "").strip()
    try:
        limit = int(request.args.get("limit") or 50)
    except ValueError:
        limit = 50
    if not list_id:
        return jsonify({"ok": False, "error": "missing-list"}), 400
    job_id = uuid.uuid4().hex[:16]
    TOPLIST_JOBS[job_id] = {"state": "running", "list": list_id}
    if len(TOPLIST_JOBS) > 30:
        for k in list(TOPLIST_JOBS.keys())[:10]:
            TOPLIST_JOBS.pop(k, None)

    def worker():
        try:
            result = toplist_data.fetch_toplist(list_id, limit=limit)
            TOPLIST_JOBS[job_id] = {"state": "done", "result": result}
        except Exception as exc:
            TOPLIST_JOBS[job_id] = {"state": "error", "error": str(exc)}

    threading.Thread(target=worker, daemon=True).start()
    return jsonify({"ok": True, "job": job_id})


@app.route("/api/toplist-songs-result")
def api_toplist_songs_result():
    job_id = str(request.args.get("job") or "").strip()
    job = TOPLIST_JOBS.get(job_id)
    if not job:
        return jsonify({"ok": False, "error": "unknown-job"}), 404
    return jsonify({"ok": True, **job})


@app.route("/api/music-search-async")
def api_music_search_async():
    """异步搜索：立即返回 job id，前端轮询结果，避免长连接被网关掐断"""
    keyword = str(request.args.get("q") or request.args.get("keyword") or "").strip()
    raw_sources = str(request.args.get("sources") or "qq,kugou,kuwo,netease").strip()
    limit = int(request.args.get("limit") or 24)
    sources = [item.strip().lower() for item in raw_sources.split(",") if item.strip()]
    job_id = uuid.uuid4().hex[:16]
    SEARCH_JOBS[job_id] = {"state": "running", "keyword": keyword}
    # 清理过老的 job，防止内存无限增长
    if len(SEARCH_JOBS) > 60:
        for k in list(SEARCH_JOBS.keys())[:20]:
            SEARCH_JOBS.pop(k, None)

    def worker():
        try:
            result = search_music_by_keyword(keyword, limit=limit, sources=sources)
            SEARCH_JOBS[job_id] = {"state": "done", "result": result}
        except Exception as exc:
            SEARCH_JOBS[job_id] = {"state": "error", "error": str(exc)}

    threading.Thread(target=worker, daemon=True).start()
    return jsonify({"ok": True, "job": job_id})


@app.route("/api/music-search-result")
def api_music_search_result():
    job_id = str(request.args.get("job") or "").strip()
    job = SEARCH_JOBS.get(job_id)
    if not job:
        return jsonify({"ok": False, "error": "unknown-job"}), 404
    return jsonify({"ok": True, **job})


@app.route("/api/music-search")
def api_music_search():
    keyword = str(request.args.get("q") or request.args.get("keyword") or "").strip()
    raw_sources = str(request.args.get("sources") or "itunes,qq,kugou,kuwo").strip()
    limit = int(request.args.get("limit") or 24)
    sources = [item.strip().lower() for item in raw_sources.split(",") if item.strip()]
    result = search_music_by_keyword(keyword, limit=limit, sources=sources)
    return jsonify(result), (200 if result.get("ok") else 400)


@app.route("/api/music-probe-formats")
def api_music_probe_formats():
    """按需探测某首歌可下载的音质与文件体积"""
    result_id = str(request.args.get("id") or "").strip()
    if ":" not in result_id:
        return jsonify({"ok": False, "error": "invalid-id"}), 400
    source, song_id = result_id.split(":", 1)
    info = lx_probe_song_formats(source.strip().lower(), song_id.strip())
    return jsonify(info), (200 if info.get("ok") else 400)


@app.route("/api/music-preview")
def api_music_preview():
    result_id = str(request.args.get("id") or "").strip()
    keyword = str(request.args.get("keyword") or "").strip()
    result = resolve_music_preview(result_id, keyword=keyword)
    return jsonify(result), (200 if result.get("ok") else 400)


@app.route("/api/music-preview-stream")
def api_music_preview_stream():
    url = str(request.args.get("url") or "").strip()
    title = str(request.args.get("title") or "preview").strip() or "preview"
    safe_name = re.sub(r"[^\w\-.\u4e00-\u9fff]+", "_", title).strip("_") or "preview"
    return stream_remote_music_preview(url, filename=f"{safe_name}.m4a")


@app.route("/api/music-download")
def api_music_download():
    result_id = str(request.args.get("id") or "").strip()
    keyword = str(request.args.get("keyword") or "").strip()
    result = resolve_music_preview(result_id, keyword=keyword)
    if not result.get("ok") or not result.get("download_url"):
        return jsonify({"ok": False, "error": "download-unavailable"}), 400
    title = str(result.get("title") or "preview").strip() or "preview"
    safe_name = re.sub(r"[^\w\-.\u4e00-\u9fff]+", "_", title).strip("_") or "preview"
    return stream_remote_music_preview(str(result.get("download_url") or "").strip(), filename=f"{safe_name}.m4a")


@app.route("/api/lx-sources", methods=["GET"])
def api_lx_sources_list():
    return jsonify({"ok": True, "sources": lx_list_sources()})


@app.route("/api/lx-sources", methods=["POST"])
def api_lx_sources_add():
    payload = request.get_json(silent=True) or {}
    source_id = str(payload.get("id") or "").strip()
    code = str(payload.get("code") or "")
    if not code.strip():
        return jsonify({"ok": False, "error": "empty-script"}), 400
    result = lx_save_source(source_id, code)
    if not result.get("ok"):
        return jsonify(result), 400
    return jsonify(result)


@app.route("/api/lx-sources/<source_id>", methods=["DELETE"])
def api_lx_sources_delete(source_id):
    path = _lx_script_path(source_id)
    removed = False
    for target in (path, path.with_suffix(".json")):
        if target.exists():
            target.unlink()
            removed = True
    if not removed:
        return jsonify({"ok": False, "error": "not-found"}), 404
    return jsonify({"ok": True})


@app.route("/api/music-lib-download-async")
def api_music_lib_download_async():
    """启动下载任务，前端轮询进度"""
    result_id = str(request.args.get("id") or "").strip()
    quality = str(request.args.get("quality") or "320k").strip()
    keyword = str(request.args.get("keyword") or "").strip()
    if not result_id or ":" not in result_id:
        return jsonify({"ok": False, "error": "invalid-id"}), 400
    source, song_id = result_id.split(":", 1)
    source = source.strip().lower()
    song_id = song_id.strip()
    ticket = uuid.uuid4().hex[:16]
    DOWNLOAD_PROGRESS[ticket] = {"stage": "queued", "stage_text": "排队中", "percent": 0}

    def worker():
        try:
            title, artist = "", ""
            if keyword:
                found = search_music_by_keyword(keyword, limit=30, sources=[source if source != "tx" else "qq"])
                for it in found.get("results") or []:
                    if str(it.get("id") or "") == result_id:
                        title = str(it.get("title") or "").strip()
                        artist = str(it.get("artist") or "").strip()
                        break
            result = lx_download_song(source, song_id, title=title, artist=artist, quality=quality, ticket=ticket)
            if result.get("ok"):
                path = result.pop("path", "")
                DOWNLOAD_PROGRESS[ticket].update({"stage": "done", "percent": 100, "stage_text": "下载完成",
                                                  "file": path, "size_mb": result.get("size_mb"),
                                                  "real_quality": result.get("real_quality"),
                                                  "requested_quality": quality})
            else:
                DOWNLOAD_PROGRESS[ticket].update({"stage": "failed", "percent": 100,
                                                  "stage_text": str(result.get("message") or result.get("error") or "下载失败")})
        except Exception as exc:
            DOWNLOAD_PROGRESS[ticket].update({"stage": "failed", "percent": 100, "stage_text": f"下载异常：{exc}"})

    threading.Thread(target=worker, daemon=True).start()
    return jsonify({"ok": True, "ticket": ticket, "quality": quality})


@app.route("/api/music-download-progress")
def api_music_download_progress():
    ticket = str(request.args.get("ticket") or "").strip()
    entry = DOWNLOAD_PROGRESS.get(ticket)
    if not entry:
        return jsonify({"ok": False, "error": "unknown-ticket"}), 404
    return jsonify({"ok": True, **entry})


@app.route("/api/music-lib-download")
def api_music_lib_download():
    """落雪音源下载：解析真实链接并落盘到音乐目录"""
    result_id = str(request.args.get("id") or "").strip()
    quality = str(request.args.get("quality") or "128k").strip()
    keyword = str(request.args.get("keyword") or "").strip()
    if not result_id or ":" not in result_id:
        return jsonify({"ok": False, "error": "invalid-id"}), 400
    source = result_id.split(":", 1)[0].strip().lower()
    song_id = result_id.split(":", 1)[1].strip()

    title, artist = "", ""
    if keyword:
        search_result = search_music_by_keyword(keyword, limit=30, sources=[source if source != "tx" else "qq"])
        for item in search_result.get("results") or []:
            if str(item.get("id") or "") == result_id:
                title = str(item.get("title") or "").strip()
                artist = str(item.get("artist") or "").strip()
                break

    result = lx_download_song(source, song_id, title=title, artist=artist, quality=quality)
    if not result.get("ok"):
        return jsonify(result), 400
    result["requested_quality"] = quality
    audio_path = result.pop("path")
    scrape_result = {}
    try:
        context = track_search_context(Path(audio_path))
        if context.get("title"):
            scrape_result = {"matched_title": context.get("title"), "matched_artist": context.get("artist")}
    except Exception:
        pass
    return jsonify({"ok": True, "file": audio_path, **result, "scrape_hint": scrape_result})


TAG_FIX_PROGRESS: dict[str, dict] = {}
TAG_FIX_BACKUP_DIR = Path(os.environ.get("TAG_FIX_BACKUP_DIR", "/config/tag-fix-backup"))


def _tag_fix_roots() -> list[Path]:
    config = get_config()
    roots = [resolve_music_root(config)]
    download_dir = Path(os.environ.get("MUSIC_DOWNLOAD_DIR", "/music/自己下载")).expanduser()
    if download_dir.exists() and download_dir not in roots:
        roots.append(download_dir)
    return roots


def _tag_fix_scan(limit: int = 0) -> list[dict]:
    config = get_config()
    skip_dirs = list(config.get("skip_dirs", []))
    seen: set[str] = set()
    rows: list[dict] = []
    for root in _tag_fix_roots():
        for row in music_tag_fix.scan_missing(root, skip_dirs=skip_dirs, limit=limit):
            key = str(Path(row["path"]).resolve())
            if key in seen:
                continue
            seen.add(key)
            rows.append(row)
            if limit and len(rows) >= limit:
                return rows
    return rows


@app.route("/api/music-fix-tags")
def api_music_fix_tags():
    """批量补全音乐标签。

    参数：
      mode=match   只匹配不写盘（默认）
      mode=write   匹配并写入（写入前备份到 TAG_FIX_BACKUP_DIR）
      limit=N      最多处理多少个文件，0 表示不限
      path=...     只处理指定文件（可重复）
      include_cover=1 同时补内嵌封面
      include_lyrics=1 同时补内嵌歌词
      accept=80    可接受的匹配分阈值
    """
    mode = str(request.args.get("mode") or "match").strip().lower()
    try:
        limit = int(request.args.get("limit") or 0)
    except Exception:
        limit = 0
    try:
        accept_score = int(request.args.get("accept") or 80)
    except Exception:
        accept_score = 80
    include_cover = str(request.args.get("include_cover") or "").lower() in {"1", "true", "yes", "on"}
    include_lyrics = str(request.args.get("include_lyrics") or "").lower() in {"1", "true", "yes", "on"}
    raw_paths = request.args.getlist("path")

    if raw_paths:
        rows = []
        for raw in raw_paths:
            path = Path(raw)
            if not path.is_file():
                continue
            tags = music_tag_fix.read_tags(path)
            rows.append({
                "path": str(path),
                "filename": path.name,
                "stem": path.stem,
                "size": path.stat().st_size,
                "duration": round(tags.get("duration") or 0, 2),
                "current": {
                    "title": tags.get("title") or "",
                    "artist": tags.get("artist") or "",
                    "album": tags.get("album") or "",
                },
                "guesses": music_tag_fix.parse_filename(path.stem),
            })
    else:
        rows = _tag_fix_scan(limit=limit)

    session = requests.Session()
    session.headers.update({"User-Agent": music_tag_fix.UA})

    items = []
    written = 0
    skipped = 0
    failed = 0
    for row in rows:
        try:
            match = music_tag_fix.match_one(session, row, accept_score=accept_score)
        except Exception as exc:
            match = {"ok": False, "error": f"match-failed: {exc}"}

        item = {
            "path": row.get("path"),
            "filename": row.get("filename"),
            "current": row.get("current") or {},
            "guesses": row.get("guesses") or [],
            "match": match,
        }

        if mode == "write":
            if not match.get("ok"):
                item["write"] = {"ok": False, "error": "no-match"}
                failed += 1
                items.append(item)
                continue
            if not match.get("accepted"):
                item["write"] = {"ok": False, "error": f"low-score:{match.get('score')}"}
                skipped += 1
                items.append(item)
                continue

            meta = {
                "title": match.get("title") or "",
                "artist": match.get("artist") or "",
                "album": match.get("album") or "",
                "albumartist": match.get("albumartist") or match.get("artist") or "",
                "year": match.get("year") or "",
                "track": match.get("track") or "",
            }
            lyrics_text = ""
            if include_lyrics:
                try:
                    lyric = search_multisource_lyrics(str(Path(row["path"]).resolve()))
                    if lyric.get("ok"):
                        lyrics_text = str(lyric.get("lyrics") or "")
                except Exception as exc:
                    item["lyrics_error"] = str(exc)
            cover_bytes = None
            if include_cover:
                cover_bytes = music_tag_fix.fetch_cover(session, match.get("cover_url") or "")

            result = music_tag_fix.write_tags(
                Path(row["path"]), meta,
                cover_bytes=cover_bytes,
                lyrics=lyrics_text,
                backup_dir=TAG_FIX_BACKUP_DIR,
            )
            item["write"] = result
            if result.get("ok"):
                written += 1
                item["written_tags"] = meta
                if lyrics_text:
                    item["written_lyrics"] = len(lyrics_text)
                if cover_bytes:
                    item["written_cover"] = len(cover_bytes)
            else:
                failed += 1

        items.append(item)

    if mode == "write":
        clear_audio_metadata_flags_cache()

    return jsonify({
        "ok": True,
        "mode": mode,
        "scanned": len(rows),
        "written": written,
        "skipped": skipped,
        "failed": failed,
        "backup_dir": str(TAG_FIX_BACKUP_DIR) if mode == "write" else "",
        "items": items,
    })


def _tag_fix_worker(ticket: str, rows: list[dict], write: bool, include_cover: bool,
                    include_lyrics: bool, accept_score: int) -> None:
    total = len(rows)
    entry = TAG_FIX_PROGRESS.setdefault(ticket, {})
    entry.update({"stage": "running", "stage_text": "准备中", "percent": 0,
                  "total": total, "done": 0, "written": 0, "skipped": 0, "failed": 0, "items": []})
    session = requests.Session()
    session.headers.update({"User-Agent": music_tag_fix.UA})

    for index, row in enumerate(rows, 1):
        try:
            match = music_tag_fix.match_one(session, row, accept_score=accept_score)
        except Exception as exc:
            match = {"ok": False, "error": f"match-failed: {exc}"}
        item = {
            "path": row.get("path"),
            "filename": row.get("filename"),
            "current": row.get("current") or {},
            "match": match,
        }
        if write:
            if not match.get("ok"):
                item["write"] = {"ok": False, "error": "no-match"}
                entry["failed"] += 1
            elif not match.get("accepted"):
                item["write"] = {"ok": False, "error": f"low-score:{match.get('score')}"}
                entry["skipped"] += 1
            else:
                meta = {
                    "title": match.get("title") or "",
                    "artist": match.get("artist") or "",
                    "album": match.get("album") or "",
                    "albumartist": match.get("albumartist") or match.get("artist") or "",
                    "year": match.get("year") or "",
                    "track": match.get("track") or "",
                }
                lyrics_text = ""
                if include_lyrics:
                    try:
                        lyric = search_multisource_lyrics(str(Path(row["path"]).resolve()))
                        if lyric.get("ok"):
                            lyrics_text = str(lyric.get("lyrics") or "")
                    except Exception:
                        pass
                cover_bytes = music_tag_fix.fetch_cover(session, match.get("cover_url") or "") if include_cover else None
                result = music_tag_fix.write_tags(
                    Path(row["path"]), meta, cover_bytes=cover_bytes, lyrics=lyrics_text,
                    backup_dir=TAG_FIX_BACKUP_DIR,
                )
                item["write"] = result
                if result.get("ok"):
                    entry["written"] += 1
                else:
                    entry["failed"] += 1
        entry["items"].append(item)
        entry["done"] = index
        entry["percent"] = int(index * 100 / total) if total else 100
        entry["stage_text"] = f"{index}/{total} {row.get('filename') or ''}"
        entry["items"] = entry["items"][-200:]

    if write:
        clear_audio_metadata_flags_cache()
    entry.update({"stage": "done", "percent": 100, "stage_text": "完成"})


@app.route("/api/music-fix-tags-async")
def api_music_fix_tags_async():
    write = str(request.args.get("write") or "").lower() in {"1", "true", "yes", "on"}
    include_cover = str(request.args.get("include_cover") or "").lower() in {"1", "true", "yes", "on"}
    include_lyrics = str(request.args.get("include_lyrics") or "").lower() in {"1", "true", "yes", "on"}
    try:
        limit = int(request.args.get("limit") or 0)
    except Exception:
        limit = 0
    try:
        accept_score = int(request.args.get("accept") or 80)
    except Exception:
        accept_score = 80

    rows = _tag_fix_scan(limit=limit)
    if not rows:
        return jsonify({"ok": False, "error": "nothing-to-fix", "scanned": 0}), 400

    ticket = uuid.uuid4().hex[:16]
    TAG_FIX_PROGRESS[ticket] = {"stage": "queued", "stage_text": "排队中", "percent": 0,
                               "total": len(rows), "done": 0, "written": 0, "skipped": 0,
                               "failed": 0, "items": []}
    threading.Thread(
        target=_tag_fix_worker,
        args=(ticket, rows, write, include_cover, include_lyrics, accept_score),
        daemon=True,
    ).start()
    return jsonify({"ok": True, "ticket": ticket, "total": len(rows), "write": write})


@app.route("/api/music-fix-tags-progress")
def api_music_fix_tags_progress():
    ticket = str(request.args.get("ticket") or "").strip()
    entry = TAG_FIX_PROGRESS.get(ticket)
    if not entry:
        return jsonify({"ok": False, "error": "unknown-ticket"}), 404
    return jsonify({"ok": True, **entry})


@app.route("/api/job", methods=["GET", "POST"])
def api_job():
    if request.method == "GET":
        # 合并视图：双槽（写入槽 + 轻量扫描槽）。running = 任一槽在跑；正文取活跃槽（优先扫描槽）。
        scan_running = scan_state.get("running")
        main_running = job_state.get("running")
        active = scan_state if scan_running else job_state if main_running else (scan_state if (scan_state.get("mode") or (scan_state.get("finished_at") or 0) >= (job_state.get("finished_at") or 0)) else job_state)
        merged = dict(active)
        merged["running"] = bool(scan_running or main_running)
        merged["home_bootstrap"] = dict(home_bootstrap_state)
        merged["scan_job"] = dict(scan_state)
        merged["write_job"] = dict(job_state)
        return jsonify(merged)
    payload = request.get_json(silent=True) or request.form or {}
    mode = payload.get("mode", "dry-run")
    overwrite = str(payload.get("overwrite", "false")).lower() in {"1", "true", "yes", "on"}
    raw_target = payload.get("target")
    target = raw_target if isinstance(raw_target, dict) else None
    if target is None and isinstance(raw_target, str):
        try:
            parsed_target = json.loads(raw_target)
            if isinstance(parsed_target, dict):
                target = parsed_target
        except Exception:
            target = None
    if mode == "lyrics-candidate-write":
        target = target or {}
        audio_path = str(target.get("audio_path") or "").strip()
        candidate_token = str(target.get("candidate_token") or "").strip()
        if not audio_path or not candidate_token:
            return jsonify({"ok": False, "error": "missing-audio-or-candidate"}), 400
        result = write_selected_lyric_candidate(audio_path, candidate_token, overwrite=overwrite)
        return jsonify(result), (200 if result.get("ok") else 400)
    if mode == "song-cover-candidate-write":
        target = target or {}
        audio_path = str(target.get("audio_path") or "").strip()
        candidate_token = str(target.get("candidate_token") or "").strip()
        if not audio_path or not candidate_token:
            return jsonify({"ok": False, "error": "missing-audio-or-candidate"}), 400
        result = write_selected_song_cover_candidate(audio_path, candidate_token, overwrite=overwrite)
        return jsonify(result), (200 if result.get("ok") else 400)
    if mode not in {"dry-run", "write", "scrape", "artist-online-write", "artist-scan-count", "lyrics-scan", "album-art-scan", "album-art-write", "album-art-write-overwrite", "lyrics-write", "lyrics-write-overwrite", "lyrics-online-write", "lyrics-online-write-overwrite", "album-art-online-write", "album-art-online-write-overwrite", "song-cover-online-write", "song-cover-online-write-overwrite"}:
        return jsonify({"ok": False, "error": "invalid mode"}), 400
    queue_requested = request.args.get("queue") in {"1", "true"} or bool((request.get_json(silent=True) or {}).get("queue"))
    started = run_job(mode=mode, overwrite=overwrite, target=target, allow_queue=queue_requested)
    if started == "queued":
        return jsonify({"ok": True, "queued": True, "message": "当前有任务在跑，已加入队列，完成后自动执行", "queue_len": len(job_queue)})
    if started == "full":
        return jsonify({"ok": False, "error": "queue full", "message": f"队列已满（最多 {JOB_QUEUE_MAX} 个），稍后再试"}), 429
    if not started:
        return jsonify({"ok": False, "error": "job already running", "job": job_state}), 409
    return jsonify({"ok": True, "job": job_state})


@app.route("/preview")
def preview():
    raw_path = request.args.get("path")
    if not raw_path:
        abort(400)
    file_path = Path(unquote(raw_path))
    config = get_config()
    allowed_roots = [resolve_music_root(config), resolve_cache_dir(config)]
    export_dir = resolve_export_dir(config)
    if export_dir:
        allowed_roots.append(export_dir)
    if not allowed_file(file_path, allowed_roots) or not file_path.exists() or not file_path.is_file():
        abort(404)
    return send_file(file_path)


@app.route("/health")
def health():
    return jsonify({"ok": True, "running": job_state["running"]})


if __name__ == "__main__":
    if DEBUG:
        # 调试模式保留 Flask 开发服务器（支持热重载）
        app.run(host=HOST, port=PORT, debug=DEBUG)
    else:
        # 生产环境使用 waitress（纯 Python WSGI 服务器，多线程稳定常驻）
        from waitress import serve
        threads = int(os.environ.get("WEB_THREADS", "8"))
        print(f"serving on {HOST}:{PORT} (waitress, threads={threads})", flush=True)
        serve(app, host=HOST, port=PORT, threads=threads)
