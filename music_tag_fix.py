"""批量补全音乐文件标签：扫描缺标签文件 -> 多源匹配 -> 写回（可选内嵌封面/歌词）。

独立模块，只依赖 mutagen / requests，便于单测与复用。
"""
from __future__ import annotations

import base64
import os
import re
import shutil
import time
from pathlib import Path
from typing import Iterable, Optional

import requests

try:  # 繁体转简体，缺失也不致命
    from zhconv import convert as _zhconv_convert
except Exception:  # pragma: no cover
    _zhconv_convert = None

AUDIO_EXTS = {".mp3", ".flac", ".m4a", ".aac", ".ogg", ".opus", ".wav", ".aiff", ".ape", ".wma", ".dsf"}

UA = "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/122.0 Safari/537.36"

# 文件名里可能出现的中英文分隔符
_SEPARATORS = [" – ", " - ", " — ", "－", "–", "-", "_", "—"]


def cf(value: str) -> str:
    text = str(value or "").strip().casefold()
    if _zhconv_convert is not None and text:
        try:
            text = _zhconv_convert(text, "zh-cn")
        except Exception:
            pass
    return text


def _clean_title(text: str) -> str:
    text = str(text or "").strip()
    # 去掉首尾的序号 / 括号内容里的音质说明
    text = re.sub(r"^\d{1,3}[.、\s]+", "", text)
    text = re.sub(r"[\(\（]\s*(?:flac|mp3|320k|128k|无损|高清|hi-?res)\s*[\)\）]", "", text, flags=re.I)
    return text.strip(" .·-—_")


def parse_filename(stem: str) -> list[dict]:
    """从文件名解析 (artist, title) 候选，按可信度排序。"""
    stem = _clean_title(stem)
    out: list[dict] = []
    seen: set[tuple[str, str]] = set()

    def add(artist: str, title: str, source: str):
        artist = _clean_title(artist)
        title = _clean_title(title)
        if not title:
            return
        key = (cf(artist), cf(title))
        if key in seen:
            return
        seen.add(key)
        out.append({"artist": artist, "title": title, "source": source})

    # 《歌名》形式：书名号里是歌名，前面取最后一段当歌手
    if "《" in stem and "》" in stem:
        before = stem.split("《", 1)[0]
        inside = stem.split("》", 1)[0].split("《", 1)[-1]
        pieces = [p.strip(" .·-—_–—") for p in re.split(r"[–—\-、,，/&]", before)]
        pieces = [p for p in pieces if p]
        add(pieces[-1] if pieces else "", inside, "bookmark")
        if len(pieces) > 1:
            add(pieces[0], inside, "bookmark-lead")

    for sep in _SEPARATORS:
        if sep in stem:
            left, right = stem.split(sep, 1)
            add(left, right, "filename")
            # 有的文件名是「歌名 - 歌手」，两个方向都留一个候选
            add(right, left, "filename-reversed")
            break

    # 兜底：整个名字当标题
    add("", stem, "stem")
    # 去重后再排：有艺人的优先
    out.sort(key=lambda item: 0 if item["artist"] else 1)
    return out[:4]


def _session() -> requests.Session:
    s = requests.Session()
    s.headers.update({"User-Agent": UA, "Accept": "application/json, text/plain, */*"})
    return s


def _score(title_cf: str, artist_cf: str, cand_title: str, cand_artists: Iterable[str],
           file_duration: float = 0.0, cand_duration: float = 0.0) -> int:
    ct = cf(cand_title)
    ca = [cf(a) for a in cand_artists if a]
    score = 0

    if ct == title_cf:
        score += 70
    elif ct and title_cf and (ct in title_cf or title_cf in ct):
        score += 45
    elif ct and title_cf and _lcs_ratio(ct, title_cf) >= 0.8:
        score += 30
    else:
        score -= 10

    if artist_cf:
        if any(a == artist_cf for a in ca):
            score += 45
        elif any(a and (a in artist_cf or artist_cf in a) for a in ca):
            score += 28
        elif any(_lcs_ratio(a, artist_cf) >= 0.75 for a in ca if a):
            score += 18
        else:
            score -= 30

    if file_duration and cand_duration:
        diff = abs(file_duration - cand_duration)
        if diff <= 3:
            score += 30
        elif diff <= 8:
            score += 18
        elif diff <= 20:
            score += 6
        elif diff > 45:
            score -= 20

    return score


def _lcs_ratio(a: str, b: str) -> float:
    if not a or not b:
        return 0.0
    if len(a) < 2 or len(b) < 2:
        return 0.0
    # 最长公共子串占较短串的比例
    shorter, longer = (a, b) if len(a) <= len(b) else (b, a)
    best = 0
    for i in range(len(shorter)):
        for j in range(i + best + 1, len(shorter) + 1):
            if shorter[i:j] in longer:
                best = j - i
            else:
                break
    return best / len(shorter)


def search_netease(session: requests.Session, keyword: str, limit: int = 8,
                   timeout: float = 10.0) -> list[dict]:
    try:
        resp = session.get(
            "https://music.163.com/api/cloudsearch/pc",
            params={"s": keyword, "type": "1", "limit": str(limit), "offset": "0"},
            headers={"Referer": "https://music.163.com/"},
            timeout=timeout,
        )
        resp.raise_for_status()
        items = ((resp.json() or {}).get("result") or {}).get("songs") or []
    except Exception:
        return []

    out = []
    for item in items:
        album = item.get("al") or item.get("album") or {}
        out.append({
            "provider": "netease",
            "id": str(item.get("id") or ""),
            "title": str(item.get("name") or "").strip(),
            "artists": [str(a.get("name") or "").strip() for a in (item.get("ar") or []) if a.get("name")],
            "album": str(album.get("name") or "").strip(),
            "cover_url": str(album.get("picUrl") or "").strip(),
            "duration": float(item.get("dt") or 0) / 1000.0,
            "year": "",
            "track": "",
        })
    return out


def search_qq(session: requests.Session, keyword: str, limit: int = 8,
              timeout: float = 10.0) -> list[dict]:
    try:
        resp = session.get(
            "https://c6.y.qq.com/splcloud/fcgi-bin/smartbox_new.fcg",
            params={"key": keyword, "format": "json"},
            headers={"Referer": "https://y.qq.com/", "Origin": "https://y.qq.com"},
            timeout=timeout,
        )
        resp.raise_for_status()
        items = ((((resp.json() or {}).get("data") or {}).get("song") or {}).get("itemlist") or [])
    except Exception:
        return []

    out = []
    for item in items[:limit]:
        singer = str(item.get("singer") or "").strip()
        artists = [p.strip() for p in re.split(r"[/&、]", singer) if p.strip()]
        out.append({
            "provider": "qq",
            "id": str(item.get("mid") or item.get("songmid") or "").strip(),
            "title": str(item.get("name") or "").strip(),
            "artists": artists,
            "album": "",
            "cover_url": "",
            "duration": 0.0,
            "year": "",
            "track": "",
        })
    return out


def netease_detail(session: requests.Session, song_id: str, timeout: float = 10.0) -> dict:
    try:
        resp = session.get(
            "https://music.163.com/api/song/detail",
            params={"ids": f"[{song_id}]"},
            headers={"Referer": "https://music.163.com/"},
            timeout=timeout,
        )
        resp.raise_for_status()
        songs = (resp.json() or {}).get("songs") or []
        song = songs[0] if songs else {}
    except Exception:
        return {}
    album = song.get("album") or {}
    publish = album.get("publishTime") or 0
    year = time.strftime("%Y", time.localtime(publish / 1000)) if publish else ""
    return {
        "album": str(album.get("name") or "").strip(),
        "cover_url": str(album.get("picUrl") or "").strip(),
        "year": year,
        "track": str(song.get("no") or "").strip(),
        "album_artist": " / ".join(str(a.get("name") or "").strip() for a in (album.get("artists") or []) if a.get("name")),
    }


def read_tags(path: Path) -> dict:
    try:
        from mutagen import File as MutagenFile
    except Exception:
        return {}
    try:
        audio = MutagenFile(str(path), easy=True)
    except TypeError:
        audio = MutagenFile(str(path))
    except Exception:
        return {}
    if audio is None:
        return {}
    tags = dict(audio.tags or {})
    # easy 模式对 ID3/MP4 归一化键名；补一层原生键兜底
    try:
        raw = MutagenFile(str(path))
        raw_tags = dict(getattr(raw, "tags", None) or {})
    except Exception:
        raw_tags = {}
    for key, value in raw_tags.items():
        tags.setdefault(str(key), value)

    def first(*keys):
        for key in keys:
            value = tags.get(key)
            if isinstance(value, list) and value:
                return str(value[0])
            if isinstance(value, str) and value:
                return value
        return ""

    return {
        "title": first("title", "TIT2", "\xa9nam"),
        "artist": first("artist", "TPE1", "\xa9ART"),
        "album": first("album", "TALB", "\xa9alb"),
        "albumartist": first("albumartist", "album artist", "TPE2", "aART"),
        "track": first("tracknumber", "TRCK", "trkn", "track"),
        "year": first("year", "date", "TDRC", "TDOR", "\xa9day"),
        "duration": float(getattr(getattr(audio, "info", None), "length", 0) or 0),
        "raw_keys": sorted({str(k) for k in tags.keys()}),
    }


def _is_missing(tags: dict) -> bool:
    title = str(tags.get("title") or "").strip()
    artist = str(tags.get("artist") or "").strip()
    album = str(tags.get("album") or "").strip()
    if not title or not artist:
        return True
    if album in ("", "[Unknown Album]"):
        return True
    return False


def scan_missing(root: Path, skip_dirs: Optional[Iterable[str]] = None,
                 limit: int = 0) -> list[dict]:
    skip = set(skip_dirs or [])
    rows: list[dict] = []
    for current_root, dirnames, filenames in os.walk(root):
        dirnames[:] = [d for d in dirnames if d not in skip and not d.startswith(".")]
        current = Path(current_root)
        for name in sorted(filenames):
            audio = current / name
            if audio.suffix.lower() not in AUDIO_EXTS:
                continue
            tags = read_tags(audio)
            if not tags:
                continue
            if not _is_missing(tags):
                continue
            rows.append({
                "path": str(audio),
                "filename": name,
                "stem": audio.stem,
                "size": audio.stat().st_size if audio.exists() else 0,
                "duration": round(tags.get("duration") or 0, 2),
                "current": {
                    "title": tags.get("title") or "",
                    "artist": tags.get("artist") or "",
                    "album": tags.get("album") or "",
                },
                "guesses": parse_filename(audio.stem),
            })
            if limit and len(rows) >= limit:
                return rows
    return rows


def match_one(session: requests.Session, row: dict, accept_score: int = 80,
              timeout: float = 10.0) -> dict:
    """给单个文件找最匹配的元数据。"""
    file_dur = float(row.get("duration") or 0)
    best: Optional[dict] = None
    best_score = -999
    tried: list[str] = []

    guesses = row.get("guesses") or parse_filename(row.get("stem") or "")
    for guess in guesses[:3]:
        kw = " ".join(p for p in (guess.get("artist"), guess.get("title")) if p).strip()
        if not kw or kw in tried:
            continue
        tried.append(kw)
        title_cf = cf(guess.get("title"))
        artist_cf = cf(guess.get("artist"))

        for provider, fn in (("netease", search_netease), ("qq", search_qq)):
            for cand in fn(session, kw, limit=8, timeout=timeout):
                score = _score(title_cf, artist_cf, cand.get("title") or "",
                               cand.get("artists") or [], file_dur, cand.get("duration") or 0)
                if score > best_score:
                    best_score = score
                    best = {**cand, "score": score, "query": kw, "guess": guess}

    if not best:
        return {"ok": False, "error": "no-candidate", "tried": tried, "path": row.get("path")}

    meta = {
        "title": best.get("title") or "",
        "artist": " / ".join(best.get("artists") or []),
        "album": best.get("album") or "",
        "albumartist": " / ".join(best.get("artists") or []),
        "year": best.get("year") or "",
        "track": best.get("track") or "",
        "cover_url": best.get("cover_url") or "",
        "provider": best.get("provider") or "",
        "candidate_id": best.get("id") or "",
        "score": best_score,
        "query": best.get("query") or "",
        "duration_diff": round(abs(file_dur - float(best.get("duration") or 0)), 1) if file_dur and best.get("duration") else None,
    }

    # 网易候选补专辑信息（年份/音轨号/大图）
    if meta["provider"] == "netease" and meta["candidate_id"]:
        detail = netease_detail(session, meta["candidate_id"], timeout=timeout)
        if detail:
            meta["album"] = meta["album"] or detail.get("album") or ""
            meta["year"] = meta["year"] or detail.get("year") or ""
            meta["track"] = meta["track"] or detail.get("track") or ""
            if detail.get("cover_url"):
                meta["cover_url"] = detail["cover_url"]
            if detail.get("album_artist") and not meta["albumartist"]:
                meta["albumartist"] = detail["album_artist"]

    meta["ok"] = True
    meta["accepted"] = best_score >= accept_score
    return meta


# ---------------------------------------------------------------- 写入


def _write_flac(path: Path, meta: dict, cover_bytes: Optional[bytes], lyrics: str) -> None:
    from mutagen.flac import FLAC, Picture

    audio = FLAC(str(path))
    if meta.get("title"):
        audio["title"] = meta["title"]
    if meta.get("artist"):
        audio["artist"] = meta["artist"]
        audio["albumartist"] = meta.get("albumartist") or meta["artist"]
    if meta.get("album"):
        audio["album"] = meta["album"]
    if meta.get("year"):
        audio["date"] = str(meta["year"])
        audio["year"] = str(meta["year"])
    if meta.get("track"):
        audio["tracknumber"] = str(meta["track"])
    if lyrics:
        audio["lyrics"] = lyrics
    if cover_bytes:
        pic = Picture()
        pic.type = 3
        pic.mime = "image/jpeg"
        pic.desc = "Cover"
        pic.data = cover_bytes
        audio.clear_pictures()
        audio.add_picture(pic)
    audio.save()


def _write_mp3(path: Path, meta: dict, cover_bytes: Optional[bytes], lyrics: str) -> None:
    from mutagen.id3 import APIC, ID3, ID3NoHeaderError, TALB, TDRC, TIT2, TPE1, TPE2, TRCK, USLT

    try:
        tags = ID3(str(path))
    except ID3NoHeaderError:
        tags = ID3()
    if meta.get("title"):
        tags.delall("TIT2")
        tags.add(TIT2(encoding=3, text=meta["title"]))
    if meta.get("artist"):
        tags.delall("TPE1")
        tags.add(TPE1(encoding=3, text=meta["artist"]))
        tags.delall("TPE2")
        tags.add(TPE2(encoding=3, text=meta.get("albumartist") or meta["artist"]))
    if meta.get("album"):
        tags.delall("TALB")
        tags.add(TALB(encoding=3, text=meta["album"]))
    if meta.get("year"):
        tags.delall("TDRC")
        tags.add(TDRC(encoding=3, text=str(meta["year"])))
    if meta.get("track"):
        tags.delall("TRCK")
        tags.add(TRCK(encoding=3, text=str(meta["track"])))
    if lyrics:
        tags.delall("USLT")
        tags.add(USLT(encoding=3, lang="chi", desc="", text=lyrics))
    if cover_bytes:
        tags.delall("APIC")
        tags.add(APIC(encoding=3, mime="image/jpeg", type=3, desc="Cover", data=cover_bytes))
    tags.save(str(path), v2_version=3)


def _write_m4a(path: Path, meta: dict, cover_bytes: Optional[bytes], lyrics: str) -> None:
    from mutagen.mp4 import MP4, MP4Cover

    audio = MP4(str(path))
    if meta.get("title"):
        audio["\xa9nam"] = [meta["title"]]
    if meta.get("artist"):
        audio["\xa9ART"] = [meta["artist"]]
        audio["aART"] = [meta.get("albumartist") or meta["artist"]]
    if meta.get("album"):
        audio["\xa9alb"] = [meta["album"]]
    if meta.get("year"):
        audio["\xa9day"] = [str(meta["year"])]
    if meta.get("track"):
        try:
            audio["trkn"] = [(int(str(meta["track"]).split("/")[0]), 0)]
        except Exception:
            pass
    if lyrics:
        audio["\xa9lyr"] = [lyrics]
    if cover_bytes:
        audio["covr"] = [MP4Cover(cover_bytes, imageformat=MP4Cover.FORMAT_JPEG)]
    audio.save()


def _write_ogg(path: Path, meta: dict, cover_bytes: Optional[bytes], lyrics: str) -> None:
    from mutagen import File as MutagenFile

    audio = MutagenFile(str(path))
    if audio is None:
        raise RuntimeError("unsupported-container")
    tags = audio.tags
    if tags is None:
        raise RuntimeError("no-tag-container")
    mapping = {"title": "title", "artist": "artist", "album": "album", "albumartist": "albumartist",
               "year": "date", "track": "tracknumber"}
    for key, tag_key in mapping.items():
        if meta.get(key):
            try:
                tags[tag_key] = [str(meta[key])]
            except Exception:
                pass
    if lyrics:
        try:
            tags["lyrics"] = [lyrics]
        except Exception:
            pass
    if cover_bytes:
        from mutagen.flac import Picture
        pic = Picture()
        pic.type = 3
        pic.mime = "image/jpeg"
        pic.desc = "Cover"
        pic.data = cover_bytes
        try:
            tags["metadata_block_picture"] = [base64.b64encode(pic.write()).decode("ascii")]
        except Exception:
            pass
    audio.save()


def write_tags(path: Path, meta: dict, cover_bytes: Optional[bytes] = None,
               lyrics: str = "", backup_dir: Optional[Path] = None) -> dict:
    """写标签；写入前按需备份原文件。返回写入结果。"""
    path = Path(path)
    if not path.exists():
        return {"ok": False, "error": "file-missing"}

    backup_path = ""
    if backup_dir:
        rel = path.name
        target = Path(backup_dir) / rel
        target.parent.mkdir(parents=True, exist_ok=True)
        try:
            shutil.copy2(str(path), str(target))
            backup_path = str(target)
        except Exception as exc:
            return {"ok": False, "error": f"backup-failed: {exc}"}

    suffix = path.suffix.lower()
    try:
        if suffix == ".flac":
            _write_flac(path, meta, cover_bytes, lyrics)
        elif suffix == ".mp3":
            _write_mp3(path, meta, cover_bytes, lyrics)
        elif suffix in (".m4a", ".aac"):
            _write_m4a(path, meta, cover_bytes, lyrics)
        elif suffix in (".ogg", ".opus"):
            _write_ogg(path, meta, cover_bytes, lyrics)
        else:
            return {"ok": False, "error": f"unsupported-format:{suffix}", "backup": backup_path}
    except Exception as exc:
        return {"ok": False, "error": f"write-failed: {exc}", "backup": backup_path}

    return {"ok": True, "backup": backup_path, "path": str(path)}


def fetch_cover(session: requests.Session, url: str, timeout: float = 15.0) -> Optional[bytes]:
    if not url:
        return None
    try:
        if url.startswith("//"):
            url = "https:" + url
        resp = session.get(url, timeout=timeout)
        resp.raise_for_status()
        if len(resp.content) < 1024:
            return None
        return resp.content
    except Exception:
        return None
