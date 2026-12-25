"""
Shared code for the PreDBIngest and PreDBQuery Limnoria plugins.

PLACEMENT
---------
Put this file in your Limnoria *plugins* directory (the directory that
contains the PreDBIngest/ and PreDBQuery/ package folders). Limnoria adds
that directory to sys.path, so both plugins can simply do:

    from predb_common import (...)

If your setup can't import it from there, drop a copy of this file into each
plugin folder and change their imports to `from . import predb_common`.

Nothing here touches IRC. It's pure data + DB + HTTP helpers, so both bots
can share it without fighting over any in-memory state (each process gets its
own Database / LinkHelper instance).
"""

import os
import time
import json
import threading
import contextlib
from collections import OrderedDict
from datetime import datetime, timezone, timedelta

import requests
import mysql.connector
from mysql.connector import pooling


# ===========================================================================
# DB CONFIG + CONNECTION POOL
# ===========================================================================
def build_db_config():
    """Read MySQL connection settings from the environment."""
    return {
        'host': os.getenv("MYSQL_HOST"),
        'database': os.getenv("MYSQL_DATABASE"),
        'user': os.getenv("MYSQL_USER"),
        'password': os.getenv("MYSQL_PASSWORD"),
        'port': int(os.getenv("MYSQL_PORT", 3306)),
        'charset': 'utf8mb4',
        'collation': 'utf8mb4_unicode_ci',
    }


class Database:
    """Lazy MySQL connection pool + context manager.

    Each bot process creates its own Database instance, so the pool is never
    shared across processes. pool_name must be unique *within* a process; two
    separate bots can both use "predb_pool" safely.
    """

    def __init__(self, db_config, log, pool_name="predb_pool", pool_size=15):
        self.db_config = db_config
        self.log = log
        self.pool_name = pool_name
        self.pool_size = pool_size
        self._pool = None
        self._pool_lock = threading.Lock()
        self._pool_retry_after = 0

    @contextlib.contextmanager
    def connection(self):
        """Yield a pooled connection, creating the pool lazily with backoff."""
        conn = None
        try:
            if self._pool is None:
                with self._pool_lock:
                    if self._pool is None:  # double-checked locking
                        now = time.time()
                        if now < self._pool_retry_after:
                            raise mysql.connector.Error(
                                f"MySQL unavailable, retrying after "
                                f"{int(self._pool_retry_after - now)}s"
                            )
                        try:
                            self._pool = mysql.connector.pooling.MySQLConnectionPool(
                                pool_name=self.pool_name,
                                pool_size=self.pool_size,
                                pool_reset_session=True,
                                **self.db_config
                            )
                            self.log.info("MySQL connection pool created successfully")
                        except mysql.connector.Error as e:
                            self._pool_retry_after = time.time() + 30
                            self.log.error(f"Failed to create MySQL pool: {e} — retrying in 30s")
                            raise

            conn = self._pool.get_connection()
            yield conn
        except mysql.connector.Error as e:
            self.log.error(f"Database connection error: {e}")
            if conn:
                conn.rollback()
            raise
        finally:
            if conn and conn.is_connected():
                conn.close()
                self.log.debug("Database connection closed")


# ===========================================================================
# SECTION COLOURS
# ===========================================================================
class SectionColorMap(dict):
    """Exact SECTION -> colorized string, with a prefix fallback so families
    that all share one color don't need to be listed individually."""
    PREFIX_COLORS = (
        ("X264", "02"),
        ("X265", "11"),
    )

    def get(self, key, default=None):
        if key in self:
            return dict.get(self, key)
        for prefix, color in self.PREFIX_COLORS:
            if key.startswith(prefix):
                return f"\003{color}{key}\003"
        return default


SECTION_COLORS = {
    # PRE / SCENENOTiCE
    "PRE": "\00304PRE\003",
    "SPAM": "\00304SPAM\003",
    "SCENENOTiCE": "\00304SCENENOTiCE\003",
    # APPS / 0DAY
    "APPS": "\00304APPS\003",
    "0DAY": "\003040DAY\003",
    # MUSIC
    "MP3": "\00310MP3\003",
    "MP3-WEB": "\00310MP3-WEB\003",
    "FLAC": "\00310FLAC\003",
    "FLAC-WEB": "\00310FLAC\003",
    "FLACFR": "\00310FLAC-FR\003",
    "ABOOK": "\00310ABOOK\003",
    "MVID": "\00310MVID\003",
    "MViD": "\00310MVID\003",
    "MDVDR": "\00310MDVDR\003",
    "MBLURAY": "\00310MBLURAY\003",
    # TV
    "TV-UHD-PL": "\00306TV-UHD-PL\003",
    "TV-UHD-DE": "\00306TV-UHD-DE\003",
    "TV-UHD-IT": "\00306TV-UHD-IT\003",
    "TV-UHD-FR": "\00306TV-UHD-FR\003",
    "TV-UHD-CZ": "\00306TV-UHD-CZ\003",
    "TV-UHD-NL": "\00306TV-UHD-NL\003",
    "TV-UHD-ES": "\00306TV-UHD-ES\003",

    "TV-HD-NL": "\00306TV-HD-NL\003",
    "TV-HD-IT": "\00306TV-HD-IT\003",
    "TV-HD-PL": "\00306TV-HD-PL\003",
    "TV-HD-FR": "\00306TV-HD-FR\003",
    "TV-HD-DE": "\00306TV-HD-DE\003",
    "TV-HD-CZ": "\00306TV-HD-CZ\003",
    "TV-HD-SP": "\00306TV-HD-SP\003",
    "TV-HD-ES": "\00306TV-HD-ES\003",

    "TV-SD-NL": "\00306TV-SD-NL\003",
    "TV-SD-IT": "\00306TV-SD-IT\003",
    "TV-SD-PL": "\00306TV-SD-PL\003",
    "TV-SD-FR": "\00306TV-SD-FR\003",
    "TV-SD-DE": "\00306TV-SD-DE\003",
    "TV-SD-CZ": "\00306TV-SD-CZ\003",
    "TV-SD-SP": "\00306TV-SD-SP\003",
    "TV-SD-ES": "\00306TV-SD-ES\003",

    "TV": "\00306TV\003",
    "TV-XVID": "\00306TV-XVID\003",
    "TV-SDRiP": "\00306TV-SDRiP\003",
    "TV-SD": "\00306TV-SD\003",
    "TV-SD-X264": "\00306TV-SD-X264\003",
    "TV-UHD": "\00306TV-UHD\003",
    "TV-UHDRiP": "\00306TV-UHDRiP\003",
    "TV-HD": "\00306TV-HD\003",
    "TV-HDRiP": "\00306TV-HDRiP\003",
    "TV-HD-NORDiC": "\00306TV-HD-NORDiC\003",
    "TV-UHD-NORDiC": "\00306TV-UHD-NORDiC\003",
    "TV-2160P-IT": "\00306TV-UHD-FR\003",
    "TV-2160P-PL": "\00306TV-UHD-PL\003",
    "TV-720P-PL": "\00306TV-HD-PL\003",
    "X264-HD-720P": "\00306TV-HD\003",
    "TV-2160P": "\00306TV-UHD\003",
    "TV-1080P": "\00306TV-HD\003",
    "TV-1080P-FR": "\00306TV-HD-FR\003",
    "TV-720P-FR": "\00306TV-HD-FR\003",
    "TV-1080P-PL": "\00306TV-HD-PL\003",
    # XVID
    "XVID": "\00306XVID\003",
    # XXX
    "XXX": "\00313XXX\003",
    "XXX-0DAY": "\00313XXX-0DAY\003",
    "XXX-iMAGESET": "\00313XXX-iMAGESET\003",
    "XXX-IMAGESET": "\00313XXX-IMAGESET\003",
    # DVDR
    "DVDR": "\0035DVDR\003",
    "DVDR-DE": "\0035DVDR-DE\003",
    # X264
    "X264-HD-1080P-DE": "\00302X264-HD-DE\003",
    # BLURAY
    "BLURAY-AVC": "\00312BLURAY\003",
    "BLURAY": "\00312BLURAY\003",
    "BLURAY-UHD": "\00312BLURAY-UHD\003",
    "BLURAY-FULL": "\00312BLURAY\003",
    "BLURAY-FULL-DE": "\00312BLURAY-FULL-DE\003",
    "BLURAY-FULL-SP": "\00312BLURAY-FULL-SP\003",
    "BLURAY-FULL-FR": "\00312BLURAY-FULL-SP\003",
    # ANiME
    "ANiME": "\00306ANiME\003",
    # SPORT
    "SPORTS": "\00314SPORTS\003",
    # GAMES
    "GAMES": "\00307GAMES\003",
    "GAMES-0DAY": "\00307GAMES-0DAY\003",
    "DC": "\00307DC\003",
    "WII": "\00307WII\003",
    "PSX": "\00307PSX\003",
    "PSV": "\00307PSV\003",
    "PSP": "\00307PSP\003",
    "PS2": "\00307PS2\003",
    "PS3": "\00307PS3\003",
    "PS4": "\00307PS4\003",
    "PS5": "\00307PS5\003",
    "GBA": "\00307GBA\003",
    "GBC": "\00307GBC\003",
    "NGC": "\00307NGC\003",
    "NDS": "\00307NDS\003",
    "3DS": "\003073DS\003",
    "NSW": "\00307NSW\003",
    "XBOX": "\00307XBOX\003",
    "XBOX360": "\00307XBOX360\003",
    "GAMES-CONSOLE": "\00307GAMES-CONSOLE\003",
    "GAMES-NiNTENDO": "\00307GAMES-NiNTENDO\003",
    # SUBPACK
    "SUBPACK": "\00305SUBPACK\003",
    # DOX
    "GAMES-DOX": "\00314GAMES-DOX\003",
    "APPS-MOBiLE": "\00314APPS-MOBiLE\003",
    # BOOKWARE / EBOOK
    "BOOKWARE": "\00309BOOKWARE\003",
    "BOOKWARE-0DAY": "\00309BOOKWARE-0DAY\003",
    "EBOOK": "\00309EBOOK\003",
    "EBOOK-FOREIGN": "\00309EBOOK-FOREIGN\003",
}

# Release-name language word -> X264 section suffix
LANGUAGE_TAGS = {
    "german": "DE", "dutch": "NL", "flemish": "NL",
    "italian": "IT", "french": "FR", "truefrench": "FR",
    "czech": "CZ", "polish": "PL", "spanish": "ES",
    "swedish": "NORDiC", "danish": "NORDiC",
    "norwegian": "NORDiC", "finnish": "NORDiC",
}

MUSIC_SECTIONS = {
    'MP3', 'MP3-WEB', 'FLAC', 'FLAC-WEB', 'FLACFR',
    'FLAC-FR', 'ABOOK', 'MVID', 'MViD', 'MDVDR', 'MBLURAY',
}


def make_section_colors():
    """Return a fresh SectionColorMap populated with SECTION_COLORS."""
    return SectionColorMap(SECTION_COLORS)


# ===========================================================================
# FORMATTERS (pure functions)
# ===========================================================================
def human_readable_number(n):
    """Format a number with thousands separators (e.g. 12,345,678)."""
    if n is None:
        return "0"
    return f"{n:,}"


def format_unixtime(ts):
    """Return 'unixtime (YYYY-MM-DD HH:MM:SS GMT)' or the raw value if invalid."""
    try:
        dt = datetime.fromtimestamp(int(ts), tz=timezone.utc)
        return f"{ts} ({dt.strftime('%Y-%m-%d %H:%M:%S')} GMT)"
    except (ValueError, TypeError, OSError):
        return str(ts)


def format_time_ago(timestamp):
    """Return (human-readable 'x ago' string, IRC color code) for a unix ts."""
    now = time.time()
    diff = int(now - timestamp)

    if diff < 3600:
        color = "\x0303"          # Green  (< 1 hour)
    elif diff < 86400:
        color = "\x0307"          # Orange (< 1 day)
    elif diff < 604800:
        color = "\x0308"          # Yellow (< 1 week)
    elif diff < 2592000:
        color = "\x0304"          # Red    (< 1 month)
    else:
        color = "\x0313"          # Pink   (>= 1 month)

    if diff < 60:
        time_str = f"{diff} second{'s' if diff != 1 else ''} ago"
    elif diff < 3600:
        minutes = diff // 60
        time_str = f"{minutes} minute{'s' if minutes != 1 else ''} ago"
    elif diff < 86400:
        hours = diff // 3600
        time_str = f"{hours} hour{'s' if hours != 1 else ''} ago"
    elif diff < 2592000:
        days = diff // 86400
        time_str = f"{days} day{'s' if days != 1 else ''} ago"
    else:
        total_seconds = diff
        years = total_seconds // (365 * 24 * 3600)
        remaining_seconds = total_seconds % (365 * 24 * 3600)
        months = remaining_seconds // (30 * 24 * 3600)
        remaining_seconds %= (30 * 24 * 3600)
        days = remaining_seconds // (24 * 3600)
        remaining_seconds %= (24 * 3600)
        hours = remaining_seconds // 3600
        remaining_seconds %= 3600
        minutes = remaining_seconds // 60
        seconds = remaining_seconds % 60

        components = []
        if years > 0:
            components.append(f"{years} year{'s' if years != 1 else ''}")
        if months > 0:
            components.append(f"{months} month{'s' if months != 1 else ''}")
        if days > 0:
            components.append(f"{days} day{'s' if days != 1 else ''}")
        if hours > 0:
            components.append(f"{hours} hour{'s' if hours != 1 else ''}")
        if minutes > 0:
            components.append(f"{minutes} minute{'s' if minutes != 1 else ''}")
        if seconds > 0 or not components:
            components.append(f"{seconds} second{'s' if seconds != 1 else ''}")
        time_str = ' '.join(components) + ' ago'

    return time_str, color


def parse_date_filter(s):
    """YYYY / YYYY-MM / YYYY-MM-DD -> (start_epoch, end_epoch) UTC, or None."""
    try:
        parts = s.split('-')
        if len(parts) == 1:
            y = int(parts[0])
            start = datetime(y, 1, 1, tzinfo=timezone.utc)
            end = datetime(y + 1, 1, 1, tzinfo=timezone.utc)
        elif len(parts) == 2:
            y, m = int(parts[0]), int(parts[1])
            start = datetime(y, m, 1, tzinfo=timezone.utc)
            end = (datetime(y + 1, 1, 1, tzinfo=timezone.utc) if m == 12
                   else datetime(y, m + 1, 1, tzinfo=timezone.utc))
        elif len(parts) == 3:
            y, m, d = int(parts[0]), int(parts[1]), int(parts[2])
            start = datetime(y, m, d, tzinfo=timezone.utc)
            end = start + timedelta(days=1)
        else:
            return None
        return int(start.timestamp()), int(end.timestamp())
    except (ValueError, OverflowError):
        return None


# ===========================================================================
# srrdb / tinyurl LINK HELPERS
# ===========================================================================
class LinkHelper:
    """NFO/SFV/SRR lookups against srrdb + TinyURL shortening, with small
    thread-safe LRU caches. Used by the query bot for +pre / +dupe output."""

    def __init__(self, log, cache_maxsize=50):
        self.log = log
        self.session = requests.Session()
        self.cache_maxsize = cache_maxsize
        self.nfo_cache = OrderedDict()
        self.srr_cache = OrderedDict()
        self.nfo_cache_lock = threading.Lock()
        self.srr_cache_lock = threading.Lock()
        self._url_cache = {}   # successful shortenings only

    def get_cached_content(self, url):
        """Cached HTTP GET with size-bounded, thread-safe LRU behaviour."""
        with self.nfo_cache_lock:
            if url in self.nfo_cache:
                content = self.nfo_cache.pop(url)
                self.nfo_cache[url] = content
                return content
        try:
            response = self.session.get(url, timeout=5)
            content = response.text if response.status_code == 200 else None
            with self.nfo_cache_lock:
                if len(self.nfo_cache) >= self.cache_maxsize:
                    self.nfo_cache.popitem(last=False)
                self.nfo_cache[url] = content
            return content
        except Exception:
            return None

    def shorten_url(self, long_url):
        """Shorten via TinyURL; cache successes only, return long_url on failure."""
        if long_url in self._url_cache:
            return self._url_cache[long_url]
        try:
            tinyurl_api = f"https://tinyurl.com/api-create.php?url={long_url}"
            response = self.session.get(tinyurl_api, timeout=5)
            if response.status_code == 200 and response.text.startswith('http'):
                shortened = response.text.strip()
                if 'tinyurl.com' in shortened and shortened != long_url:
                    self._url_cache[long_url] = shortened
                    if len(self._url_cache) > 100:
                        oldest_key = next(iter(self._url_cache))
                        self._url_cache.pop(oldest_key)
                    return shortened
            self.log.warning(f"URL shortening failed for {long_url}: status={response.status_code}")
            return long_url
        except Exception as e:
            self.log.warning(f"URL shortening exception for {long_url}: {e}")
            return long_url

    def get_nfo_sfv_from_srrdb(self, releasename):
        """Single srrdb API call returning both NFO and SFV display strings."""
        url = f"https://api.srrdb.com/v1/nfo/{releasename}"
        content = self.get_cached_content(url)
        if content:
            try:
                data = json.loads(content)
                if data.get('nfolink'):
                    nfo_url = data['nfolink'][0]
                    sfv_url = nfo_url.replace('.nfo', '.sfv')
                    return (
                        f"[ \x033NFO\x03: {self.shorten_url(nfo_url)} ] ",
                        f"[ \x033SFV\x03: {self.shorten_url(sfv_url)} ] "
                    )
            except (json.JSONDecodeError, KeyError, IndexError):
                pass
        return "[ \x0305NFO\x03 ]", "[ \x0305SFV\x03 ]"

    def get_srr_from_srrdb(self, releasename):
        """Cached SRR existence check (HEAD) returning a display string."""
        url = f"https://www.srrdb.com/download/srr/{releasename}"
        with self.srr_cache_lock:
            if url in self.srr_cache:
                exists = self.srr_cache.pop(url)
                self.srr_cache[url] = exists
                if exists:
                    return f"[ \x033SRR\x03: {self.shorten_url(url)} ] "
                return f"[ \x0305SRR\x03 ]"
        try:
            response = self.session.head(url, timeout=5, allow_redirects=True)
            exists = response.status_code == 200
            with self.srr_cache_lock:
                if len(self.srr_cache) >= self.cache_maxsize:
                    self.srr_cache.popitem(last=False)
                self.srr_cache[url] = exists
            if exists:
                return f"[ \x033SRR\x03: {self.shorten_url(url)} ] "
            return f"[ \x0305SRR\x03 ]"
        except Exception as e:
            self.log.error(f"Error checking SRR: {e}")
            return f"[ \x0305SRR\x03 ]"

    def get_all_links(self, releasename):
        """Get NFO, SFV, and SRR display strings synchronously."""
        nfo_text, sfv_text = self.get_nfo_sfv_from_srrdb(releasename)
        srr_text = self.get_srr_from_srrdb(releasename)
        return nfo_text, sfv_text, srr_text
