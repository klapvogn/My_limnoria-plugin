###
# PreDBIngest — ingest / announce half of the old PreDBSQL plugin.
#
# Runs the write-heavy, CPU-heavy, high-announce-volume work that nobody is
# waiting on interactively:
#   - !addpre / !addinfo / !addurl / !gn and the !-nuke handlers
#   - all channel announcements (PRE / INFO / URL / GENRE / nuke status)
#   - the zenet genre/url/info listener + fuzzy matching
#   - background IMDb/TMDb URL fetching and Discogs lookups
#   - the pending-URL queue machinery
#   - the in-memory stats/pending admin commands (they read THIS process's
#     counters, so they must live here)
#
# Run this on its own Limnoria instance / its own ZNC connection, separate
# from PreDBQuery, so the pre firehose can't starve interactive commands.
###

import os
import re
import time
import json
import queue
import threading
import functools
import urllib.request
import urllib.parse
from urllib.parse import quote
from pathlib import Path
from difflib import SequenceMatcher
from concurrent.futures import ThreadPoolExecutor

import requests
import mysql.connector
from mysql.connector import Error

import supybot.world as world
import supybot.ircmsgs as ircmsgs
import supybot.callbacks as callbacks
import supybot.commands as commands
from supybot.commands import wrap, optional

from dotenv import load_dotenv

from predb_common import (
    build_db_config, Database, make_section_colors,
    LANGUAGE_TAGS, MUSIC_SECTIONS,
    format_time_ago, format_unixtime, human_readable_number,
)

# Load .env from the plugin directory
plugin_dir = Path(__file__).parent
load_dotenv(dotenv_path=plugin_dir / '.env')


# ====================
# DISCOGS RATE LIMITER
# ====================
class DiscogsRateLimiter:
    """Thread-safe rate limiter for Discogs API calls (default 25/min)."""

    def __init__(self, calls_per_minute=25):
        self.calls_per_minute = calls_per_minute
        self.calls = []
        self.condition = threading.Condition()

    def wait_if_needed(self):
        with self.condition:
            now = time.time()
            cutoff = now - 60
            self.calls = [t for t in self.calls if t > cutoff]
            if len(self.calls) >= self.calls_per_minute:
                sleep_time = 60 - (now - self.calls[0])
                if sleep_time > 0:
                    self.condition.wait(timeout=sleep_time)
                    now = time.time()
                    cutoff = now - 60
                    self.calls = [t for t in self.calls if t > cutoff]
            self.calls.append(time.time())


class PreDBIngest(callbacks.Plugin):
    """Ingest + announce half of PreDBSQL."""

    LANGUAGE_TAGS = LANGUAGE_TAGS
    MUSIC_SECTIONS = MUSIC_SECTIONS

    # ── zenet genre listener ─────────────────────────────────────────
    ZENET_NETWORK = "zenet"
    ZENET_ANNOUNCER = "TheAnnouncer"
    GENRE_THRESHOLD = 0.88
    GENRE_WAIT_TIMES = [10, 20, 30, 40, 50]
    GENRE_INITIAL_WAIT = 60

    GENRE_ANNOUNCE_RE = re.compile(r'\(GENRE\)\s+\((.+)\)\s+\((?:\x03\d{0,2})?([^)]+)\)')
    URL_ANNOUNCE_RE = re.compile(r'\(URL\)\s+\((.+)\)\s+\((?:\x03\d{0,2})?(https?://[^)]+)\)')
    INFO_ANNOUNCE_RE = re.compile(r'\(INFO\)\s+\((.+)\)\s+\((?:\x03\d{0,2})?(\d+)\s+Files\)\s+\((?:\x03\d{0,2})?(\d+)\s+MB\)')
    COLOR_CODE_RE = re.compile(r'\x03\d{0,2}')

    # ================
    # DECORATORS
    # ================
    @staticmethod
    def admin_only(func):
        """Restrict a command to the configured adminNick."""
        @functools.wraps(func)
        def wrapper(self, irc, msg, args, *rest):
            if msg.nick != self.registryValue('adminNick'):
                irc.reply("Error: You do not have permission to use this command.")
                return
            return func(self, irc, msg, args, *rest)
        return wrapper

    @staticmethod
    def authorized_only(allowed_nicks):
        """Restrict a command to a set of authorized nicks."""
        def decorator(func):
            @functools.wraps(func)
            def wrapper(self, irc, msg, args, *rest):
                if msg.nick not in allowed_nicks:
                    irc.reply("Error: You do not have permission to use this command.")
                    return
                return func(self, irc, msg, args, *rest)
            return wrapper
        return decorator

    def __init__(self, irc):
        super().__init__(irc)
        self.log = world.log
        self.section_colors = make_section_colors()

        self.discogs_limiter = DiscogsRateLimiter(calls_per_minute=25)
        self.target_irc_state = None
        self.session = requests.Session()
        self._last_memory_check = time.time()

        # Pending URL queue for releases that don't exist yet
        self.pending_urls = queue.Queue()
        self.pending_urls_lock = threading.Lock()
        self.pending_urls_cache = {}

        # Discogs credentials
        self.discogs_token = os.getenv('DISCOGS_TOKEN')
        if self.discogs_token:
            self.log.info("Discogs API token loaded")
        else:
            self.log.warning("DISCOGS_TOKEN not found in environment - Discogs lookups disabled")

        # IMDb / TMDb
        self.imdb_search_url = "https://v2.sg.media-imdb.com/suggests/{prefix}/{query}.json"
        self.tmdb_api_key = os.getenv("TMDB_API_KEY", "")
        self.tmdb_search_url = "https://api.themoviedb.org/3/search/movie"
        self.tmdb_tv_search_url = "https://api.themoviedb.org/3/search/tv"

        self.url_fetch_stats = {'attempted': 0, 'succeeded': 0, 'failed': 0}
        self.url_stats = {'immediate_success': 0, 'queued': 0,
                          'delayed_success': 0, 'failed': 0}

        # Database (own pool for this process)
        self.db = Database(build_db_config(), self.log, pool_size=15)

        self.nuke_handlers = {
            'nuke':     {'type': '1', 'check': '1', 'name': 'nuke',     'pending_cmd': 'newnukes'},
            'unnuke':   {'type': '2', 'check': '2', 'name': 'unnuke',   'pending_cmd': 'newunnukes'},
            'modnuke':  {'type': '3', 'check': '3', 'name': 'modnuke',  'pending_cmd': 'newmodnukes'},
            'delpre':   {'type': '4', 'check': '4', 'name': 'delpre',   'pending_cmd': 'newdelpres'},
            'undelpre': {'type': '5', 'check': '5', 'name': 'undelpre', 'pending_cmd': 'newundelpres'},
        }

        # Load pending URLs from DB on startup
        self._load_pending_urls_from_db()

        # Pending URL processor thread
        self.pending_processor_thread = threading.Thread(
            target=self._process_pending_urls, daemon=True, name="pending_urls_processor"
        )
        self.pending_processor_thread.start()

        # Command handling pool
        self.thread_pool = ThreadPoolExecutor(max_workers=6, thread_name_prefix='predb_worker')
        # Slow background URL / Discogs fetches
        self.url_pool = ThreadPoolExecutor(max_workers=4, thread_name_prefix='predb_url')
        # zenet genre workers — CPU-bound (SequenceMatcher); keep this LOW so it
        # can't GIL-starve this process's own announce flush during bursts.
        self.genre_pool = ThreadPoolExecutor(max_workers=2, thread_name_prefix='predb_genre')

        # Legacy release-match cache (kept for the throttled cleanup path)
        self.release_cache = {}
        self.cache_ttl = 300
        self.cache_timestamps = {}

        # Command handlers — ingest side only
        self.command_handlers = {
            "!addpre": self.handle_addpre,
            "!gn": self.handle_addgenre,
            "!addurl": self.handle_addurl,
            "!info": self.handle_addinfo,
            "!nuke": self.handle_addnuke,
            "!unnuke": self.handle_addunnuke,
            "!modnuke": self.handle_addmodnuke,
            "!delpre": self.handle_adddelpre,
            "!undelpre": self.handle_addundelpre,
        }

    # ---- shared-helper delegates (keep call sites unchanged) ----
    def db_connection(self):
        return self.db.connection()

    def format_time_ago(self, ts):
        return format_time_ago(ts)

    def format_unixtime(self, ts):
        return format_unixtime(ts)

    def human_readable_number(self, n):
        return human_readable_number(n)

    # =============
    # DISCOGS CMDS
    # =============
    def discogs(self, irc, msg, args, releasename):
        """<releasename> - Search Discogs for a music release and update its URL."""
        if not releasename:
            irc.reply("Usage: +discogs <releasename>")
            return
        if not getattr(self, 'discogs_token', None):
            irc.reply("⚠ Discogs API token not configured. Add DISCOGS_TOKEN to .env file.")
            return
        try:
            with self.db_connection() as conn:
                cursor = conn.cursor()
                cursor.execute(
                    "SELECT section, url FROM releases WHERE releasename = %s",
                    (releasename,)
                )
                result = cursor.fetchone()
                if not result:
                    irc.reply(f"Release '{releasename}' not found in database")
                    return
                section, current_url = result
                if section not in self.MUSIC_SECTIONS:
                    irc.reply(f"Release is in section '{section}', not a music section")
                    return
                if current_url:
                    irc.reply(f"Release already has URL: {current_url} - Searching anyway...")
        except Exception as e:
            self.log.error(f"Error checking release: {e}")
            irc.reply("Database error while checking release")
            return

        irc.reply(f"🔍 Searching Discogs API for: {releasename}")

        def lookup_thread():
            url, message = self._process_discogs_lookup(releasename, announce_irc=irc)
            irc.reply(f"✓ {message}" if url else f"✗ {message}")

        threading.Thread(target=lookup_thread, daemon=True).start()

    discogs = wrap(discogs, ['text'])

    def autodiscogs(self, irc, msg, args, enable_disable):
        """<on|off> - Enable or disable automatic Discogs lookup for new music."""
        if not enable_disable or enable_disable.lower() not in ['on', 'off']:
            current = "enabled" if self.registryValue('autoDiscogs') else "disabled"
            irc.reply(f"Automatic Discogs lookup is currently {current}. Usage: +autodiscogs <on|off>")
            return
        new_value = (enable_disable.lower() == 'on')
        self.setRegistryValue('autoDiscogs', new_value)
        status = "enabled" if new_value else "disabled"
        irc.reply(f"✓ Automatic Discogs lookup {status}")
        self.log.info(f"Automatic Discogs lookup {status}")

    autodiscogs = wrap(autodiscogs, ['text'])

    # ==========================================
    # AUTO URL FETCHER (IMDb / TMDb)
    # ==========================================
    def parse_release_name(self, releasename):
        """Extract clean title, year, and type from a scene release name."""
        main = releasename.rsplit('-', 1)[0] if '-' in releasename else releasename
        tv_patterns = [
            (r'^(.*?)\.[Ss](\d{1,2})[Ee](\d{1,2})', 'tv_season_episode'),
            (r'^(.*?)\.(\d{1,2})x(\d{1,2})', 'tv_season_episode'),
            (r'^(.*?)\.S(\d{1,2})D(\d{1,2})', 'tv_season_disc'),
            (r'^(.*?)\.Complete\.S(\d{1,2})', 'tv_complete_season'),
            (r'^(.*?)\.Season\.(\d{1,2})', 'tv_season'),
        ]
        for pattern, tv_type in tv_patterns:
            match = re.match(pattern, main, re.IGNORECASE)
            if match:
                return {'type': 'tv',
                        'title': match.group(1).replace('.', ' ').strip(),
                        'season': match.group(2), 'year': None, 'tv_type': tv_type}
        movie_match = re.match(r'^(.*?)\.(\d{4})\.', main)
        if movie_match:
            return {'type': 'movie',
                    'title': movie_match.group(1).replace('.', ' ').strip(),
                    'year': movie_match.group(2), 'season': None}
        return {'type': 'unknown',
                'title': main.split('.')[0].replace('.', ' ').strip(),
                'year': None, 'season': None}

    def fetch_imdb_url(self, title, year=None):
        """Fetch an IMDb URL via IMDb's suggestion API (no key needed)."""
        try:
            search_title = re.sub(r'[^\w\s]', '', title).lower().strip()
            if not search_title:
                return None
            prefix = search_title[0] if search_title[0].isalnum() else 't'
            query = quote(search_title.replace(' ', '_'))
            url = self.imdb_search_url.format(prefix=prefix, query=query)
            response = self.session.get(url, timeout=5)
            if response.status_code != 200:
                return None
            text = response.text
            if '(' not in text or not text.endswith(')'):
                return None
            data = json.loads(text[text.find('(') + 1:-1])
            results = data.get('d', [])
            if not results:
                return None
            if year:
                for item in results:
                    if str(item.get('y', '')) == year:
                        imdb_id = item.get('id')
                        if imdb_id and imdb_id.startswith('tt'):
                            return f"https://www.imdb.com/title/{imdb_id}/"
            imdb_id = results[0].get('id')
            if imdb_id and imdb_id.startswith('tt'):
                return f"https://www.imdb.com/title/{imdb_id}/"
        except Exception as e:
            self.log.debug(f"IMDb fetch error for '{title}': {e}")
        return None

    def fetch_tmdb_movie_url(self, title, year=None):
        """Fetch a TMDb movie URL (requires API key)."""
        if not self.tmdb_api_key:
            return None
        try:
            params = {'api_key': self.tmdb_api_key, 'query': title, 'page': 1}
            if year:
                params['year'] = year
            response = self.session.get(self.tmdb_search_url, params=params, timeout=5)
            data = response.json()
            if data.get('results'):
                return f"https://www.themoviedb.org/movie/{data['results'][0]['id']}"
        except Exception as e:
            self.log.debug(f"TMDb movie fetch error for '{title}': {e}")
        return None

    def fetch_tmdb_tv_url(self, title, season=None):
        """Fetch a TMDb TV URL (requires API key)."""
        if not self.tmdb_api_key:
            return None
        try:
            params = {'api_key': self.tmdb_api_key, 'query': title, 'page': 1}
            response = self.session.get(self.tmdb_tv_search_url, params=params, timeout=5)
            data = response.json()
            if data.get('results'):
                return f"https://www.themoviedb.org/tv/{data['results'][0]['id']}"
        except Exception as e:
            self.log.debug(f"TMDb TV fetch error for '{title}': {e}")
        return None

    def auto_fetch_url(self, releasename):
        """Auto-fetch a URL for a release name across IMDb/TMDb."""
        self.url_fetch_stats['attempted'] += 1
        parsed = self.parse_release_name(releasename)
        url = None
        if parsed['type'] == 'movie':
            url = self.fetch_imdb_url(parsed['title'], parsed.get('year'))
            if not url and self.tmdb_api_key:
                url = self.fetch_tmdb_movie_url(parsed['title'], parsed.get('year'))
        elif parsed['type'] == 'tv':
            if self.tmdb_api_key:
                url = self.fetch_tmdb_tv_url(parsed['title'], parsed.get('season'))
            if not url:
                url = self.fetch_imdb_url(parsed['title'])
        else:
            url = self.fetch_imdb_url(parsed['title'])
        if url:
            self.url_fetch_stats['succeeded'] += 1
            self.log.info(f"✓ Found URL for {releasename}: {url}")
        else:
            self.url_fetch_stats['failed'] += 1
            self.log.debug(f"✗ No URL found for {releasename}")
        return url

    def _background_url_fetch(self, releasename):
        """Background task to fetch + store a URL after a release is announced."""
        try:
            time.sleep(2)
            with self.db_connection() as conn:
                cursor = conn.cursor()
                cursor.execute("SELECT section FROM releases WHERE releasename = %s", (releasename,))
                section_result = cursor.fetchone()
                if section_result:
                    section = section_result[0]
                    skip_sections = {
                        'MP3', 'MP3-WEB', 'FLAC', 'FLAC-WEB', 'FLACFR',
                        'FLAC-FR', 'ABOOK', 'MVID', 'MViD', 'MDVDR', 'MBLURAY',
                        'GAMES', 'GAMES-0DAY', 'DC', 'WII', 'PSX', 'PSV', 'PSP',
                        'PS2', 'PS3', 'PS4', 'PS5', 'GBA', 'GBC', 'NGC', 'NDS', '3DS',
                        'NSW', 'XBOX', 'XBOX360', 'GAMES-CONSOLE', 'GAMES-NiNTENDO',
                        'EBOOK', 'BOOKWARE', 'BOOKWARE-0DAY', 'EBOOK-FOREIGN',
                        'APPS', '0DAY', 'SPORTS', 'GAMES-DOX', 'APPS-MOBiLE', 'XXX',
                    }
                    if section in skip_sections:
                        self.log.info(f"Skipping auto URL fetch for {section} release: {releasename}")
                        return

            url = self.auto_fetch_url(releasename)
            if not url:
                return

            with self.db_connection() as conn:
                cursor = conn.cursor()
                cursor.execute("SELECT url FROM releases WHERE releasename = %s", (releasename,))
                result = cursor.fetchone()
                if result:
                    if not result[0]:
                        cursor.execute(
                            "UPDATE releases SET url = %s WHERE releasename = %s",
                            (url, releasename),
                        )
                        conn.commit()
                        self.log.info(f"✓ Background URL updated for {releasename}")
                        for irc in world.ircs:
                            if self._is_irc_connected(irc):
                                self.announce_url(irc, releasename, url)
                                break
                    else:
                        self.log.debug(f"URL already exists for {releasename}, skipping")
        except Exception as e:
            self.log.error(f"Background URL fetch error for {releasename}: {e}")

    def _background_discogs_lookup(self, releasename, irc=None):
        """Background worker for Discogs URL lookup."""
        try:
            self.log.info(f"Starting Discogs lookup for: {releasename}")
            url, message = self._process_discogs_lookup(releasename, announce_irc=irc)
            if url:
                self.log.info(f"✓ Auto-Discogs SUCCESS: {message} - {url}")
            else:
                self.log.warning(f"✗ Auto-Discogs FAILED: {message}")
        except Exception as e:
            self.log.error(f"Error in auto Discogs lookup for {releasename}: {e}", exc_info=True)

    # =================
    # URL FETCHER STATS
    # =================
    def urlfetchstats(self, irc, msg, args):
        """Show URL fetcher statistics."""
        stats = self.url_fetch_stats
        total = stats['attempted']
        if total > 0:
            rate = (stats['succeeded'] / total) * 100
            irc.reply(
                f"[ URL Fetcher Stats ] [ Attempted: {stats['attempted']} ] "
                f"[ Succeeded: \x0303{stats['succeeded']}\x03 ] "
                f"[ Failed: \x0304{stats['failed']}\x03 ] [ Success Rate: {rate:.1f}% ]"
            )
        else:
            irc.reply("[ URL Fetcher Stats ] No fetches attempted yet")

    urlfetchstats = commands.wrap(urlfetchstats, [])

    def fetchmissingurls(self, irc, msg, args, limit=None):
        """[<limit>] - Manually fetch URLs for releases without them."""
        if not limit:
            limit = 10
        limit = min(max(limit, 1), 50)
        try:
            with self.db_connection() as conn:
                cursor = conn.cursor()
                cursor.execute("""
                    SELECT releasename FROM releases
                    WHERE url IS NULL OR url = ''
                    ORDER BY unixtime DESC LIMIT %s
                """, (limit,))
                releases = cursor.fetchall()
                if not releases:
                    irc.reply("No releases missing URLs")
                    return
                irc.reply(f"Fetching URLs for {len(releases)} releases...")
                for (releasename,) in releases:
                    self.url_pool.submit(self._background_url_fetch, releasename)
                    time.sleep(0.5)
                irc.reply(f"Queued {len(releases)} URL fetches (background processing)")
        except Exception as e:
            self.log.error(f"Fetch missing URLs error: {e}")
            irc.reply(f"Error: {e}")

    fetchmissingurls = commands.wrap(fetchmissingurls, [optional('int')])

    # ==================
    # COMMAND DISPATCH
    # ==================
    def _process_command(self, text):
        """Route a '!' command line to its handler."""
        for cmd_prefix, handler in self.command_handlers.items():
            if text.startswith(cmd_prefix):
                args = text.split()[1:]
                min_args = 3 if cmd_prefix in ["!info", "!nuke", "!delpre",
                                               "!undelpre", "!modnuke", "!unnuke"] else 2
                if len(args) >= min_args:
                    handler(self.irc, self.msg, args)
                else:
                    self.log.info(f"Not enough args for {cmd_prefix}: {len(args)}")
                return True
        self.log.info("No command handler matched")
        return False

    # ============
    # PENDING URLS
    # ============
    def _check_and_process_pending_url_sync(self, conn, releasename):
        """Apply a pending URL within the same transaction during addpre."""
        try:
            cursor = conn.cursor()
            cursor.execute("SELECT url FROM pending_urls WHERE releasename = %s", (releasename,))
            result = cursor.fetchone()
            if result:
                url = result[0]
                cursor.execute("UPDATE releases SET url = %s WHERE releasename = %s", (url, releasename))
                cursor.execute("DELETE FROM pending_urls WHERE releasename = %s", (releasename,))
                with self.pending_urls_lock:
                    self.pending_urls_cache.pop(releasename, None)
                self.log.info(f"✓ Processed pending URL for {releasename} during addpre")
                self.url_stats['delayed_success'] += 1
        except Exception as e:
            self.log.error(f"Error processing pending URL sync for {releasename}: {e}")

    def _load_pending_urls_from_db(self):
        """Load pending URLs from DB on startup."""
        try:
            with self.db_connection() as conn:
                cursor = conn.cursor()
                cursor.execute("""
                    SELECT COUNT(*) FROM information_schema.tables
                    WHERE table_schema = %s AND table_name = 'pending_urls'
                """, (self.db.db_config['database'],))
                if cursor.fetchone()[0] == 0:
                    self.log.warning("pending_urls table does not exist, skipping load")
                    return
                cursor.execute("SELECT * FROM pending_urls")
                results = cursor.fetchall()
                for row in results:
                    releasename = row[1]
                    entry = {'releasename': releasename, 'url': row[2],
                             'attempt_count': row[3], 'max_attempts': row[4],
                             'retry_delay': row[5], 'timestamp': row[6]}
                    with self.pending_urls_lock:
                        self.pending_urls_cache[releasename] = entry
                        self.pending_urls.put(entry.copy())
                self.log.info(f"Loaded {len(results)} pending URLs from database")
        except Exception as e:
            self.log.error(f"Error loading pending URLs from DB: {e}")

    def _add_to_pending_queue_db(self, entry):
        """Persist a pending URL to the DB and in-memory queue."""
        try:
            with self.db_connection() as conn:
                cursor = conn.cursor()
                cursor.execute("""
                    INSERT INTO pending_urls
                    (releasename, url, attempt_count, max_attempts, retry_delay, timestamp)
                    VALUES (%s, %s, %s, %s, %s, %s)
                    ON DUPLICATE KEY UPDATE
                    url = VALUES(url), attempt_count = VALUES(attempt_count),
                    timestamp = VALUES(timestamp)
                """, (entry['releasename'], entry['url'], entry['attempt_count'],
                      entry['max_attempts'], entry['retry_delay'], entry['timestamp']))
                conn.commit()
                with self.pending_urls_lock:
                    self.pending_urls_cache[entry['releasename']] = entry
                    self.pending_urls.put(entry.copy())
                return True
        except Exception as e:
            self.log.error(f"Error adding to pending queue DB: {e}")
            return False

    def _remove_from_pending_db(self, releasename):
        """Remove a pending URL from the DB and cache."""
        try:
            with self.db_connection() as conn:
                cursor = conn.cursor()
                cursor.execute("DELETE FROM pending_urls WHERE releasename = %s", (releasename,))
                conn.commit()
                with self.pending_urls_lock:
                    self.pending_urls_cache.pop(releasename, None)
                return True
        except Exception as e:
            self.log.error(f"Error removing from pending DB: {e}")
            return False

    def _update_pending_attempt_count(self, releasename, attempt_count):
        """Update a pending URL's attempt count in the DB."""
        try:
            with self.db_connection() as conn:
                cursor = conn.cursor()
                cursor.execute("""
                    UPDATE pending_urls SET attempt_count = %s, timestamp = %s
                    WHERE releasename = %s
                """, (attempt_count, time.time(), releasename))
                conn.commit()
                return True
        except Exception as e:
            self.log.error(f"Error updating attempt count for {releasename}: {e}")
            return False

    def _process_pending_urls(self):
        """Background thread to process pending URLs."""
        while True:
            try:
                pending_entry = self.pending_urls.get(timeout=5)
                releasename = pending_entry['releasename']
                url = pending_entry['url']
                attempt_count = pending_entry['attempt_count']
                max_attempts = pending_entry['max_attempts']
                retry_delay = pending_entry['retry_delay']
                timestamp = pending_entry.get('timestamp', time.time())

                if time.time() - timestamp > 86400:
                    self.log.warning(f"TTL expired for {releasename}, removing from queue")
                    self.url_stats['failed'] += 1
                    self._remove_from_pending_db(releasename)
                    continue
                if attempt_count >= max_attempts:
                    self.log.warning(f"Max retries reached for {releasename}, removing from queue")
                    self.url_stats['failed'] += 1
                    self._remove_from_pending_db(releasename)
                    continue

                try:
                    with self.db_connection() as conn:
                        cursor = conn.cursor()
                        cursor.execute("SELECT releasename FROM releases WHERE releasename = %s", (releasename,))
                        if cursor.fetchone():
                            cursor.execute("UPDATE releases SET url = %s WHERE releasename = %s", (url, releasename))
                            conn.commit()
                            self.log.info(f"✓ Processed pending URL for {releasename} (attempt {attempt_count + 1})")
                            self._remove_from_pending_db(releasename)
                            self.url_stats['delayed_success'] += 1
                        else:
                            new_attempt_count = attempt_count + 1
                            if self._update_pending_attempt_count(releasename, new_attempt_count):
                                delay = retry_delay * new_attempt_count
                                pending_entry['attempt_count'] = new_attempt_count
                                pending_entry['next_retry'] = time.time() + delay
                                with self.pending_urls_lock:
                                    if releasename in self.pending_urls_cache:
                                        self.pending_urls_cache[releasename] = pending_entry
                                timer = threading.Timer(delay, self._requeue_pending_url, args=[pending_entry])
                                timer.daemon = True
                                timer.start()
                                self.log.info(f"⏱ Release {releasename} not found, retry in {delay}s "
                                              f"(attempt {new_attempt_count}/{max_attempts})")
                except Exception as e:
                    self.log.error(f"Error processing pending URL for {releasename}: {e}")
            except queue.Empty:
                continue
            except Exception as e:
                self.log.error(f"Error in pending URL processor: {e}")

    def _requeue_pending_url(self, pending_entry):
        """Requeue a pending URL after its delay (called by timer)."""
        self.pending_urls.put(pending_entry)
        self.log.debug(f"Requeued {pending_entry['releasename']} for retry")

    def _check_pending_urls_after_addpre(self, releasename):
        """Trigger immediate processing of a pending URL for a new release."""
        with self.pending_urls_lock:
            if releasename in self.pending_urls_cache:
                pending_entry = self.pending_urls_cache[releasename].copy()
                self.log.info(f"⚡ Immediate processing triggered for pending URL: {releasename}")
                self.url_pool.submit(self._process_pending_url_immediately, pending_entry)

    def _process_pending_url_immediately(self, pending_entry):
        """Process a pending URL immediately when its release is added."""
        releasename = pending_entry['releasename']
        url = pending_entry['url']
        try:
            with self.db_connection() as conn:
                cursor = conn.cursor()
                cursor.execute("SELECT releasename FROM releases WHERE releasename = %s", (releasename,))
                if cursor.fetchone():
                    cursor.execute("UPDATE releases SET url = %s WHERE releasename = %s", (url, releasename))
                    conn.commit()
                    self.log.info(f"✓ Immediately processed pending URL for {releasename}")
                    self._remove_from_pending_db(releasename)
                    self.url_stats['delayed_success'] += 1
                else:
                    self.pending_urls.put(pending_entry)
                    self.log.warning(f"Release {releasename} not found during immediate processing, requeued")
        except Exception as e:
            self.log.error(f"Error immediately processing pending URL for {releasename}: {e}")
            self.pending_urls.put(pending_entry)

    def pendingurls(self, irc, msg, args):
        """Show pending URLs waiting for releases to be added."""
        try:
            with self.db_connection() as conn:
                cursor = conn.cursor()
                cursor.execute("SELECT * FROM pending_urls ORDER BY timestamp DESC LIMIT 10")
                results = cursor.fetchall()
                if not results:
                    irc.reply("[ No pending URLs waiting for releases ]")
                    return
                irc.reply(f"PM'ing {len(results)} pending URLs to {msg.nick}")
                for row in results:
                    releasename, url = row[1], row[2]
                    attempt_count, max_attempts, timestamp = row[3], row[4], row[6]
                    time_ago_str, _ = self.format_time_ago(timestamp)
                    irc.reply(f"[ {releasename} ] → {url} "
                              f"(attempts: {attempt_count}/{max_attempts}, queued: {time_ago_str})",
                              private=True)
        except Exception as e:
            self.log.error(f"Error in pendingurls: {e}")
            irc.reply(f"Error retrieving pending URLs: {str(e)}")

    @admin_only
    def processpendingurls(self, irc, msg, args):
        """Manually process all pending URLs and match with existing releases."""
        try:
            with self.db_connection() as conn:
                cursor = conn.cursor()
                cursor.execute("SELECT releasename, url FROM pending_urls")
                pending_entries = cursor.fetchall()
                if not pending_entries:
                    irc.reply("No pending URLs to process")
                    return
                processed_count = not_found_count = error_count = 0
                irc.reply(f"Processing {len(pending_entries)} pending URLs...")
                for releasename, url in pending_entries:
                    try:
                        cursor.execute("SELECT releasename FROM releases WHERE releasename = %s", (releasename,))
                        if cursor.fetchone():
                            cursor.execute("UPDATE releases SET url = %s WHERE releasename = %s", (url, releasename))
                            cursor.execute("DELETE FROM pending_urls WHERE releasename = %s", (releasename,))
                            conn.commit()
                            with self.pending_urls_lock:
                                self.pending_urls_cache.pop(releasename, None)
                            processed_count += 1
                            self.log.info(f"Processed pending URL for {releasename}")
                            self.url_stats['delayed_success'] += 1
                        else:
                            not_found_count += 1
                    except Exception as e:
                        error_count += 1
                        self.log.error(f"Error processing {releasename}: {e}")
                irc.reply(
                    f"[ Pending URLs Processed ] "
                    f"[ Matched & Updated: \x0303{processed_count}\x03 ] "
                    f"[ Not Found: \x0307{not_found_count}\x03 ] "
                    f"[ Errors: \x0304{error_count}\x03 ]"
                )
        except mysql.connector.Error as e:
            self.log.error(f"Database error {e.errno}: {e.msg}")
            irc.reply("Database error occurred")
        except ValueError as e:
            irc.reply(f"Invalid input: {e}")

    processpendingurls = commands.wrap(processpendingurls, [])

    @admin_only
    def processpendingurlsverbose(self, irc, msg, args):
        """Manually process all pending URLs with detailed PM output."""
        try:
            with self.db_connection() as conn:
                cursor = conn.cursor()
                cursor.execute("SELECT releasename, url, attempt_count FROM pending_urls")
                pending_entries = cursor.fetchall()
                if not pending_entries:
                    irc.reply("No pending URLs to process")
                    return
                irc.reply(f"Processing {len(pending_entries)} pending URLs, sending results to PM...")
                processed_count = not_found_count = error_count = 0
                for releasename, url, attempt_count in pending_entries:
                    try:
                        cursor.execute("SELECT releasename FROM releases WHERE releasename = %s", (releasename,))
                        if cursor.fetchone():
                            cursor.execute("UPDATE releases SET url = %s WHERE releasename = %s", (url, releasename))
                            cursor.execute("DELETE FROM pending_urls WHERE releasename = %s", (releasename,))
                            conn.commit()
                            with self.pending_urls_lock:
                                self.pending_urls_cache.pop(releasename, None)
                            processed_count += 1
                            self.url_stats['delayed_success'] += 1
                            irc.reply(f"[\x0303✓\x03] {releasename} → URL added "
                                      f"(was pending {attempt_count} attempts)", private=True)
                        else:
                            not_found_count += 1
                            irc.reply(f"[\x0307○\x03] {releasename} → Release not found yet", private=True)
                    except Exception as e:
                        error_count += 1
                        self.log.error(f"Error processing {releasename}: {e}")
                        irc.reply(f"[\x0304✗\x03] {releasename} → Error: {str(e)}", private=True)
                irc.reply(
                    f"[ Summary ] [ Matched: \x0303{processed_count}\x03 ] "
                    f"[ Not Found: \x0307{not_found_count}\x03 ] [ Errors: \x0304{error_count}\x03 ]"
                )
        except mysql.connector.Error as e:
            self.log.error(f"Database error {e.errno}: {e.msg}")
            irc.reply("Database error occurred")
        except ValueError as e:
            irc.reply(f"Invalid input: {e}")

    processpendingurlsverbose = commands.wrap(processpendingurlsverbose, [])

    @admin_only
    def processpendingurl(self, irc, msg, args, releasename):
        """<releasename> - Process a specific pending URL."""
        try:
            with self.db_connection() as conn:
                cursor = conn.cursor()
                cursor.execute("SELECT url FROM pending_urls WHERE releasename = %s", (releasename,))
                result = cursor.fetchone()
                if not result:
                    irc.reply(f"No pending URL found for: {releasename}")
                    return
                url = result[0]
                cursor.execute("SELECT releasename FROM releases WHERE releasename = %s", (releasename,))
                if cursor.fetchone():
                    cursor.execute("UPDATE releases SET url = %s WHERE releasename = %s", (url, releasename))
                    cursor.execute("DELETE FROM pending_urls WHERE releasename = %s", (releasename,))
                    conn.commit()
                    with self.pending_urls_lock:
                        self.pending_urls_cache.pop(releasename, None)
                    self.url_stats['delayed_success'] += 1
                    irc.reply(f"✓ Processed pending URL for: {releasename}")
                else:
                    irc.reply(f"Release not found in database: {releasename}")
        except mysql.connector.Error as e:
            self.log.error(f"Database error {e.errno}: {e.msg}")
            irc.reply("Database error occurred")
        except ValueError as e:
            irc.reply(f"Invalid input: {e}")

    processpendingurl = commands.wrap(processpendingurl, ['text'])

    def urlstats(self, irc, msg, args):
        """Show URL processing statistics."""
        stats = self.url_stats
        total_processed = stats['immediate_success'] + stats['delayed_success']
        success_rate = (total_processed / max(1, stats['queued'] + stats['immediate_success'])) * 100
        irc.reply(
            f"[ URL Processing Stats ] [ Immediate: {stats['immediate_success']} ] "
            f"[ Queued: {stats['queued']} ] [ Delayed Success: {stats['delayed_success']}] "
            f"[ Failed: {stats['failed']} ] [ Success Rate: {success_rate:.1f}% ]"
        )

    urlstats = commands.wrap(urlstats, [])

    # ========================
    # SECTION REMAP
    # ========================
    def _remap_bluray_section(self, releasename, section):
        """Reclassify a BLURAY tag as the matching X264 section for AVC encodes."""
        if (section or "").strip().upper() != "BLURAY":
            return section
        name = releasename.lower()
        if any(t in name for t in ("complete", "remux", ".iso",
                                   "bd25", "bd50", "bd66", "bd100", "vc-1")):
            if "2160p" in name or "uhd" in name or "4k" in name:
                return "BLURAY-UHD"
            return section
        is_bluray = bool(re.search(r'blu[.\-_ ]?ray', name))
        is_avc = bool(re.search(r'(?:^|[.\-_ ])(avc|x264|h[.\-_ ]?264)(?:$|[.\-_ ])', name))
        if not (is_bluray and is_avc):
            return section
        if "2160p" in name or "uhd" in name:
            res = "UHD"
        elif "1080p" in name or "720p" in name:
            res = "HD"
        else:
            res = "SD"
        lang = ""
        for tag, suffix in self.LANGUAGE_TAGS.items():
            if tag in name:
                lang = suffix
                break
        new_section = f"X264-{res}-{lang}" if lang else f"X264-{res}"
        if new_section not in self.section_colors:
            new_section = f"X264-{res}"
        self.log.info(f"Remapped BLURAY -> {new_section} for {releasename}")
        return new_section

    # =======
    # ADDPRE
    # =======
    @authorized_only(["CTW_PRE", "klapvogn"])
    def handle_addpre(self, irc, msg, args):
        """Threadpool-based addpre handler."""
        if len(args) < 2:
            irc.reply("Usage: !addpre <releasename> <section>")
            return
        releasename, section = args[0], args[1]
        section = self._remap_bluray_section(releasename, section)
        group = releasename.split('-')[-1] if '-' in releasename else None
        self.thread_pool.submit(self._addpre_thread, irc, releasename, section, group)

    def _addpre_thread(self, irc, releasename, section, group):
        """Fast addpre with background URL fetching."""
        try:
            with self.db_connection() as conn:
                cursor = conn.cursor()
                cursor.execute(
                    "INSERT IGNORE INTO releases (releasename, section, grp) VALUES (%s, %s, %s)",
                    (releasename, section, group),
                )
                conn.commit()
                if cursor.rowcount > 0:
                    self._check_and_process_pending_url_sync(conn, releasename)
                    self.announce_pre(irc, releasename, section)
                    self.url_pool.submit(self._background_url_fetch, releasename)
                    if self.registryValue('autoDiscogs') and section in self.MUSIC_SECTIONS:
                        self.url_pool.submit(self._background_discogs_lookup, releasename, irc)
                else:
                    self.log.debug("Release already exists")
        except Exception as e:
            self.log.error(f"Addpre error: {repr(e)}")

    # ========
    # ADDGENRE
    # ========
    @authorized_only(["CTW_PRE", "klapvogn"])
    def handle_addgenre(self, irc, msg, args):
        """Threadpool-based genre handler."""
        if len(args) < 2:
            irc.reply("Usage: !gn <releasename> <genre>")
            return
        releasename = args[0]
        genre = args[1].replace("/", "_")
        self.log.info(f"Processing !gn command: release='{releasename}', genre='{genre}'")
        self.thread_pool.submit(self._addgenre_thread, irc, releasename, genre)

    def _addgenre_thread(self, irc, releasename, genre):
        try:
            with self.db_connection() as conn:
                cursor = conn.cursor()
                cursor.execute("UPDATE releases SET genre = %s WHERE releasename = %s", (genre, releasename))
                conn.commit()
            self.announce_genre(irc, releasename, genre)
        except Exception as e:
            self.log.error(f"Addgenre error: {e}")

    # =======
    # ADDURL
    # =======
    @authorized_only(["CTW_PRE", "klapvogn"])
    def handle_addurl(self, irc, msg, args):
        """Threadpool-based URL handler."""
        if len(args) < 2:
            irc.reply("Usage: !addurl <releasename> <url>")
            return
        self.thread_pool.submit(self._addurl_thread, irc, args[0], args[1])

    def _addurl_thread(self, irc, releasename, url):
        try:
            with self.db_connection() as conn:
                cursor = conn.cursor()
                cursor.execute("SELECT releasename FROM releases WHERE releasename = %s", (releasename,))
                if not cursor.fetchone():
                    self.log.warning(f"No release found with name: {releasename} - checking if already queued")
                    cursor.execute("SELECT releasename FROM pending_urls WHERE releasename = %s", (releasename,))
                    if cursor.fetchone():
                        cursor.execute(
                            "UPDATE pending_urls SET url = %s, attempt_count = 0, timestamp = %s WHERE releasename = %s",
                            (url, time.time(), releasename)
                        )
                        conn.commit()
                        self.log.info(f"Release {releasename} already queued - updated URL")
                        return
                    self.url_stats['queued'] += 1
                    pending_entry = {'releasename': releasename, 'url': url,
                                     'attempt_count': 0, 'timestamp': time.time(),
                                     'max_attempts': 10, 'retry_delay': 30}
                    if self._add_to_pending_queue_db(pending_entry):
                        self.log.info(f"Queued URL for later processing: {releasename}")
                    else:
                        self.log.error(f"Error queuing URL for {releasename}")
                    return

                cursor.execute("SELECT section FROM releases WHERE releasename = %s", (releasename,))
                section_result = cursor.fetchone()
                if section_result and section_result[0] in self.MUSIC_SECTIONS:
                    self.log.info(f"Skipping URL addition for music release: {releasename} "
                                  f"(section: {section_result[0]})")
                    return

                cursor.execute("UPDATE releases SET url = %s WHERE releasename = %s", (url, releasename))
                conn.commit()
                self.url_stats['immediate_success'] += 1
                self._remove_from_pending_db(releasename)
                self.announce_url(irc, releasename, url)
        except Exception as e:
            self.log.error(f"Addurl error: {e}")

    # =======
    # NUKES
    # =======
    @authorized_only(["CTW_PRE", "klapvogn"])
    def handle_addnuke(self, irc, msg, args):
        """Threadpool-based nuke handler."""
        try:
            if len(args) < 3:
                irc.reply("Usage: !nuke <releasename> <reason> <nukenet>")
                return
            releasename, reason, nukenet = args[0], ' '.join(args[1:-1]), args[-1]
            self.thread_pool.submit(self._nuke_thread, irc, releasename, reason, nukenet)
        except mysql.connector.Error as e:
            self.log.error(f"Database error {e.errno}: {e.msg}")
            irc.reply("Database error occurred")
        except ValueError as e:
            irc.reply(f"Invalid input: {e}")

    def _nuke_thread(self, irc, releasename, reason, nukenet):
        self._dispatch_nuke_thread(irc, 'nuke', releasename, reason, nukenet)

    @authorized_only(["CTW_PRE", "klapvogn"])
    def handle_adddelpre(self, irc, msg, args):
        """Threadpool-based delpre handler."""
        try:
            if len(args) < 3:
                irc.reply("Usage: !delpre <releasename> <reason> <nukenet>")
                return
            releasename, reason, nukenet = args[0], ' '.join(args[1:-1]), args[-1]
            self.thread_pool.submit(self._delpre_thread, irc, releasename, reason, nukenet)
        except mysql.connector.Error as e:
            self.log.error(f"Database error {e.errno}: {e.msg}")
            irc.reply("Database error occurred")
        except ValueError as e:
            irc.reply(f"Invalid input: {e}")

    def _delpre_thread(self, irc, releasename, reason, nukenet):
        self._dispatch_nuke_thread(irc, 'delpre', releasename, reason, nukenet)

    @authorized_only(["CTW_PRE", "klapvogn"])
    def handle_addundelpre(self, irc, msg, args):
        """Threadpool-based undelpre handler."""
        if len(args) < 3:
            irc.reply("Usage: !undelpre <releasename> <reason> <nukenet>")
            return
        releasename, reason, nukenet = args[0], ' '.join(args[1:-1]), args[-1]
        self.thread_pool.submit(self._undelpre_thread, irc, releasename, reason, nukenet)

    def _undelpre_thread(self, irc, releasename, reason, nukenet):
        self._dispatch_nuke_thread(irc, 'undelpre', releasename, reason, nukenet)

    @authorized_only(["CTW_PRE", "klapvogn"])
    def handle_addunnuke(self, irc, msg, args):
        """Threadpool-based unnuke handler."""
        if len(args) < 3:
            irc.reply("Usage: !unnuke <releasename> <reason> <nukenet>")
            return
        releasename, reason, nukenet = args[0], ' '.join(args[1:-1]), args[-1]
        self.thread_pool.submit(self._unnuke_thread, irc, releasename, reason, nukenet)

    def _unnuke_thread(self, irc, releasename, reason, nukenet):
        self._dispatch_nuke_thread(irc, 'unnuke', releasename, reason, nukenet)

    @authorized_only(["CTW_PRE", "klapvogn"])
    def handle_addmodnuke(self, irc, msg, args):
        """Threadpool-based modnuke handler."""
        if len(args) < 3:
            irc.reply("Usage: !modnuke <releasename> <reason> <nukenet>")
            return
        releasename, reason, nukenet = args[0], ' '.join(args[1:-1]), args[-1]
        self.thread_pool.submit(self._modnuke_thread, irc, releasename, reason, nukenet)

    def _modnuke_thread(self, irc, releasename, reason, nukenet):
        self._dispatch_nuke_thread(irc, 'modnuke', releasename, reason, nukenet)

    # =======
    # ADDINFO
    # =======
    @authorized_only(["CTW_PRE", "klapvogn"])
    def handle_addinfo(self, irc, msg, args):
        """Threadpool-based info handler."""
        if len(args) < 3:
            irc.reply("Usage: !info <releasename> <files> <size>")
            return
        releasename, files, size = args[0], args[1], args[2]
        self.thread_pool.submit(self._addinfo_thread, irc, releasename, files, size)

    def _addinfo_thread(self, irc, releasename, files, size):
        try:
            with self.db_connection() as conn:
                cursor = conn.cursor()
                cursor.execute("UPDATE releases SET files = %s, size = %s WHERE releasename = %s",
                               (files, size, releasename))
                conn.commit()
            self.announce_info(irc, releasename, files, size)
        except Exception as e:
            self.log.error(f"Addinfo error: {e}")

    # =======================
    # ANNOUNCEMENTS
    # =======================
    def announce_pre(self, irc, releasename, section):
        """Announce a new release to the pre channel on the omg network."""
        target_channel = self.registryValue('PreannounceChannel')
        section_formatted = self.section_colors.get(section, section)
        irc_state = self._get_target_irc_state()
        if irc_state:
            announcement = f"\x033[ PRE ]\x03 [ {section_formatted} ] {releasename}"
            irc_state.queueMsg(ircmsgs.privmsg(target_channel, announcement))
        else:
            self.log.error("Target network omg is not connected. Cannot announce release.")

    def announce_info(self, irc, releasename, files, size):
        """Announce an info update to the info channel on the omg network."""
        target_channel = self.registryValue('InfoannounceChannel')
        irc_state = self._get_target_irc_state()
        if irc_state:
            info_line = f"[\x033 ADDED.INFO\x03: {size} \x033MB\x03, {files} \x033Files\x03 -> {releasename} ]"
            irc_state.queueMsg(ircmsgs.privmsg(target_channel, info_line))
        else:
            self.log.error("Target network omg is not connected. Cannot announce info.")

    def announce_genre(self, irc, releasename, genre):
        """Announce a genre update to the info channel on the omg network."""
        target_channel = self.registryValue('InfoannounceChannel')
        irc_state = self._get_target_irc_state()
        if irc_state:
            genre_line = f"[ \x033ADDED.GENRE\x03: {genre} -> {releasename} ]"
            irc_state.queueMsg(ircmsgs.privmsg(target_channel, genre_line))
        else:
            self.log.error("Target network omg is not connected. Cannot announce genre.")

    def announce_url(self, irc, releasename, url):
        """Announce a URL update to the info channel on the omg network."""
        target_channel = self.registryValue('InfoannounceChannel')
        irc_state = self._get_target_irc_state()
        if irc_state:
            url_line = f"[ \x033ADDED.URL\x03: {url} -> {releasename} ]"
            irc_state.queueMsg(ircmsgs.privmsg(target_channel, url_line))
        else:
            self.log.error("Target network omg is not connected. Cannot announce URL.")

    def announce_nuke_status(self, irc, releasename, reason, nukenet, nuke_type):
        """Unified nuke announcement handler."""
        nuke_status = {
            '1': ("\x0304NUKE\x03", "\x0304"),
            '2': ("\x0303UNNUKE\x03", "\x0303"),
            '3': ("\x0305MODNUKE\x03", "\x0305"),
            '4': ("\x03055DELPRE\x03", "\x0305"),
            '5': ("\x0305UNDELPRE\x03", "\x0305"),
        }
        name, color = nuke_status.get(str(nuke_type), ("UNKNOWN", "05"))
        announcement = f"[ \x03{color}{name}\x03 ] {releasename} [ \x03{color}{reason}\x03 ] => \x03{color}{nukenet}\x03"
        if irc_state := self._get_target_irc_state():
            target_channel = self.registryValue('PreannounceChannel')
            irc_state.queueMsg(ircmsgs.privmsg(target_channel, announcement))

    # ========================
    # MESSAGE PROCESSING
    # ========================
    def doPrivmsg(self, irc, msg):
        """Handle zenet genre feed + '!' ingest commands."""
        text = msg.args[1]

        if irc.network == self.ZENET_NETWORK:
            if msg.nick.lower() == self.ZENET_ANNOUNCER.lower():
                self._handle_zenet_genre(irc, text)
            return  # zenet is listen-only

        self.irc = irc
        self.msg = msg

        if any(text.startswith(cmd) for cmd in self.command_handlers):
            self._process_command(text)
        else:
            self.log.debug("Message doesn't match any patterns, skipping")

        now = time.time()
        if now - self._last_memory_check > 300:
            self._clean_expired_cache_entries()
            self._last_memory_check = now

    # ========================
    # ZENET GENRE LISTENER
    # ========================
    def _handle_zenet_genre(self, irc, text):
        """Parse a zenet (GENRE)/(URL)/(INFO) announce and queue a fuzzy update."""
        clean = self.COLOR_CODE_RE.sub('', text)

        url_m = self.URL_ANNOUNCE_RE.search(clean)
        if url_m:
            self.genre_pool.submit(self._update_url_fuzzy, url_m.group(1), url_m.group(2))
            return

        info_m = self.INFO_ANNOUNCE_RE.search(clean)
        if info_m:
            self.genre_pool.submit(self._update_info_fuzzy, info_m.group(1), info_m.group(2), info_m.group(3))
            return

        match = self.GENRE_ANNOUNCE_RE.search(clean)
        if not match:
            return
        releasename_spam = match.group(1)
        genre = match.group(2).replace("/", "_")
        if match.group(2).strip() == "N/A":
            self._zlog(f"[\x0308~\x03] \x0308Skipped (N/A genre)\x03: {releasename_spam}")
            return
        self.genre_pool.submit(self._update_genre_fuzzy, irc, releasename_spam, genre)

    def _zlog(self, text):
        """Send a genre status line to InfoannounceChannel on the omg network only."""
        target = None
        for irc_state in world.ircs:
            if irc_state.network == "omg" and self._is_irc_connected(irc_state):
                target = irc_state
                break
        if target:
            target.queueMsg(ircmsgs.privmsg(self.registryValue('InfoannounceChannel'), text))
        else:
            self.log.warning(f"[zenet-genre] 'omg' network not available: {text}")

    @staticmethod
    def _best_fuzzy_match(spam_lower, candidates):
        """Best (release, score) via SequenceMatcher. quick_ratio/real_quick_ratio
        are cheap upper bounds on ratio(), so we skip the expensive (GIL-holding)
        ratio() call on any candidate that can't beat the current best — and seq2
        is hashed once and reused across candidates."""
        sm = SequenceMatcher()
        sm.set_seq2(spam_lower)
        best_match, best_score = None, 0.0
        for (db_release,) in candidates:
            sm.set_seq1(db_release.lower())
            if sm.real_quick_ratio() <= best_score or sm.quick_ratio() <= best_score:
                continue
            score = sm.ratio()
            if score > best_score:
                best_score, best_match = score, db_release
        return best_match, best_score

    def _find_matching_release(self, releasename_spam, genre):
        """Fuzzy-match the spammed name against releases needing this genre."""
        try:
            with self.db_connection() as conn:
                cursor = conn.cursor()
                min_len = len(releasename_spam) - 25
                max_len = len(releasename_spam) + 25
                cursor.execute(
                    """SELECT releasename FROM releases
                       WHERE LENGTH(releasename) BETWEEN %s AND %s
                       AND (genre IS NULL OR genre = '' OR genre = %s)
                       ORDER BY unixtime DESC LIMIT 500""",
                    (min_len, max_len, genre),
                )
                candidates = cursor.fetchall()
                if not candidates:
                    cursor.execute(
                        """SELECT releasename FROM releases
                           WHERE LENGTH(releasename) BETWEEN %s AND %s
                           ORDER BY unixtime DESC LIMIT 500""",
                        (min_len, max_len),
                    )
                    candidates = cursor.fetchall()
            if not candidates:
                return None, 0
            return self._best_fuzzy_match(releasename_spam.lower(), candidates)
        except mysql.connector.Error as err:
            self._zlog(f"\x0304[DB ERROR]\x03 Finding match: {err}")
            return None, 0

    def _find_release_any(self, releasename_spam):
        """Genre-agnostic fuzzy match (for URL/INFO)."""
        try:
            with self.db_connection() as conn:
                cursor = conn.cursor()
                min_len = len(releasename_spam) - 10
                max_len = len(releasename_spam) + 10
                cursor.execute(
                    """SELECT releasename FROM releases
                       WHERE LENGTH(releasename) BETWEEN %s AND %s
                       ORDER BY unixtime DESC LIMIT 500""",
                    (min_len, max_len),
                )
                candidates = cursor.fetchall()
            if not candidates:
                return None, 0
            return self._best_fuzzy_match(releasename_spam.lower(), candidates)
        except mysql.connector.Error as err:
            self._zlog(f"\x0304[DB ERROR]\x03 Finding match: {err}")
            return None, 0

    def _update_url_fuzzy(self, releasename_spam, url, max_attempts=5):
        """Wait for the release to land, fuzzy-match, set url."""
        time.sleep(self.GENRE_INITIAL_WAIT)
        wait_times = self.GENRE_WAIT_TIMES
        attempt = 0
        while attempt < max_attempts:
            matched_release, score = self._find_release_any(releasename_spam)
            if matched_release and score >= self.GENRE_THRESHOLD:
                try:
                    with self.db_connection() as conn:
                        cursor = conn.cursor()
                        cursor.execute("UPDATE releases SET url = %s WHERE releasename = %s",
                                       (url, matched_release))
                        conn.commit()
                    self._zlog(f"[ \x033ADDED.URL\x03: {url} -> {matched_release} ]")
                    return
                except mysql.connector.Error as err:
                    self._zlog(f"\x0304[DB ERROR]\x03 {matched_release}: {err}")
                    return
            else:
                attempt += 1
                if attempt < max_attempts:
                    time.sleep(wait_times[min(attempt - 1, len(wait_times) - 1)])
                else:
                    self._zlog(f"[\x0304-\x03] URL no match (best: {score:.2%}): \x0304{releasename_spam}\x03")

    def _update_info_fuzzy(self, releasename_spam, files, size, max_attempts=5):
        """Wait for the release to land, fuzzy-match, set files+size."""
        time.sleep(self.GENRE_INITIAL_WAIT)
        wait_times = self.GENRE_WAIT_TIMES
        attempt = 0
        while attempt < max_attempts:
            matched_release, score = self._find_release_any(releasename_spam)
            if matched_release and score >= self.GENRE_THRESHOLD:
                try:
                    with self.db_connection() as conn:
                        cursor = conn.cursor()
                        cursor.execute("UPDATE releases SET files = %s, size = %s WHERE releasename = %s",
                                       (files, size, matched_release))
                        conn.commit()
                    self._zlog(f"[\x033 ADDED.INFO\x03: {size} \x033MB\x03, {files} \x033Files\x03 "
                               f"-> {matched_release} ]")
                    return
                except mysql.connector.Error as err:
                    self._zlog(f"\x0304[DB ERROR]\x03 {matched_release}: {err}")
                    return
            else:
                attempt += 1
                if attempt < max_attempts:
                    time.sleep(wait_times[min(attempt - 1, len(wait_times) - 1)])
                else:
                    self._zlog(f"[\x0304-\x03] INFO no match (best: {score:.2%}): \x0304{releasename_spam}\x03")

    def _find_all_matches(self, releasename_spam, genre, threshold):
        """Return top-3 [(releasename, score)] >= threshold still needing this genre."""
        try:
            with self.db_connection() as conn:
                cursor = conn.cursor()
                min_len = len(releasename_spam) - 25
                max_len = len(releasename_spam) + 25
                cursor.execute(
                    """SELECT releasename FROM releases
                       WHERE LENGTH(releasename) BETWEEN %s AND %s
                       AND (genre IS NULL OR genre = '' OR genre = %s)
                       ORDER BY unixtime DESC LIMIT 500""",
                    (min_len, max_len, genre),
                )
                candidates = cursor.fetchall()

            matches = []
            sm = SequenceMatcher()
            sm.set_seq2(releasename_spam.lower())
            for (db_release,) in candidates:
                sm.set_seq1(db_release.lower())
                # threshold is a tight fixed gate (0.88) — skip cheaply
                if sm.real_quick_ratio() < threshold or sm.quick_ratio() < threshold:
                    continue
                sc = sm.ratio()
                if sc >= threshold:
                    matches.append((db_release, sc))
            matches.sort(key=lambda m: m[1], reverse=True)
            return matches[:3]
        except mysql.connector.Error as err:
            self._zlog(f"\x0304[DB ERROR]\x03 Finding matches: {err}")
            return []

    def _update_genre_fuzzy(self, irc, releasename_spam, genre, max_attempts=5):
        """Wait for the release to land, fuzzy-match, set genre on all variants."""
        time.sleep(self.GENRE_INITIAL_WAIT)
        threshold = self.GENRE_THRESHOLD
        wait_times = self.GENRE_WAIT_TIMES
        attempt = 0
        while attempt < max_attempts:
            matched_release, score = self._find_matching_release(releasename_spam, genre)
            if matched_release and score >= threshold:
                all_matches = self._find_all_matches(releasename_spam, genre, threshold)
                try:
                    with self.db_connection() as conn:
                        cursor = conn.cursor()
                        for rel, sc in all_matches:
                            cursor.execute("UPDATE releases SET genre = %s WHERE releasename = %s",
                                           (genre, rel))
                        conn.commit()
                    for rel, sc in all_matches:
                        self._zlog(f"[ \x033ADDED.GENRE\x03: {genre} -> {rel} ]")
                    return
                except mysql.connector.Error as err:
                    self._zlog(f"\x0304[DB ERROR]\x03 {matched_release}: {err}")
                    return
            else:
                attempt += 1
                if attempt < max_attempts:
                    wait = wait_times[min(attempt - 1, len(wait_times) - 1)]
                    self._zlog(f"[\x0308?\x03] No match found (best: {score:.2%}), "
                               f"retrying in {wait}s ({attempt}/{max_attempts}): \x0308{releasename_spam}\x03")
                    time.sleep(wait)
                else:
                    self._zlog(f"[\x0304-\x03] No match after {max_attempts} attempts "
                               f"(best: {score:.2%}): \x0304{releasename_spam}\x03")
                    if matched_release:
                        self._zlog(f"    \x0308Best candidate\x03: {matched_release}")

    def _clean_expired_cache_entries(self):
        """Clean expired entries from the legacy release cache."""
        now = time.time()
        expired = [k for k, ts in self.cache_timestamps.items() if now - ts > self.cache_ttl]
        for key in expired:
            self.release_cache.pop(key, None)
            self.cache_timestamps.pop(key, None)

    # =========
    # DISCOGS
    # =========
    def _parse_music_release(self, releasename):
        """Parse a music release name into (artist, album, year)."""
        try:
            year_match = re.search(r'-(\d{4})-[^-]+$', releasename)
            year = year_match.group(1) if year_match else None
            parts = releasename.split('-', 1)
            if len(parts) < 2:
                return None, None, year
            artist = parts[0].replace('_', ' ').strip()
            rest = re.sub(r'\([A-Z0-9]+\)', '', parts[1])
            format_patterns = [
                r'-(WEB|CD|VINYL|RETAIL|16BIT|24BIT|FLAC|MP3|320|V0|V2|REMASTERED|DELUXE)',
                r'-\d+BIT-',
            ]
            album = rest
            for pattern in format_patterns:
                m = re.search(pattern, rest, re.IGNORECASE)
                if m:
                    album = rest[:m.start()]
                    break
            if album == rest and year_match:
                album = rest[:year_match.start()].rstrip('-')
            if album == rest:
                album_parts = rest.split('-')
                if len(album_parts) > 2:
                    album = '-'.join(album_parts[:-2])
            album = album.replace('_', ' ').strip().strip('-')
            artist = ' '.join(artist.split())
            album = ' '.join(album.split())
            return artist, album, year
        except Exception as e:
            self.log.error(f"Error parsing release name '{releasename}': {e}")
            return None, None, None

    def _search_discogs(self, artist, album, year=None):
        """Search Discogs and return (url, title) of the best match."""
        try:
            if not self.discogs_token:
                self.log.warning("Discogs API token not configured - skipping lookup")
                return None, None
            query_parts = [p for p in (artist, album, str(year) if year else None) if p]
            query = ' '.join(query_parts)
            if not query:
                self.log.warning("Empty search query for Discogs")
                return None, None
            self.discogs_limiter.wait_if_needed()
            self.log.info(f"Searching Discogs API for: {query}")
            params = {'q': query, 'type': 'release', 'per_page': 5, 'page': 1,
                      'token': self.discogs_token}
            headers = {'User-Agent': 'PreDBSQL/1.0', 'Accept': 'application/json'}
            response = self.session.get("https://api.discogs.com/database/search",
                                        params=params, headers=headers, timeout=8)
            if response.status_code == 429:
                self.log.warning("Discogs API rate limit hit (429) - backing off")
                time.sleep(5)
                return None, None
            if response.status_code == 401:
                self.log.error("Discogs API authentication failed - check your token")
                return None, None
            if response.status_code != 200:
                self.log.warning(f"Discogs API returned status {response.status_code}")
                return None, None
            results = response.json().get('results', [])
            if not results:
                self.log.info(f"No Discogs results found for: {query}")
                return None, None
            first_result = results[0]
            uri = first_result.get('uri')
            if uri:
                full_url = f"https://www.discogs.com{uri}"
            else:
                resource_url = first_result.get('resource_url', '')
                if '/releases/' in resource_url:
                    release_id = resource_url.split('/releases/')[-1]
                    title = first_result.get('title', '')
                    if title:
                        slug = title.replace(' - ', '-').replace(' ', '-')
                        slug = ''.join(c for c in slug if c.isalnum() or c == '-')
                        full_url = f"https://www.discogs.com/release/{release_id}-{slug}"
                    else:
                        full_url = f"https://www.discogs.com/release/{release_id}"
                elif '/masters/' in resource_url:
                    full_url = f"https://www.discogs.com/master/{resource_url.split('/masters/')[-1]}"
                else:
                    self.log.warning(f"Could not parse Discogs resource URL: {resource_url}")
                    return None, None
            title = first_result.get('title', None)
            self.log.info(f"Found Discogs release: {title} ({first_result.get('year', None)})")
            self.log.info(f"Discogs URL: {full_url}")
            return full_url, title
        except requests.RequestException as e:
            self.log.error(f"Network error searching Discogs API: {e}")
            return None, None
        except json.JSONDecodeError as e:
            self.log.error(f"Error parsing Discogs API JSON response: {e}")
            return None, None

    def _update_release_url(self, releasename, url):
        """Update the URL field for a release in the database."""
        try:
            with self.db_connection() as conn:
                cursor = conn.cursor()
                cursor.execute("UPDATE releases SET url = %s WHERE releasename = %s", (url, releasename))
                conn.commit()
                if cursor.rowcount > 0:
                    self.log.info(f"Updated URL for {releasename}: {url}")
                    return True
                self.log.warning(f"No rows updated for {releasename}")
                return False
        except Exception as e:
            self.log.error(f"Error updating release URL in database: {e}")
            return False

    def _process_discogs_lookup(self, releasename, announce_irc=None):
        """Parse, search Discogs, update DB, and optionally announce."""
        artist, album, year = self._parse_music_release(releasename)
        if not artist or not album:
            msg = f"Could not parse release name: {releasename}"
            self.log.warning(msg)
            return None, msg
        self.log.info(f"Parsed: Artist='{artist}', Album='{album}', Year='{year}'")
        url, title = self._search_discogs(artist, album, year)
        if not url:
            msg = f"No Discogs results for: {artist} - {album}"
            if year:
                msg += f" ({year})"
            return None, msg
        if self._update_release_url(releasename, url):
            msg = f"✓ {artist} - {album}"
            if year:
                msg += f" ({year})"
            if announce_irc:
                self.announce_url(announce_irc, releasename, url)
            return url, msg
        return None, "Failed to update database"

    # ============================================
    # UNIFIED NUKE HANDLERS
    # ============================================
    def _handle_nuke_operation(self, irc, releasename, reason, nukenet,
                               nuke_type, check_value, name, pending_cmd):
        """Unified handler for all nuke operations."""
        try:
            with self.db_connection() as conn:
                cursor = conn.cursor()
                cursor.execute("SELECT nuked FROM releases WHERE releasename = %s", (releasename,))
                result = cursor.fetchone()
                if result:
                    if result[0] == check_value:
                        irc.reply(f"Release {releasename} is already {name}d.")
                        return
                    cursor.execute(
                        "UPDATE releases SET nuked = %s, reason = %s, nukenet = %s WHERE releasename = %s",
                        (nuke_type, reason, nukenet, releasename),
                    )
                    conn.commit()
                    if cursor.rowcount > 0:
                        self.announce_nuke_status(irc, releasename, reason, nukenet, int(nuke_type))
                else:
                    group = releasename.split('-')[-1] if '-' in releasename else None
                    try:
                        cursor.execute(
                            "INSERT INTO new_nukes (releasename, reason, nukenet, grp, nuked) "
                            "VALUES (%s, %s, %s, %s, %s)",
                            (releasename, reason, nukenet, group, nuke_type),
                        )
                        conn.commit()
                        irc.reply(f"Release {releasename} not in database - added to pending {name}s. "
                                  f"Use +{pending_cmd} to review.")
                    except mysql.connector.IntegrityError:
                        irc.reply(f"Release {releasename} already in pending {name}s")
                    except Exception as e:
                        self.log.error(f"Error adding to new_nukes: {e}")
                        irc.reply(f"Error adding to pending {name}s")
        except Exception as e:
            self.log.error(f"{name} error: {e}")
            irc.reply(f"Error processing {name}: {str(e)}")

    def _dispatch_nuke_thread(self, irc, operation, releasename, reason, nukenet):
        """Dispatch to the unified handler based on operation type."""
        config = self.nuke_handlers.get(operation)
        if not config:
            self.log.error(f"Unknown nuke operation: {operation}")
            return
        self._handle_nuke_operation(
            irc, releasename, reason, nukenet,
            nuke_type=config['type'], check_value=config['check'],
            name=config['name'], pending_cmd=config['pending_cmd'],
        )

    # ================
    # IRC STATE HELPERS
    # ================
    def _get_target_irc_state(self):
        """Cached IRC state lookup for the omg network, with validation."""
        if self.target_irc_state and self.target_irc_state in world.ircs:
            if self._is_irc_connected(self.target_irc_state):
                return self.target_irc_state
            self.log.debug("Cached IRC state is disconnected, searching for new connection")
            self.target_irc_state = None
        for irc_state in world.ircs:
            if "omg" in irc_state.network and self._is_irc_connected(irc_state):
                self.target_irc_state = irc_state
                self.log.info(f"Found active IRC connection to {irc_state.network}")
                return irc_state
        self.log.warning("No active IRC connection found for target network 'omg'")
        return None

    def _is_irc_connected(self, irc_state):
        """Check whether an IRC state object is actually connected."""
        try:
            if hasattr(irc_state, 'driver') and irc_state.driver:
                if hasattr(irc_state.driver, 'connected') and irc_state.driver.connected:
                    return True
            if hasattr(irc_state, 'zombie') and not irc_state.zombie:
                return True
            if hasattr(irc_state, 'driver') and irc_state.driver is not None:
                return True
        except Exception as e:
            self.log.error(f"Error checking IRC connection state: {e}")
        return False

    def die(self):
        """Cleanup on unload."""
        self.log.info("PreDBIngest plugin shutting down, cleaning up resources...")
        for pool in ('thread_pool', 'url_pool', 'genre_pool'):
            p = getattr(self, pool, None)
            if p:
                p.shutdown(wait=False, cancel_futures=True)
        if hasattr(self, 'session'):
            self.session.close()
        self.log.info("PreDBIngest plugin cleanup complete")


Class = PreDBIngest
