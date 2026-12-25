###
# PreDBQuery — interactive / read half of the old PreDBSQL plugin.
#
# Everything a human types and waits for a reply on:
#   - +pre / +dupe / +group / +section / +db
#   - +lastnuke / +lastunnuke / +lastmodnuke / +lastdelpre / +lastundelpre
#   - +newnukes / +newunnukes / +newmodnukes / +pending listings
#   - the DB-edit admin commands (+unixtime, +chgsec, +move*, +delete*)
#   - +prehelp
#
# Run this on its OWN Limnoria instance / its own ZNC connection (separate
# nick), so its replies leave on a send queue that the pre firehose never
# touches. threaded = True so a slow +pre/+dupe (srrdb HTTP) runs in its own
# thread instead of blocking this bot's main loop.
#
# Put your +coffee and other "fun" plugins on this same instance.
###

import re
import time
import json
import functools
import urllib.request
import urllib.parse
from pathlib import Path
from datetime import datetime, date, time as datetime_time, timezone, timedelta
from concurrent.futures import ThreadPoolExecutor

import mysql.connector

import supybot.world as world
import supybot.ircmsgs as ircmsgs
import supybot.callbacks as callbacks
import supybot.commands as commands
from supybot.commands import wrap, many, optional

from dotenv import load_dotenv

from predb_common import (
    build_db_config, Database, LinkHelper, make_section_colors,
    MUSIC_SECTIONS,
    format_time_ago, format_unixtime, human_readable_number, parse_date_filter,
)

# Load .env (MYSQL_* credentials) from this plugin's directory
load_dotenv(dotenv_path=Path(__file__).parent / '.env')


class PreDBQuery(callbacks.Plugin):
    """Interactive / read half of PreDBSQL."""

    threaded = True  # run each command in its own thread; a slow +pre/+dupe
                     # (srrdb HTTP) must not block this bot's main loop.

    MUSIC_SECTIONS = MUSIC_SECTIONS
    NORDIC_CC = {"DK", "SE", "SV", "NO", "NB", "FI", "IS"}
    SECTION_ALIASES = {}  # exact predb-cat -> your-section overrides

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

    def __init__(self, irc):
        super().__init__(irc)
        self.log = world.log
        self.section_colors = make_section_colors()

        # Own (small) pool — this bot only reads
        self._db = Database(build_db_config(), self.log, pool_size=8)

        # srrdb / tinyurl helper (own session + caches)
        self.links = LinkHelper(self.log)

        # Parallel NFO/SFV/SRR fetches for +pre / +dupe
        self.link_pool = ThreadPoolExecutor(max_workers=10, thread_name_prefix='predbq_links')

    # ---- shared-helper delegates (keep call sites unchanged) ----
    def db_connection(self):
        return self._db.connection()

    def format_time_ago(self, ts):
        return format_time_ago(ts)

    def format_unixtime(self, ts):
        return format_unixtime(ts)

    def human_readable_number(self, n):
        return human_readable_number(n)

    def parse_date_filter(self, s):
        return parse_date_filter(s)

    def get_cached_content(self, url):
        return self.links.get_cached_content(url)

    def shorten_url(self, url):
        return self.links.shorten_url(url)

    def get_nfo_sfv_from_srrdb(self, releasename):
        return self.links.get_nfo_sfv_from_srrdb(releasename)

    def get_srr_from_srrdb(self, releasename):
        return self.links.get_srr_from_srrdb(releasename)

    def get_all_links(self, releasename):
        return self.links.get_all_links(releasename)

    # ── PreDB API sources (for +move*) ───────────────────────────────
    def _lookup_pre_club(self, releasename):
        """Look up a release on predb.club."""
        try:
            url = "https://predb.club/api/v1/?" + urllib.parse.urlencode({"q": releasename})
            req = urllib.request.Request(url, headers={"User-Agent": "LimnoriaPreDB/1.0"})
            with urllib.request.urlopen(req, timeout=10) as resp:
                data = json.load(resp)
            for row in data.get("data", {}).get("rows", []):
                if row.get("name") == releasename and row.get("preAt"):
                    row["_source"] = "predb.club"
                    return row
        except Exception as e:
            self.log.warning(f"predb.club lookup failed for {releasename}: {e}")
        return None

    def _lookup_pre_net(self, releasename):
        """Look up a release on predb.net (normalized to predb.club field names)."""
        try:
            url = "https://api.predb.net/?" + urllib.parse.urlencode({"q": releasename, "type": "pre"})
            req = urllib.request.Request(url, headers={"User-Agent": "LimnoriaPreDB/1.0"})
            with urllib.request.urlopen(req, timeout=10) as resp:
                data = json.load(resp)
            for row in data.get("data", []):
                if row.get("release") == releasename and row.get("pretime"):
                    return {"name": row.get("release"), "preAt": row.get("pretime"),
                            "cat": row.get("section"), "size": row.get("size"),
                            "files": row.get("files"), "_source": "predb.net"}
        except Exception as e:
            self.log.warning(f"predb.net lookup failed for {releasename}: {e}")
        return None

    def _lookup_pre(self, releasename):
        """Look up a release across predb sources in order."""
        for source in (self._lookup_pre_club, self._lookup_pre_net):
            row = source(releasename)
            if row:
                return row
        return None

    @staticmethod
    def _resolution_from_name(name):
        """Pull a resolution bucket (UHD/HD/SD) out of a release name, or None."""
        n = name.lower()
        if "2160p" in n or "uhd" in n or "4k" in n:
            return "UHD"
        if "1080p" in n or "720p" in n:
            return "HD"
        if "576p" in n or "480p" in n:
            return "SD"
        return None

    def _normalize_section(self, cat, releasename=None):
        """Translate a predb category onto your own section scheme."""
        if not cat:
            return cat
        c = cat.strip().upper()
        if c in self.SECTION_ALIASES:
            return self.SECTION_ALIASES[c]
        if releasename and c in ("X264", "X265"):
            res = self._resolution_from_name(releasename)
            if res:
                return f"{c}-{res}"
        parts = c.split("-")
        if len(parts) >= 3:
            prefix = "-".join(parts[:-2])
            res_tok, cc = parts[-2], parts[-1]
            res = ("UHD" if res_tok in ("2160P", "UHD")
                   else "HD" if res_tok in ("1080P", "720P", "HD")
                   else "SD" if res_tok == "SD"
                   else None)
            if res and cc in self.NORDIC_CC:
                return f"{prefix}-{res}-NORDiC"
        return cat

    # ===
    # PRE
    # ===
    def pre(self, irc, msg, args, release):
        """<releasename|*> - Fetch pre-release information from the database."""
        try:
            with self.db_connection() as conn:
                cursor = conn.cursor()
                if release == "*":
                    cursor.execute("""
                        SELECT releasename, section, unixtime, files, size, grp, genre, url, nuked, reason, nukenet
                        FROM releases ORDER BY unixtime DESC LIMIT 1
                    """)
                else:
                    cursor.execute("""
                        SELECT releasename, section, unixtime, files, size, grp, genre, url, nuked, reason, nukenet
                        FROM releases WHERE releasename = %s LIMIT 1
                    """, (release,))
                result = cursor.fetchone()

            if not result:
                irc.reply(f"[ \x0305Nothing found, that makes me a sad pre bot :-(\x03 ]")
                return

            (releasename, section, unixtime, files, size, grp, genre,
             url, nuked, reason, nukenet) = result
            section_formatted = self.section_colors.get(section, section)
            time_ago_str, time_color = self.format_time_ago(unixtime)
            pretime_formatted = datetime.utcfromtimestamp(unixtime).strftime("%Y-%m-%d %H:%M:%S GMT")
            time_ago = f"{time_color}{time_ago_str}\x03"
            pretime_colored = f"{time_color}{pretime_formatted}\x03"

            url_text = f"[ \x033URL\x03: {url} ] " if url else f"[ \x0305URL\x03 ]"

            nfo_sfv_future = self.link_pool.submit(self.get_nfo_sfv_from_srrdb, releasename)
            srr_future = self.link_pool.submit(self.get_srr_from_srrdb, releasename)
            nfo_text, sfv_text = nfo_sfv_future.result()
            srr_text = srr_future.result()

            info_string = f"[ \x033INFO\x03: {size} MB, in {files} Files ] " if size and files else ""
            section_and_genre = (f"[ {section_formatted} / {genre} ]"
                                 if genre and genre.lower() != 'null' else f"[ {section_formatted} ]")

            nuke_status = {
                '1': ("\x0304Nuked\x03", "\x0304"), '2': ("\x0303UnNuked\x03", "\x0303"),
                '3': ("\x0305ModNuked\x03", "\x0305"), '4': ("\x0305DelPred\x03", "\x0305"),
                '5': ("\x0303UnDelPred\x03", "\x0303"),
            }
            status, color = nuke_status.get(nuked, ("", ""))
            nuked_details = (f"[ {status}: {color}{reason or 'No reason'}\x03 => "
                             f"{color}{nukenet or 'Unknown'}\x03 ]" if status else "")

            irc.reply(
                f"\x033[ PRED ]\x03 [ {releasename} ] [ \x033TIME\x03: {time_ago} / {pretime_colored} ] "
                f"in {section_and_genre} {info_string}{nuked_details}"
                f"{url_text}{nfo_text}{sfv_text}{srr_text}"
            )
        except mysql.connector.Error as e:
            self.log.error(f"Database error {e.errno}: {e.msg}")
            irc.reply("Database error occurred")
        except ValueError as e:
            irc.reply(f"Invalid input: {e}")

    pre = commands.wrap(pre, ['text'])

    # ====
    # DUPE
    # ====
    def dupe(self, irc, msg, args, release):
        """<part of releasename> [--YYYY[-MM[-DD]]] - Search for duplicate releases (last 10, PM)."""
        date_start = date_end = None
        kept = []
        for tok in release.split():
            if tok.startswith('--'):
                parsed = self.parse_date_filter(tok[2:])
                if parsed is None:
                    irc.reply(f"Invalid date filter '{tok}' — use --YYYY, --YYYY-MM, or --YYYY-MM-DD")
                    return
                date_start, date_end = parsed
            else:
                kept.append(tok)
        release = ' '.join(kept)

        sea1 = release.replace("%", "*").strip().lower()
        if not sea1:
            irc.reply("Search term too vague, please be more specific.")
            return
        try:
            with self.db_connection() as conn:
                cursor = conn.cursor()
                query = """
                    SELECT releasename, section, unixtime, files, size, grp, genre, nuked, reason, nukenet
                    FROM releases WHERE releasename LIKE %s
                """
                params = [f"%{sea1}%"]
                if date_start is not None:
                    query += " AND unixtime >= %s AND unixtime < %s"
                    params.extend([date_start, date_end])
                query += " ORDER BY unixtime DESC LIMIT 10"
                cursor.execute(query, tuple(params))
                results = cursor.fetchall()[::-1]

            if not results:
                irc.reply(f"[ \x0305Nothing found, that makes me a sad pre bot :-(\x03 ]")
                return

            irc.reply(f"PM'ing last 10 results to {msg.nick}")

            link_futures = {r[0]: self.link_pool.submit(self.get_all_links, r[0]) for r in results}

            nuke_status = {
                '1': ("\x0304Nuked\x03", "\x0304"), '2': ("\x0303UnNuked\x03", "\x0303"),
                '3': ("\x0305ModNuked\x03", "\x0305"), '4': ("\x0305DelPred\x03", "\x0305"),
                '5': ("\x0303UnDelPred\x03", "\x0303"),
            }

            messages = []
            for result in results:
                (releasename, section, unixtime, files, size, grp,
                 genre, nuked, reason, nukenet) = result
                section_formatted = self.section_colors.get(section, section)
                time_ago_str, time_color = self.format_time_ago(unixtime)
                pretime_formatted = datetime.utcfromtimestamp(unixtime).strftime("%Y-%m-%d %H:%M:%S GMT")
                time_ago = f"{time_color}{time_ago_str}\x03"
                pretime_colored = f"{time_color}{pretime_formatted}\x03"

                nfo_text, sfv_text, srr_text = link_futures[releasename].result()
                info_string = f"[ \x033INFO\x03: {size} MB, {files} Files ] " if size and files else ""
                section_and_genre = (f"[ {section_formatted} / {genre} ]"
                                     if genre and genre.lower() != 'null' else f"[ {section_formatted} ]")
                status, color = nuke_status.get(nuked, ("", ""))
                nuked_details = (f"[ {status}: {color}{reason or 'No reason'}\x03 => "
                                 f"{color}{nukenet or 'Unknown'}\x03 ]" if status else "")
                messages.append(
                    f"\x033[ PRED ]\x03 [ {releasename} ] "
                    f"[ \x033TIME\x03: {time_ago} / {pretime_colored} ] "
                    f"in {section_and_genre} {info_string}{nuked_details}"
                    f"{nfo_text}{sfv_text}{srr_text}"
                )

            for message in messages:
                irc.queueMsg(ircmsgs.privmsg(msg.nick, message))
        except mysql.connector.Error as e:
            self.log.error(f"Database error {e.errno}: {e.msg}")
            irc.reply("Database error occurred")
        except ValueError as e:
            irc.reply(f"Invalid input: {e}")

    dupe = commands.wrap(dupe, ['text'])

    # =====
    # GROUP
    # =====
    def group(self, irc, msg, args, groupname):
        """<group name> - Show release/nuke statistics for a group."""
        try:
            with self.db_connection() as conn:
                cursor = conn.cursor()
                cursor.execute("""
                    SELECT COUNT(*) AS total_releases,
                        SUM(nuked = '1') AS nukes, SUM(nuked = '2') AS unnukes,
                        SUM(nuked = '3') AS modnukes, SUM(nuked = '4') AS delpres,
                        SUM(nuked = '5') AS undelpres,
                        MIN(unixtime) AS first_pre_time, MAX(unixtime) AS last_pre_time,
                        (SELECT releasename FROM releases WHERE grp = %s ORDER BY unixtime ASC LIMIT 1),
                        (SELECT releasename FROM releases WHERE grp = %s ORDER BY unixtime DESC LIMIT 1)
                    FROM releases WHERE grp = %s
                """, (groupname, groupname, groupname))
                result = cursor.fetchone()
                if not result or not result[0]:
                    irc.reply(f"[ \x0305Nothing found, that makes me a sad pre bot :-(\x03 ]")
                    return

                (total, nukes, unnukes, modnukes, delpres, undelpres,
                 first_time, last_time, first_release, last_release) = result

                if first_time:
                    s, c = self.format_time_ago(first_time)
                    first_time_fmt = f"{c}{s}\x03"
                else:
                    first_time_fmt = "N/A"
                if last_time:
                    s, c = self.format_time_ago(last_time)
                    last_time_fmt = f"{c}{s}\x03"
                else:
                    last_time_fmt = "N/A"

                irc.reply(f"\x033[ GROUP ]\x03 [ {groupname} ] [ \x033Releases\x03: {total} ] "
                          f"[ \x0305NUKES\03: {nukes} ] [ \x0305MODNUKES\03: {modnukes} ] "
                          f"[ \x033UNNUKES\03: {unnukes} ] [ \x0305DELPRES\03: {delpres} ] "
                          f"[ \x033UNDELPRES\03: {undelpres} ]")
                if first_release:
                    irc.reply(f"\x037[ FIRST RELEASE\x03 ] {first_release} pred [ {first_time_fmt} ]")
                if last_release:
                    irc.reply(f"\x033[ LAST RELEASE\x03 ] {last_release} pred [ {last_time_fmt} ]")
        except mysql.connector.Error as e:
            self.log.error(f"Database error {e.errno}: {e.msg}")
            irc.reply("Database error occurred")
        except ValueError as e:
            irc.reply(f"Invalid input: {e}")

    group = commands.wrap(group, ['text'])

    # ========
    # LASTNUKE
    # ========
    def _last_by_type(self, irc, nuked_value, label, label_color, groupname):
        """Shared helper for the last-{nuke,unnuke,modnuke,delpre,undelpre} commands."""
        try:
            with self.db_connection() as conn:
                cursor = conn.cursor()
                query = """
                    SELECT releasename, unixtime, section, reason, nukenet
                    FROM releases WHERE nuked = %s
                """
                params = [nuked_value]
                if groupname:
                    query += " AND grp = %s"
                    params.append(groupname)
                query += " ORDER BY unixtime DESC LIMIT 1"
                cursor.execute(query, params)
                result = cursor.fetchone()

            if not result:
                if groupname:
                    irc.reply(f"[ \x0305Nothing found, that makes me a sad pre bot :-(\x03 ]")
                return

            releasename, unixtime, section, reason, nukenet = result
            section_formatted = self.section_colors.get(section, section)
            time_ago_str, time_color = self.format_time_ago(unixtime)
            pretime_formatted = datetime.utcfromtimestamp(unixtime).strftime("%Y-%m-%d %H:%M:%S GMT")
            time_ago = f"{time_color}{time_ago_str}\x03"
            pretime_colored = f"{time_color}{pretime_formatted}\x03"
            irc.reply(
                f"[ \x03{label_color}{label}\x03 ] [ {releasename} ] pred [ {time_ago} / {pretime_colored} ] "
                f"in [ {section_formatted} ] [ \x03{label_color}{reason or 'Unknown reason'}\x03 => "
                f"\x03{label_color}{nukenet or 'Unknown'}\x03 ]"
            )
        except mysql.connector.Error as e:
            self.log.error(f"Database error {e.errno}: {e.msg}")
            irc.reply("Database error occurred")
        except ValueError as e:
            irc.reply(f"Invalid input: {e}")

    @wrap([optional('text')])
    def lastnuke(self, irc, msg, args, groupname=None):
        """[<group>] - Show the most recent nuked release."""
        self._last_by_type(irc, '1', 'NUKED', '05', groupname)

    @wrap([optional('text')])
    def lastunnuke(self, irc, msg, args, groupname=None):
        """[<group>] - Show the most recent unnuked release."""
        self._last_by_type(irc, '2', 'UNNUKED', '03', groupname)

    @wrap([optional('text')])
    def lastmodnuke(self, irc, msg, args, groupname=None):
        """[<group>] - Show the most recent modnuked release."""
        self._last_by_type(irc, '3', 'MODNUKED', '05', groupname)

    @wrap([optional('text')])
    def lastdelpre(self, irc, msg, args, groupname=None):
        """[<group>] - Show the most recent delpre release."""
        self._last_by_type(irc, '4', 'DELPRED', '05', groupname)

    @wrap([optional('text')])
    def lastundelpre(self, irc, msg, args, groupname=None):
        """[<group>] - Show the most recent undelpre release."""
        self._last_by_type(irc, '5', 'UNDELPRED', '03', groupname)

    # =======
    # SECTION
    # =======
    def section(self, irc, msg, args, section=None):
        """[<section>] - Show the 10 most recent releases, optionally by section."""
        try:
            with self.db_connection() as conn:
                cursor = conn.cursor()
                query = """
                    SELECT releasename, unixtime, section, reason, nukenet, size, files, nuked
                    FROM releases WHERE 1=1
                """
                params = []
                if section:
                    query += " AND section = %s"
                    params.append(section)
                query += " ORDER BY unixtime DESC LIMIT 10"
                cursor.execute(query, params)
                results = cursor.fetchall()

            if not results:
                irc.reply(f"[ \x0305No releases found in section: {section or 'all sections'}, "
                          f"that makes me a sad pre bot :-(\x03 ]")
                return

            irc.reply(f"PM'ing last 10 results from {section or 'all sections'} to {msg.nick}")

            for result in results:
                releasename, unixtime, sec, reason, nukenet, size, files, nuked = result
                section_formatted = self.section_colors.get(sec, sec)
                time_ago_str, time_color = self.format_time_ago(unixtime)
                pretime_formatted = datetime.utcfromtimestamp(unixtime).strftime("%Y-%m-%d %H:%M:%S GMT")
                time_ago = f"{time_color}{time_ago_str}\x03"
                pretime_colored = f"{time_color}{pretime_formatted}\x03"
                info_string = f"[ INFO: {size} MB, {files} Files ] " if size and files else ""
                if nuked == '1':
                    nuked_details = f"[ \x0304Nuked\x03: \x0304{reason or 'No reason'}\x03 => \x0304{nukenet or 'Unknown'}\x03 ]"
                elif nuked == '2':
                    nuked_details = f"[ \x0303UnNuked\x03: \x0303{reason or 'No reason'}\x03 => \x0303{nukenet or 'Unknown'}\x03 ]"
                elif nuked == '3':
                    nuked_details = f"[ \x0305ModNuked\x03: \x0305{reason or 'No reason'}\x03 => \x0305{nukenet or 'Unknown'}\x03 ]"
                elif nuked == '4':
                    nuked_details = f"[ \x0305DelPred\x03: \x0305{reason or 'No reason'}\x03 => \x0305{nukenet or 'Unknown'}\x03 ]"
                elif nuked == '5':
                    nuked_details = f"[ \x0304UnDelPred\x03: \x0305{reason or 'No reason'}\x03 => \x0305{nukenet or 'Unknown'}\x03 ]"
                else:
                    nuked_details = ""
                irc.reply(
                    f"[ \x033PRED\x03 ] [ {releasename} ] pred [ {time_ago} / {pretime_colored} ] "
                    f"in [ {section_formatted} ] {info_string}{nuked_details}",
                    private=True
                )
        except mysql.connector.Error as e:
            self.log.error(f"Database error {e.errno}: {e.msg}")
            irc.reply("Database error occurred")
        except ValueError as e:
            irc.reply(f"Invalid input: {e}")

    section = commands.wrap(section, ['text'])

    # ===================
    # DATABASE STATISTICS
    # ===================
    def _get_db_stats(self):
        """Read maintained counters (releases_stats) + two indexed lookups."""
        try:
            start_of_today = datetime.combine(date.today(), datetime_time.min).timestamp()
            with self.db_connection() as conn:
                cursor = conn.cursor()
                cursor.execute("""
                    SELECT s.total, s.url_count, s.nukes, s.unnukes, s.modnukes,
                        s.delpres, s.undelpres,
                        (SELECT COUNT(*) FROM releases WHERE unixtime >= %s) AS today,
                        (SELECT releasename FROM releases ORDER BY unixtime DESC LIMIT 1) AS last_pre
                    FROM releases_stats s WHERE s.id = 1
                """, (int(start_of_today),))
                return cursor.fetchone()
        except Exception as e:
            self.log.error(f"Database stats error: {e}")
            return None

    def db(self, irc, msg, args):
        """preDB stats — reads maintained counters, returns instantly."""
        stats = self._get_db_stats()
        if not stats:
            irc.reply("Error retrieving database stats")
            return
        total, url_count, nuked, unnuked, modnuked, delpred, undelpred, today, last_pre = stats
        hr = self.human_readable_number
        irc.reply(
            f"[ PRE DATABASE ] [ \x033RELEASES\x03: {hr(total or 0)} ] "
            f"[ \x033TODAY\x03: {hr(today or 0)} ] [ \x0303URLS\x03: {hr(url_count or 0)} ] "
            f"[ \x034NUKES\x03: {hr(nuked or 0)} ] [ \x033UNNUKES\x03: {hr(unnuked or 0)} ] "
            f"[ \x035MODNUKES\x03: {hr(modnuked or 0)} ] [ \x034DELPRES\x03: {hr(delpred or 0)} ] "
            f"[ \x033UNDELPRES\x03: {hr(undelpred or 0)} ] "
            f"[ \x0306Last Pre\x03: {last_pre or 'None'} ]"
        )

    # ========
    # NEW NUKES LISTINGS
    # ========
    def _list_pending(self, irc, msg, record_id, label):
        """Shared lister for +newnukes / +newunnukes / +newmodnukes."""
        try:
            with self.db_connection() as conn:
                cursor = conn.cursor()
                if record_id:
                    try:
                        rid = int(record_id)
                    except ValueError:
                        irc.reply(f"Invalid ID. Usage: +new{label}s [<id>]")
                        return
                    cursor.execute("""
                        SELECT id, releasename, reason, nukenet, unixtime, section, grp, files, size
                        FROM new_nukes WHERE id = %s
                    """, (rid,))
                    result = cursor.fetchone()
                    if not result:
                        irc.reply(f"Pending {label} ID {record_id} not found")
                        return
                    rid_val, releasename, reason, nukenet, unixtime = result[:5]
                    irc.reply(
                        f"[ \x0305PENDING {label.upper()}\x03 ] ID: {rid_val} | {releasename} | "
                        f"Reason: {reason} | Network: {nukenet} | Time: {self.format_unixtime(unixtime)}",
                        private=True
                    )
                else:
                    cursor.execute("""
                        SELECT id, releasename, reason, nukenet, unixtime
                        FROM new_nukes ORDER BY unixtime DESC LIMIT 20
                    """)
                    results = cursor.fetchall()
                    if not results:
                        irc.reply(f"No pending {label}s")
                        return
                    irc.reply(f"Sending {len(results)} pending {label}s to {msg.nick}")
                    for rid, releasename, reason, nukenet, unixtime in results:
                        irc.reply(
                            f"[ ID: {rid} ] [ Release: {releasename} ] "
                            f"[ Reason: {reason} => Network: {nukenet} ] "
                            f"[ Time: {self.format_unixtime(unixtime)} ]",
                            private=True
                        )
        except mysql.connector.Error as e:
            self.log.error(f"Database error {e.errno}: {e.msg}")
            irc.reply("Database error occurred")
        except ValueError as e:
            irc.reply(f"Invalid input: {e}")

    def newnukes(self, irc, msg, args, nuke_id=None):
        """[<id>] - List pending nukes or show one."""
        self._list_pending(irc, msg, nuke_id, 'nuke')

    newnukes = commands.wrap(newnukes, [optional('text')])

    def newunnukes(self, irc, msg, args, unnuke_id=None):
        """[<id>] - List pending unnukes or show one."""
        self._list_pending(irc, msg, unnuke_id, 'unnuke')

    newunnukes = commands.wrap(newunnukes, [optional('text')])

    def newmodnukes(self, irc, msg, args, modnuke_id=None):
        """[<id>] - List pending modnukes or show one."""
        self._list_pending(irc, msg, modnuke_id, 'modnuke')

    newmodnukes = commands.wrap(newmodnukes, [optional('text')])

    # =======
    # PENDING COUNTS
    # =======
    def pending(self, irc, msg, args):
        """Show counts of pending nukes, unnukes, and modnukes."""
        try:
            with self.db_connection() as conn:
                cursor = conn.cursor()
                cursor.execute("SELECT nuked, COUNT(*) FROM new_nukes GROUP BY nuked")
                counts = {'1': 0, '2': 0, '3': 0, '4': 0, '5': 0}
                for nuked_type, count in cursor.fetchall():
                    if nuked_type in counts:
                        counts[nuked_type] = count
                    else:
                        self.log.warning(f"Unexpected nuked value: {nuked_type}")
                irc.reply(f"\x0305Nukes\x03: {counts['1']} | \x0303Unnukes\x03: {counts['2']} | "
                          f"\x0305Modnukes\x03: {counts['3']}")
        except mysql.connector.Error as e:
            self.log.error(f"Database error {e.errno}: {e.msg}")
            irc.reply("Database error occurred")
        except ValueError as e:
            irc.reply(f"Invalid input: {e}")

    pending = commands.wrap(pending, [])

    # ================
    # ARG VALIDATION
    # ================
    def _validate_move_args(self, args, expected_nuked_type):
        """Validate arguments for move commands."""
        if not isinstance(args, list) or len(args) < 2:
            return None, "Usage: +move<command> <id> <unixtime> [<section>]"
        try:
            record_id = int(args[0])
            if record_id <= 0:
                return None, "Error: ID must be a positive integer"
        except ValueError:
            return None, "Error: ID must be a valid integer"
        try:
            unixtime = int(args[1])
            current = int(time.time())
            if unixtime > current + 3600:
                return None, "Error: Unixtime cannot be more than 1 hour in the future"
            if unixtime < 946684800:
                return None, "Error: Unixtime is too old (before year 2000)"
        except ValueError:
            return None, "Error: Unixtime must be a valid integer"
        section = None
        if len(args) > 2:
            section = ' '.join(args[2:]).strip()
            if not re.match(r'^[a-zA-Z0-9\s\-_]+$', section):
                return None, ("Error: Section contains invalid characters "
                              "(allowed: letters, numbers, spaces, hyphens, underscores)")
            section = section[:50].upper()
        return {'id': record_id, 'unixtime': unixtime, 'section': section,
                'expected_type': expected_nuked_type}, None

    def _validate_delete_args(self, args, expected_nuked_type):
        """Validate arguments for delete commands."""
        if not isinstance(args, list) or len(args) < 1:
            return None, "Usage: +delete<command> <id>"
        try:
            record_id = int(args[0])
            if record_id <= 0:
                return None, "Error: ID must be a positive integer"
        except ValueError:
            return None, "Error: ID must be a valid integer"
        return {'id': record_id, 'expected_type': expected_nuked_type}, None

    # ========
    # MOVE / DELETE
    # ========
    @admin_only
    def movenuke(self, irc, msg, args, argtext=None):
        """<id> [<unixtime>] [<section>] - Move a pending nuke to the main DB (pre time/section auto-filled from predb if omitted)."""
        parts = list(argtext) if argtext else []
        if not parts:
            irc.reply("Usage: +movenuke <id> [<unixtime>] [<section>]")
            return
        try:
            nuke_id = int(parts[0])
        except ValueError:
            irc.reply("Error: ID must be a valid integer")
            return
        new_unixtime = None
        section = None
        rest = parts[1:]
        if rest and rest[0].isdigit() and len(rest[0]) >= 9:
            new_unixtime = int(rest[0])
            rest = rest[1:]
        if rest:
            section = rest[-1]
        self._move_record(irc, nuke_id, new_unixtime, section, '1', 'nuke')

    movenuke = commands.wrap(movenuke, [many('something')])

    @admin_only
    def moveunnuke(self, irc, msg, args):
        """<id> <unixtime> [<section>] - Move a pending unnuke to the main DB."""
        params, error = self._validate_move_args(args, '2')
        if error:
            irc.reply(error)
            return
        self._move_record(irc, params['id'], params['unixtime'], params['section'],
                          '2', 'unnuke', auto_lookup=False)

    @admin_only
    def movemodnuke(self, irc, msg, args):
        """<id> [<unixtime>] [<section>] - Move a pending modnuke to the main DB (auto-filled from predb if omitted)."""
        parts = list(args) if args else []
        if not parts:
            irc.reply("Usage: +movemodnuke <id> [<unixtime>] [<section>]")
            return
        try:
            modnuke_id = int(parts[0])
        except ValueError:
            irc.reply("Error: ID must be a valid integer")
            return
        new_unixtime = None
        section = None
        rest = parts[1:]
        if rest and rest[0].isdigit() and len(rest[0]) >= 9:
            new_unixtime = int(rest[0])
            rest = rest[1:]
        if rest:
            section = rest[-1]
        self._move_record(irc, modnuke_id, new_unixtime, section, '3', 'modnuke')

    def _move_record(self, irc, record_id, new_unixtime, section,
                     expected_type, type_name, auto_lookup=True):
        """Shared logic for move{nuke,unnuke,modnuke}: verify type, (auto-fill
        pre time/section/size/files from predb when allowed), insert, delete."""
        type_names = {'1': 'nuke', '2': 'unnuke', '3': 'modnuke', '4': 'delpre', '5': 'undelpre'}
        try:
            with self.db_connection() as conn:
                cursor = conn.cursor()
                cursor.execute(
                    "SELECT releasename, reason, nukenet, grp, nuked FROM new_nukes WHERE id = %s",
                    (record_id,)
                )
                result = cursor.fetchone()
                if not result:
                    irc.reply(f"Error: Pending {type_name} ID {record_id} not found")
                    return
                releasename, reason, nukenet, grp, nuked_type = result
                if nuked_type != expected_type:
                    actual = type_names.get(nuked_type, 'unknown')
                    irc.reply(f"Error: ID {record_id} is a {actual}, not a {type_name}. "
                              f"Use +move{actual} instead.")
                    return

                source = "manual"
                pre_row = None
                if new_unixtime is None:
                    if not auto_lookup:
                        irc.reply(f"Usage: +move{type_name} <id> <unixtime> [<section>]")
                        return
                    pre_row = self._lookup_pre(releasename)
                    if pre_row is None:
                        irc.reply(f"Error: No pre found on predb.club/predb.net for '{releasename}'. "
                                  f"Supply time manually: +move{type_name} {record_id} <unixtime> [<section>]")
                        return
                    new_unixtime = int(pre_row["preAt"])
                    source = pre_row.get("_source", "predb")

                if section is None and pre_row and pre_row.get("cat"):
                    section = self._normalize_section(pre_row["cat"], releasename)

                api_size = pre_row.get("size") if pre_row else None
                api_files = pre_row.get("files") if pre_row else None

                cursor.execute("SELECT releasename FROM releases WHERE releasename = %s", (releasename,))
                if cursor.fetchone():
                    irc.reply(f"Error: Release '{releasename}' already exists in main database")
                    return

                cursor.execute(
                    """INSERT INTO releases
                       (releasename, section, unixtime, grp, reason, nukenet, nuked, size, files)
                       VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s)""",
                    (releasename, section or "UNKNOWN", new_unixtime, grp,
                     reason, nukenet, nuked_type, api_size, api_files),
                )
                if cursor.rowcount != 1:
                    conn.rollback()
                    irc.reply("Error: Failed to insert into main database")
                    return
                cursor.execute("DELETE FROM new_nukes WHERE id = %s", (record_id,))
                if cursor.rowcount != 1:
                    conn.rollback()
                    irc.reply(f"Error: Failed to delete from pending {type_name}s")
                    return
                conn.commit()

                safe_section = section or "UNKNOWN"
                section_formatted = self.section_colors.get(safe_section, safe_section)
                extra = (f" | \x033INFO\x03: {api_size} MB Files, in {api_files} Files"
                         if pre_row else "")
                irc.reply(f"Moved: {releasename} to main database | Section: {section_formatted} | "
                          f"Unixtime: {self.format_unixtime(new_unixtime)} [{source}]{extra}")
        except mysql.connector.Error as e:
            self.log.error(f"Database error {e.errno}: {e.msg}")
            irc.reply("Database error occurred")
        except ValueError as e:
            irc.reply(f"Invalid input: {e}")

    def _delete_record(self, irc, record_id, expected_type, type_name):
        """Shared logic for delete{nuke,unnuke,modnuke}."""
        type_names = {'1': 'nuke', '2': 'unnuke', '3': 'modnuke', '4': 'delpre', '5': 'undelpre'}
        try:
            with self.db_connection() as conn:
                cursor = conn.cursor()
                cursor.execute("SELECT nuked FROM new_nukes WHERE id = %s", (record_id,))
                result = cursor.fetchone()
                if not result:
                    irc.reply(f"Error: Pending {type_name} ID {record_id} not found")
                    return
                nuked_type = result[0]
                if nuked_type != expected_type:
                    actual = type_names.get(nuked_type, 'unknown')
                    irc.reply(f"Error: ID {record_id} is a {actual}, not a {type_name}. "
                              f"Use +delete{actual} instead.")
                    return
                cursor.execute("DELETE FROM new_nukes WHERE id = %s", (record_id,))
                conn.commit()
                if cursor.rowcount > 0:
                    irc.reply(f"Deleted pending {type_name} ID: {record_id}")
                else:
                    irc.reply(f"Error: Failed to delete pending {type_name} ID: {record_id}")
        except mysql.connector.Error as e:
            self.log.error(f"Database error in delete{type_name}: {e}")
            irc.reply(f"Database error: {e.msg}")
        except Exception as e:
            self.log.error(f"Unexpected error in delete{type_name}: {e}")
            irc.reply("An unexpected error occurred")

    @admin_only
    def deletenuke(self, irc, msg, args):
        """<id> - Delete a pending nuke."""
        params, error = self._validate_delete_args(args, '1')
        if error:
            irc.reply(error)
            return
        self._delete_record(irc, params['id'], '1', 'nuke')

    deletenuke = commands.wrap(deletenuke, ['text'])

    def deleteunnuke(self, irc, msg, args):
        """<id> - Delete a pending unnuke."""
        params, error = self._validate_delete_args(args, '2')
        if error:
            irc.reply(error)
            return
        self._delete_record(irc, params['id'], '2', 'unnuke')

    deleteunnuke = commands.wrap(deleteunnuke, ['text'])

    def deletemodnukes(self, irc, msg, args):
        """<id> - Delete a pending modnuke."""
        params, error = self._validate_delete_args(args, '3')
        if error:
            irc.reply(error)
            return
        self._delete_record(irc, params['id'], '3', 'modnuke')

    deletemodnukes = commands.wrap(deletemodnukes, ['text'])

    # ===============
    # CHANGE UNIXTIME / SECTION
    # ===============
    @admin_only
    def unixtime(self, irc, msg, args):
        """<releasename> <unixtime> - Update the unixtime for a release."""
        if len(args) < 2:
            irc.reply("Usage: +unixtime <releasename> <unixtime>")
            return
        new_unixtime = args[-1]
        releasename = " ".join(args[:-1])
        try:
            new_unixtime = int(new_unixtime)
        except ValueError:
            irc.reply("Error: unixtime must be a valid integer.")
            return
        try:
            with self.db_connection() as conn:
                cursor = conn.cursor()
                cursor.execute("UPDATE releases SET unixtime = %s WHERE releasename = %s",
                               (new_unixtime, releasename))
                if cursor.rowcount > 0:
                    conn.commit()
                    irc.reply(f"Updated unixtime for release: {releasename} to {new_unixtime}.")
                else:
                    irc.reply(f"Release {releasename} not found in the database.")
        except mysql.connector.Error as e:
            self.log.error(f"MySQL database error during unixtime change: {e}")
            irc.reply(f"Error during unixtime change: {e}")
        except ValueError as e:
            irc.reply(f"Invalid input: {e}")

    @admin_only
    def chgsec(self, irc, msg, args):
        """<releasename> <new_section> - Update the section for a release."""
        if len(args) < 2:
            irc.reply("Usage: !chgsec <releasename> <new_section>")
            return
        releasename, new_section = args[0], args[1]
        try:
            with self.db_connection() as conn:
                cursor = conn.cursor()
                cursor.execute("UPDATE releases SET section = %s WHERE releasename = %s",
                               (new_section, releasename))
                if cursor.rowcount > 0:
                    conn.commit()
                    irc.reply(f"Updated section for release: {releasename} to {new_section}.")
                else:
                    irc.reply(f"Release {releasename} not found in the database.")
        except mysql.connector.Error as e:
            self.log.error(f"MySQL database error during section change: {e}")
            irc.reply(f"Error during section change: {e}")
        except ValueError as e:
            irc.reply(f"Invalid input: {e}")

    # =======
    # PREHELP
    # =======
    def prehelp(self, irc, msg, args):
        """Send help about the pre commands in a private message."""
        if irc.isChannel(msg.args[0]):
            irc.reply(f"sending prehelp to {msg.nick} in PM", private=False)
        help_messages = [
            "\x02\x1f:: PREHELP ::\x1f\x02",
            " ",
            "+pre <releasename>: To search for one specific result.",
            "+dupe <part of the releasename>: Last 10 in private",
            "+group <group name>: Shows group stats of the specified group, in private",
            "+lastnuke <group>: Shows last nuked release in private (Groupname is optional).",
            "+lastunnuke <group>: Shows last unnuked release in private (Groupname is optional).",
            "+lastmodnuke <group>: Shows last modnuked release in private (Groupname is optional).",
            "+section <section> : Shows last 10 releases in the selected section",
            "+db : Shows statistics of the DataBase.",
        ]
        for message in help_messages:
            irc.reply(message, to=msg.nick, private=True, notice=False)

    def die(self):
        """Cleanup on unload."""
        self.log.info("PreDBQuery plugin shutting down, cleaning up resources...")
        if hasattr(self, 'link_pool'):
            self.link_pool.shutdown(wait=False, cancel_futures=True)
        if hasattr(self, 'links') and hasattr(self.links, 'session'):
            self.links.session.close()
        self.log.info("PreDBQuery plugin cleanup complete")


Class = PreDBQuery
