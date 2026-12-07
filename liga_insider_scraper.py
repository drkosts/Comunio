"""
Scraper für öffentlich zugängliche LigaInsider-Seiten.

KEIN Login nötig — wir scrapen nur Seiten, die auch ohne Account erreichbar
sind (Verletzungen-Übersicht, Bundesliga-News). Damit landen keine
LigaInsider-Credentials in .env oder git.

Quellen:
    /bundesliga/verletzte-und-gesperrte-spieler/  → LigaInsiderInjuries
    /bundesliga-news/uebersicht/{1..9}/          → LigaInsiderNews

Hygiene:
    - User-Agent-Header, damit LigaInsider uns als Bot identifizieren kann
      (kein Mimikry als Browser)
    - 1 Sekunde Pause zwischen Requests
    - Defensive Parser: wenn die Struktur sich ändert, wird geloggt und
      übersprungen statt zu crashen
"""

import logging
import re
import time
from datetime import datetime, timedelta, timezone
from urllib.parse import urljoin

import requests
from bs4 import BeautifulSoup

BASE_URL = "https://ligainsider.de"
USER_AGENT = "ComunioBot/1.0 (+hobby-project)"

REQUEST_TIMEOUT = 30
POLITE_SLEEP_SECONDS = 1.0

logger = logging.getLogger(__name__)


# ---------------------------------------------------------------------------
# Hilfsfunktionen
# ---------------------------------------------------------------------------


def _fetch(url: str) -> BeautifulSoup:
    """Holt eine HTML-Seite und gibt sie als BeautifulSoup-Doc zurück."""
    headers = {"User-Agent": USER_AGENT, "Accept": "text/html,application/xhtml+xml"}
    response = requests.get(url, headers=headers, timeout=REQUEST_TIMEOUT)
    response.raise_for_status()
    time.sleep(POLITE_SLEEP_SECONDS)
    return BeautifulSoup(response.text, "html.parser")


def _parse_player_url(href: str) -> dict:
    """Extrahiert Slug und LigaInsider-ID aus einer URL wie /karim-adeyemi_23718/."""
    match = re.search(r"/([^/]+?)_(\d+)(?:/|$)", href or "")
    if not match:
        return {}
    return {"player_slug": match.group(1), "liga_insider_player_id": int(match.group(2))}


def _now() -> datetime:
    """UTC-Zeitstempel für den Snapshot."""
    return datetime.now(timezone.utc)


# ---------------------------------------------------------------------------
# Verletzungen / Sperren
# ---------------------------------------------------------------------------

# Mapping von Icon-Pfad zu lesbarem Status. Die Dateinamen könnten sich
# ändern, deshalb mit Fallback: alles, was nicht passt, wird als "Unbekannt"
# geloggt.
_BADGE_ALT_BY_STATUS = {
    "verletzt": "Verletzung",
    "verletzung": "Verletzung",
    "angeschlagen": "Angeschlagen",
    "sperre": "Sperre",
    "gesperrt": "Sperre",
    "topnews": "Topnews",
}


def _parse_injuries_page(html: BeautifulSoup) -> list[dict]:
    """Parst die Verletzungen-Übersicht.

    Struktur (Stand 2026-07-23):
        <div class="personal_table personal_table_top">
            <h2>Vereinsname</h2>
            <div class="small_table_holder">
                <div class="small_table_row">
                    <div class="small_table_column1 pull-left">
                        <a href="/slug_id/">Spielername</a>
                    </div>
                    <div class="small_table_column">Grund</div>
                    <div class="small_table_column">Fehlt seit</div>
                </div>
            </div>
        </div>
    """
    docs = []
    holder_blocks = html.find_all("div", class_="small_table_holder")
    for holder in holder_blocks:
        # Club-Name: vorhergehender h2/h3/h4 im gleichen personal_table
        personal_table = holder.find_parent("div", class_="personal_table")
        club_name = None
        if personal_table:
            header = personal_table.find(["h2", "h3", "h4"])
            if header:
                club_name = header.get_text(strip=True)

        for row in holder.find_all("div", class_="small_table_row"):
            columns = row.find_all("div", class_=re.compile(r"^small_table_column"))
            if len(columns) < 3:
                logger.debug("Überspringe Zeile mit %d Spalten", len(columns))
                continue

            player_link = columns[0].find("a")
            player_name = player_link.get_text(strip=True) if player_link else columns[0].get_text(strip=True)
            player_url = player_link.get("href") if player_link else None
            player_meta = _parse_player_url(player_url) if player_url else {}

            docs.append({
                "player_name": player_name,
                "club_name": club_name,
                "reason": columns[1].get_text(strip=True),
                "missing_since": columns[2].get_text(strip=True),
                "source_url": urljoin(BASE_URL, player_url) if player_url else None,
                **player_meta,
            })
    return docs


def process_injuries_snapshot(db) -> int:
    """Holt die Verletzungen-Übersicht und persistiert sie."""
    url = f"{BASE_URL}/bundesliga/verletzte-und-gesperrte-spieler/"
    html = _fetch(url)
    entries = _parse_injuries_page(html)
    if not entries:
        logger.warning("LigaInsider-Verletzungen: 0 Einträge, Struktur möglicherweise geändert")
        return 0

    fetched_at = _now()
    for entry in entries:
        entry["fetched_at"] = fetched_at

    db.get_collection("LigaInsiderInjuries").insert_many(entries)
    logger.info("LigaInsider-Verletzungen: %d Einträge geschrieben", len(entries))
    return len(entries)


# ---------------------------------------------------------------------------
# News-Stream
# ---------------------------------------------------------------------------

# Pattern zum Parsen relativer Zeitangaben ("Vor 1 Std.", "Vor 55 Min.", "Gestern")
_RELATIVE_TIME_RE = re.compile(r"^\s*Vor\s+(\d+)\s+(Std|Min)\.?\s*$", re.I)
_NUMBER_RE = re.compile(r"\d+")


def _parse_relative_time(text: str, now: datetime) -> datetime | None:
    """Wandelt 'Vor 1 Std.' / 'Vor 55 Min.' / 'Gestern' in einen Zeitstempel.

    Wichtig: das ist eine Annäherung. Für die Modellanalyse reicht
    Tagesgenauigkeit; minutengenaues Tracking wäre nur bei deutlich mehr
    Server-Aufwand möglich.
    """
    text = text.strip()
    m = _RELATIVE_TIME_RE.match(text)
    if m:
        n = int(m.group(1))
        unit = m.group(2).lower()
        seconds_per_unit = {"std": 3600, "min": 60}[unit]
        return now - timedelta(seconds=n * seconds_per_unit)
    if text.lower() == "gestern":
        return now - timedelta(days=1)
    return None


def _parse_news_page(html: BeautifulSoup, now: datetime) -> list[dict]:
    """Parst eine News-Seite.

    Struktur (Stand 2026-07-23):
        <div class="feature_column_row">
            <div class="feature_column pull-left">
                <a href="/slug_id/...">Spielername</a>
                <a href="/slug_id/...">Titel</a>
                <span>Vor 1 Std.</span>
                <span>24</span>  <!-- Reaktionen -->
                <img alt="Angeschlagen" />  <!-- Kategorie-Badge -->
            </div>
        </div>
    """
    docs = []
    # feature_column_row fasst die Artikel zusammen; wir nehmen das als
    # Iterations-Einheit, weil jedes feature_column_pull-left ein Artikel ist.
    for col in html.find_all("div", class_="feature_column"):
        # Badge-Bild (Kategorie). Es gibt mehrere Bilder pro Spalte:
        # Spieler-Photo, Team-Logos, ggf. Topnews-Badge, Kategorie-Badge.
        # Die Kategorie-Bilder liegen unter /icons/new/small/ im CDN.
        category = None
        for img in col.find_all("img"):
            src = img.get("src", "")
            alt = img.get("alt", "").strip()
            if not alt:
                continue
            if "/icons/new/small/" in src or src.endswith("/misc/topnews.png"):
                category = _BADGE_ALT_BY_STATUS.get(alt.lower(), alt)
                break

        # Links innerhalb der Spalte
        article_links = col.find_all("a", href=True)
        player_url = None
        title = None
        player_name = None
        for link in article_links:
            href = link["href"]
            text = link.get_text(strip=True)
            if not text:
                continue
            if player_url is None and re.search(r"/[a-z0-9-]+_\d+/", href):
                player_url = href
                player_name = text
            elif title is None and len(text) > 15:
                title = text

        if not player_url or not title:
            continue

        # Zeit + Reaktionen
        col_text = col.get_text(" ", strip=True)
        time_match = re.search(r"(Vor\s+\d+\s+(?:Std|Min)\.?|Gestern)", col_text)
        published_at = _parse_relative_time(time_match.group(1), now) if time_match else None

        # Reaktionszahl: am Ende der Spalte, isoliert
        reaction_match = re.search(r"\b(\d{1,4})\s*$", col_text)
        reactions = int(reaction_match.group(1)) if reaction_match else None

        meta = _parse_player_url(player_url)
        docs.append({
            "title": title,
            "player_name": player_name,
            "url": urljoin(BASE_URL, player_url),
            "category": category,
            "published_at": published_at,
            "reactions": reactions,
            **meta,
        })

    return docs


def process_news_snapshot(db, max_pages: int = 9) -> int:
    """Holt den Bundesliga-News-Stream (mehrere Seiten)."""
    now = datetime.now(timezone.utc)
    all_docs: list[dict] = []

    for page in range(1, max_pages + 1):
        url = (
            f"{BASE_URL}/bundesliga-news/uebersicht/"
            if page == 1
            else f"{BASE_URL}/bundesliga-news/uebersicht/{page}/"
        )
        try:
            html = _fetch(url)
        except requests.HTTPError as e:
            logger.warning("LigaInsider-News Seite %d: HTTP %s — überspringe", page, e.response.status_code if e.response else "?")
            continue
        entries = _parse_news_page(html, now)
        logger.info("LigaInsider-News Seite %d: %d Einträge", page, len(entries))
        all_docs.extend(entries)

    if not all_docs:
        logger.warning("LigaInsider-News: 0 Einträge über alle Seiten")
        return 0

    # Dedupe innerhalb des Snapshots (mehrere Links pro Artikel)
    seen = set()
    unique = []
    for d in all_docs:
        if d["url"] in seen:
            continue
        seen.add(d["url"])
        d["fetched_at"] = now
        unique.append(d)

    db.get_collection("LigaInsiderNews").insert_many(unique)
    logger.info("LigaInsider-News: %d eindeutige Artikel geschrieben", len(unique))
    return len(unique)
