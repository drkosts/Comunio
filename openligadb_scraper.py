"""
Scraper für OpenLigaDB — Bundesliga-Spielplan, Tabelle, Teams.

OpenLigaDB ist ein Community-Projekt, kein Key nötig, keine Rate Limits
(spürbar). Endpunkte:
    getavailableteams/bl1/{season}  → Team-Liste
    getmatchdata/bl1/{season}/{n}   → Spiele eines Spieltags (mit teamId)
    getbltable/bl1/{season}         → Ligatabelle

Hinweis: das getmatchdata-Endpoint OHNE Matchday gibt team1/team2 als
nackte Strings zurück — daher gehen wir pro-Matchday, dann bekommen wir
die teamIds.

Gespeichert wird in:
    OpenLigaMatches  — alle Spiele der aktuellen Saison
    OpenLigaTable    — aktuelle Tabelle
    OpenLigaTeams    — Team-Liste (id ↔ Name)
"""

import logging
import time
from datetime import datetime, timezone

import requests

BASE_URL = "https://api.openligadb.de"
USER_AGENT = "ComunioBot/1.0 (+hobby-project)"

REQUEST_TIMEOUT = 30
POLITE_SLEEP_SECONDS = 0.5  # openligadb.de ist robust, schneller als LigaInsider

logger = logging.getLogger(__name__)


def _fetch_json(path: str) -> object:
    """Holt eine JSON-Antwort von OpenLigaDB."""
    headers = {"User-Agent": USER_AGENT, "Accept": "application/json"}
    response = requests.get(f"{BASE_URL}{path}", headers=headers, timeout=REQUEST_TIMEOUT)
    response.raise_for_status()
    time.sleep(POLITE_SLEEP_SECONDS)
    return response.json()


def _now() -> datetime:
    return datetime.now(timezone.utc)


# ---------------------------------------------------------------------------
# Teams
# ---------------------------------------------------------------------------


def process_teams_snapshot(db, season: int) -> int:
    """Holt die Teamliste und persistiert id ↔ Name."""
    data = _fetch_json(f"/getavailableteams/bl1/{season}")
    if not isinstance(data, list):
        logger.warning("OpenLigaDB Teams: unerwartete Antwort")
        return 0

    fetched_at = _now()
    docs = []
    for team in data:
        docs.append({
            "team_id": team["teamId"],
            "team_name": team["teamName"],
            "short_name": team.get("shortName"),
            "team_icon_url": team.get("teamIconUrl"),
            "season": season,
            "fetched_at": fetched_at,
        })

    # wir aktualisieren die Teams der laufenden Saison in-place
    collection = db.get_collection("OpenLigaTeams")
    for doc in docs:
        collection.update_one(
            {"team_id": doc["team_id"], "season": season},
            {"$set": doc},
            upsert=True,
        )
    logger.info("OpenLigaDB Teams: %d Teams geschrieben", len(docs))
    return len(docs)


# ---------------------------------------------------------------------------
# Spiele
# ---------------------------------------------------------------------------


def _extract_match(match: dict, season: int, fetched_at: datetime) -> dict:
    """Vereinfacht einen Matchday-Match in das, was wir persistieren wollen."""
    team1 = match.get("team1") or {}
    team2 = match.get("team2") or {}
    results = match.get("matchResults") or []
    final = next((r for r in results if r.get("resultName") == "Endergebnis"), None)
    return {
        "match_id": match["matchID"],
        "season": season,
        "match_date_time": match.get("matchDateTime"),
        "match_date_time_utc": match.get("matchDateTimeUTC"),
        "team1_id": team1.get("teamId"),
        "team1_name": team1.get("teamName"),
        "team2_id": team2.get("teamId"),
        "team2_name": team2.get("teamName"),
        "matchday": match.get("group", {}).get("groupOrderID"),
        "is_finished": match.get("matchIsFinished", False),
        "goals_team1": final["pointsTeam1"] if final else None,
        "goals_team2": final["pointsTeam2"] if final else None,
        "location": match.get("location"),
        "fetched_at": fetched_at,
    }


def process_matches_snapshot(db, season: int, max_matchday: int = 34) -> int:
    """Holt alle Spiele der Saison und persistiert sie.

    Pro Matchday ein API-Call (sonst keine teamIds). Bei 34 Spieltagen und
    0.5s Pause = ~17s Gesamtlaufzeit.
    """
    fetched_at = _now()
    all_docs = []

    for matchday in range(1, max_matchday + 1):
        try:
            data = _fetch_json(f"/getmatchdata/bl1/{season}/{matchday}")
        except requests.HTTPError as e:
            logger.warning("OpenLigaDB Spieltag %d: HTTP %s", matchday, e.response.status_code if e.response else "?")
            continue
        if not isinstance(data, list):
            continue
        for match in data:
            all_docs.append(_extract_match(match, season, fetched_at))

    if not all_docs:
        logger.warning("OpenLigaDB Spiele: 0 Spiele über alle Spieltage")
        return 0

    collection = db.get_collection("OpenLigaMatches")
    for doc in all_docs:
        collection.update_one(
            {"match_id": doc["match_id"]},
            {"$set": doc},
            upsert=True,
        )
    logger.info("OpenLigaDB Spiele: %d Spiele geschrieben/aktualisiert", len(all_docs))
    return len(all_docs)


# ---------------------------------------------------------------------------
# Tabelle
# ---------------------------------------------------------------------------


def process_standings_snapshot(db, season: int) -> int:
    """Holt die Ligatabelle und persistiert sie."""
    data = _fetch_json(f"/getbltable/bl1/{season}")
    if not isinstance(data, list):
        logger.warning("OpenLigaDB Tabelle: unerwartete Antwort")
        return 0

    fetched_at = _now()
    collection = db.get_collection("OpenLigaTable")
    for entry in data:
        doc = {
            "team_id": entry["teamInfoId"],
            "team_name": entry["teamName"],
            "short_name": entry.get("shortName"),
            "season": season,
            "points": entry.get("points"),
            "matches": entry.get("matches"),
            "won": entry.get("won"),
            "draw": entry.get("draw"),
            "lost": entry.get("lost"),
            "goals_for": entry.get("goals"),
            "goals_against": entry.get("opponentGoals"),
            "goal_diff": entry.get("goalDiff"),
            "rank": data.index(entry) + 1,
            "fetched_at": fetched_at,
        }
        collection.update_one(
            {"team_id": doc["team_id"], "season": season},
            {"$set": doc},
            upsert=True,
        )
    logger.info("OpenLigaDB Tabelle: %d Einträge geschrieben", len(data))
    return len(data)
