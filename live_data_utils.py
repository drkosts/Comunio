"""
Snapshot-Helfer für den Transfermarkt — minimaler Stand für die Empfehlungs-
Engine. Die Engine ruft process_exchangemarket_snapshot(), wenn der letzte
Snapshot älter als 6h ist (siehe _ensure_live_snapshot in recommendation_engine).
"""

import logging
from datetime import datetime, timezone

import live_endpoints

logger = logging.getLogger(__name__)


def _now() -> datetime:
    return datetime.now(timezone.utc)


def process_exchangemarket_snapshot(db, token: str) -> int:
    """Holt den aktuellen Transfermarkt und schreibt jeden Eintrag als Snapshot.

    Returns:
        Anzahl der geschriebenen Snapshot-Datensätze.
    """
    market = live_endpoints.get_exchangemarket(token)
    items = market.get("items", [])
    if not items:
        logger.info("Transfermarkt-Snapshot: leer (Saisonpause?)")
        return 0

    fetched_at = {"fetched_at": _now()}
    docs = [{**entry, **fetched_at} for entry in items]

    collection = db.get_collection("LiveExchangemarket")
    collection.insert_many(docs)
    logger.info("Transfermarkt-Snapshot: %d Angebote geschrieben", len(docs))
    return len(docs)


def _snapshot_one(db, collection: str, data: dict, label: str) -> int:
    """Schreibt eine komplette API-Antwort als einen Snapshot-Datensatz."""
    if not data:
        logger.info("%s-Snapshot: leer", label)
        return 0
    db.get_collection(collection).insert_one({**data, "fetched_at": _now()})
    logger.info("%s-Snapshot geschrieben", label)
    return 1


def process_squad_snapshot(db, token: str) -> int:
    squad = live_endpoints.get_squad(token)
    return _snapshot_one(db, "LiveSquad", squad if squad.get("items") else {}, "Kader")


def process_own_offers_snapshot(db, token: str) -> int:
    """Eigene laufende Gebote; ein Datensatz pro Gebot und Lauf."""
    offers = live_endpoints.get_offers(token, status="current")
    items = offers.get("items", []) if isinstance(offers, dict) else offers
    if not items:
        logger.info("Offers-Snapshot: keine laufenden Gebote")
        return 0
    fetched_at = _now()
    db.get_collection("LiveOffers").insert_many([{**o, "fetched_at": fetched_at} for o in items])
    logger.info("Offers-Snapshot: %d Gebote geschrieben", len(items))
    return len(items)


def process_standings_snapshot(db, token: str) -> int:
    return _snapshot_one(db, "LiveStandings", live_endpoints.get_standings(token), "Standings")


def refresh_live(db, token: str, season: int, log=print) -> dict:
    """Alle Live-Snapshots: Comunio (Markt, Kader, Gebote, Tabelle), LigaInsider, OpenLigaDB.

    Jede Quelle einzeln abgesichert, damit ein Ausfall die anderen nicht stoppt.
    """
    import liga_insider_scraper
    import openligadb_scraper

    jobs = {
        "market": lambda: process_exchangemarket_snapshot(db, token),
        "squad": lambda: process_squad_snapshot(db, token),
        "offers": lambda: process_own_offers_snapshot(db, token),
        "standings": lambda: process_standings_snapshot(db, token),
        "injuries": lambda: liga_insider_scraper.process_injuries_snapshot(db),
        "news": lambda: liga_insider_scraper.process_news_snapshot(db),
        "ol_teams": lambda: openligadb_scraper.process_teams_snapshot(db, season=season),
        "ol_matches": lambda: openligadb_scraper.process_matches_snapshot(db, season=season),
        "ol_table": lambda: openligadb_scraper.process_standings_snapshot(db, season=season),
    }
    summary = {}
    for name, job in jobs.items():
        try:
            summary[name] = job()
        except Exception as e:  # eine Quelle kaputt -> Rest läuft weiter
            log(f"Live-Snapshot {name} FEHLGESCHLAGEN: {e}")
            summary[f"{name}_error"] = str(e)
    return summary
