"""Standalone-Update-Skript für den täglichen Cronjob (GitHub Actions).

Läuft OHNE Streamlit — wird vom Workflow unter .github/workflows/
daily_update.yml täglich um 10:00 UTC ausgelöst. Schreibt einen kurzen
Log-Report auf stdout (GitHub Actions zeigt das in der Job-Übersicht).

Credentials kommen aus Umgebungsvariablen:
  MONGO_URI            — Pflicht
  COMUNIO_USERNAME     — Pflicht für Player-Update
  COMUNIO_PASSWORD     — Pflicht für Player-Update

Aufruf:
  python cron_update.py                # alle drei Updates
  python cron_update.py --only players # nur Player-Update
  python cron_update.py --only transfers
  python cron_update.py --only bonuses
  python cron_update.py --only live    # Markt/Kader/Gebote/Tabelle, LigaInsider, OpenLigaDB
  python cron_update.py --skip-players # Transfer-Update ohne Login
"""

import argparse
import os
import sys
import time

from dotenv import load_dotenv

import update_jobs


def _connect_db():
    """Mongo-Verbindung über MONGO_URI aufbauen.

    Folgt dem Pattern aus backend/database/base.py: wenn die URI einen
    DB-Namen enthält, wird der benutzt, sonst Fallback "test".
    """
    from pymongo import MongoClient

    uri = os.environ.get("MONGO_URI")
    if not uri:
        print("ERROR: MONGO_URI nicht gesetzt", file=sys.stderr)
        sys.exit(2)
    client = MongoClient(uri)
    try:
        return client.get_default_database()
    except Exception:
        return client["test"]


def _login():
    """Login zu Comunio. Liefert (token, username)."""
    username = os.environ.get("COMUNIO_USERNAME")
    password = os.environ.get("COMUNIO_PASSWORD")
    if not username or not password:
        print(
            "ERROR: COMUNIO_USERNAME / COMUNIO_PASSWORD nicht gesetzt",
            file=sys.stderr,
        )
        sys.exit(2)
    print(f"Login als '{username}' …")
    token = update_jobs.login_to_comunio(username, password)
    print("Login OK.")
    return token


def _log(msg: str) -> None:
    """Log-Zeile mit Zeitstempel."""
    print(f"[{time.strftime('%Y-%m-%d %H:%M:%S')}] {msg}", flush=True)


def run(args):
    load_dotenv()  # lokal vorhandene .env wird mitgelesen (lokal/Dev)
    db = _connect_db()

    only = args.only
    if only == "live":
        import live_data_utils
        _log("Starte Live-Snapshots …")
        season = int(os.environ.get("BL_SEASON", "2026"))  # OpenLigaDB: Startjahr der Saison
        summary = live_data_utils.refresh_live(db, _login(), season=season, log=_log)
        _log(f"Fertig. Zusammenfassung: {summary}")
        return 0 if not any(k.endswith("_error") for k in summary) else 1

    skip_players = args.skip_players or only in ("transfers", "bonuses")
    skip_transfers = only == "players" or only == "bonuses"
    only_bonuses = only == "bonuses"

    summary = {}

    # Token wird vorgehalten, damit nachfolgende Updates denselben
    # Login wiederverwenden können (sonst mehrere logins pro Lauf).
    token_for_transfer = None
    token_for_bonuses = None

    if not skip_players:
        if only in (None, "players"):
            _log("Starte Player-Update …")
            t0 = time.time()
            try:
                username = os.environ["COMUNIO_USERNAME"]
                password = os.environ["COMUNIO_PASSWORD"]
                token = update_jobs.login_to_comunio(username, password)
                # refresh_players bekommt die Credentials, damit der Token
                # bei langen Läufen präventiv (alle 300 Fetches) und
                # reaktiv (auf 401) erneuert werden kann — sonst knallt
                # es nach ~30 min Token-Ablauf.
                summary["players"] = update_jobs.refresh_players(
                    db, token,
                    username=username, password=password,
                    log=_log,
                )
                token_for_transfer = token
                token_for_bonuses = token
                _log(
                    f"Player-Update OK in {time.time() - t0:.1f}s: "
                    f"{summary['players']}"
                )
            except Exception as e:
                _log(f"Player-Update FEHLGESCHLAGEN: {e}")
                summary["players_error"] = str(e)
                if not args.continue_on_error:
                    sys.exit(1)
    else:
        _log("Player-Update übersprungen.")

    if not skip_transfers:
        _log("Starte Transfer-Update …")
        t0 = time.time()
        try:
            # Transfer-Update holt seine eigenen News (10 Tage Rückblick) —
            # dafür braucht's einen Token. Reuse wenn vorhanden, sonst
            # frisch einloggen.
            if token_for_transfer is None:
                token_for_transfer = _login()
            summary["transfers"] = update_jobs.refresh_transfers(
                db, token=token_for_transfer, log=_log
            )
            _log(
                f"Transfer-Update OK in {time.time() - t0:.1f}s: "
                f"{summary['transfers']}"
            )
        except Exception as e:
            _log(f"Transfer-Update FEHLGESCHLAGEN: {e}")
            summary["transfers_error"] = str(e)
            if not args.continue_on_error:
                sys.exit(1)
    else:
        _log("Transfer-Update übersprungen.")

    if only_bonuses or only is None:
        _log("Starte SeasonBonus-Update …")
        t0 = time.time()
        try:
            if token_for_bonuses is None:
                token_for_bonuses = _login()
            season = os.environ.get("AUDIT_SEASON", "2026/2027")
            summary["bonuses"] = update_jobs.refresh_season_bonuses(
                db, token=token_for_bonuses, season=season, log=_log,
            )
            _log(
                f"Bonus-Update OK in {time.time() - t0:.1f}s: "
                f"{summary['bonuses']}"
            )
        except Exception as e:
            _log(f"Bonus-Update FEHLGESCHLAGEN: {e}")
            summary["bonuses_error"] = str(e)
            if not args.continue_on_error:
                sys.exit(1)
    else:
        _log("Bonus-Update übersprungen.")

    _log(f"Fertig. Zusammenfassung: {summary}")
    return 0 if not any(k.endswith("_error") for k in summary) else 1


def main():
    parser = argparse.ArgumentParser(description=__doc__.split("\n", 1)[0])
    parser.add_argument(
        "--only",
        choices=["players", "transfers", "bonuses", "live"],
        help="Nur dieses Update ausführen.",
    )
    parser.add_argument(
        "--skip-players",
        action="store_true",
        help="Player-Update überspringen (kombiniert gut mit Transfer-Only).",
    )
    parser.add_argument(
        "--continue-on-error",
        action="store_true",
        help="Bei Fehlern weiterlaufen statt sofort zu beenden.",
    )
    args = parser.parse_args()
    sys.exit(run(args))


if __name__ == "__main__":
    main()
