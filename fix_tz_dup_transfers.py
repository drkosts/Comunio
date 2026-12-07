"""Bereinigt Transfers, die durch Zeitzonen-Schreibweisen doppelt vorliegen.

Bug: Der Unique-Index (player_id, member_id, buy.datetime) vergleicht den
Datums-STRING. Nach der Zeitumstellung lieferte Comunio ältere News mit
anderem Offset ("03:54:03+01:00" statt "04:54:03+02:00" = derselbe
Moment). refresh_transfers hat dieselben Käufe dadurch ein zweites Mal
eingefügt; der Verkauf hing dann nur an einer der beiden Zeilen.

Zwei Schritte:
  A) Gleicher Kauf (member, player, gleicher UTC-Zeitpunkt) mehrfach:
     eine Zeile behalten (bevorzugt die mit Verkauf), Rest löschen,
     Zeitstempel auf korrekte Europe/Berlin-Schreibweise normalisieren.
  B) Derselbe Verkauf (gleicher UTC-Zeitpunkt) an mehreren Käufen:
     Verkauf nur am jüngsten Kauf davor lassen (LIFO), bei den anderen
     entfernen (wie fix_dup_sells.py, aber zeitzonenfest).

Aufruf: --dry-run (Plan zeigen) oder --apply.
"""
import argparse
import sys
from collections import defaultdict
from datetime import datetime
from zoneinfo import ZoneInfo

sys.path.insert(0, ".")
from database import get_db

BERLIN = ZoneInfo("Europe/Berlin")


def to_utc(s: str) -> datetime:
    return datetime.fromisoformat(s).astimezone(ZoneInfo("UTC"))


def berlin_str(s: str) -> str:
    """Kanonische Schreibweise wie Comunio sie normalerweise liefert, z.B. 2026-10-07T04:54:03+02:00."""
    return datetime.fromisoformat(s).astimezone(BERLIN).isoformat()


def plan(docs):
    deletes, updates, conflicts = [], {}, []

    # --- A: doppelte Käufe
    groups = defaultdict(list)
    for d in docs:
        groups[(d["member_id"], d["player_id"], to_utc(d["buy"]["datetime"]))].append(d)
    survivors = []
    for key, g in groups.items():
        if len(g) == 1:
            survivors.append(g[0])
            continue
        sells = {to_utc(x["sell"]["datetime"]) for x in g if x.get("sell")}
        if len(sells) > 1:
            conflicts.append(("A: verschiedene Verkäufe am selben Kauf", g))
            survivors.extend(g)
            continue
        canon = berlin_str(g[0]["buy"]["datetime"])
        keep = sorted(g, key=lambda x: (x.get("sell") is None, x["buy"]["datetime"] != canon))[0]
        deletes += [x for x in g if x is not keep]
        survivors.append(keep)
        if keep["buy"]["datetime"] != canon:
            updates.setdefault(keep["_id"], {})["buy.datetime"] = canon

    # --- B: gleicher Verkauf an mehreren Käufen
    sgroups = defaultdict(list)
    for d in survivors:
        if d.get("sell"):
            sgroups[(d["member_id"], d["player_id"], to_utc(d["sell"]["datetime"]))].append(d)
    for (m, p, sell_utc), g in sgroups.items():
        if len(g) == 1:
            continue
        eligible = [x for x in g if to_utc(x["buy"]["datetime"]) <= sell_utc]
        if not eligible:
            conflicts.append(("B: kein Kauf vor dem Verkauf", g))
            continue
        keep = max(eligible, key=lambda x: to_utc(x["buy"]["datetime"]))
        for x in g:
            if x is not keep:
                updates.setdefault(x["_id"], {})["sell"] = None
    return deletes, updates, conflicts


def fmt(d):
    s = d.get("sell") or {}
    return (f"{d['member_name']:<25} {d['player_name']:<18} buy {d['buy']['datetime']} {d['buy']['price']:>10,}"
            f" | sell {s.get('datetime', '-')} {s.get('price', '')}")


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--apply", action="store_true")
    ap.add_argument("--dry-run", action="store_true")
    args = ap.parse_args()
    db = get_db()
    docs = list(db.Transfers.find())
    by_id = {d["_id"]: d for d in docs}
    deletes, updates, conflicts = plan(docs)

    print(f"Transfers gesamt: {len(docs)}")
    print(f"\nA) Zu löschende Dubletten: {len(deletes)}")
    for d in sorted(deletes, key=lambda d: d["buy"]["datetime"]):
        print("  DEL ", fmt(d))
    print(f"\nUpdates: {len(updates)}")
    for _id, u in updates.items():
        print("  UPD ", fmt(by_id[_id]), "->", {k: ("None" if v is None else v) for k, v in u.items()})
    print(f"\nKonflikte (nicht angefasst): {len(conflicts)}")
    for why, g in conflicts:
        print("  ", why)
        for d in g:
            print("     ", fmt(d))

    if args.apply:
        # Erst löschen, dann normalisieren (sonst Unique-Index-Kollision)
        if deletes:
            r = db.Transfers.delete_many({"_id": {"$in": [d["_id"] for d in deletes]}})
            print(f"\nGelöscht: {r.deleted_count}")
        for _id, u in updates.items():
            db.Transfers.update_one({"_id": _id}, {"$set": u})
        print(f"Aktualisiert: {len(updates)}")
    else:
        print("\nTrockenlauf — nichts geändert. Mit --apply ausführen.")


if __name__ == "__main__":
    main()
