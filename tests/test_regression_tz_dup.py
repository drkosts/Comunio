"""Regression: derselbe Moment in zwei Offset-Schreibweisen darf keinen zweiten Kauf erzeugen.

Oktober 2026: Comunio lieferte News einmal als "04:54:03+02:00" und nach der
Zeitumstellung als "03:54:03+01:00". Der String-Unique-Index ließ beide
durch -> 42 doppelte Käufe. canonical_datetime() bringt beide auf denselben String.
"""
from update_jobs import canonical_datetime


def test_same_instant_same_string():
    assert canonical_datetime("2026-10-07T03:54:03+01:00") == canonical_datetime("2026-10-07T04:54:03+02:00")
    assert canonical_datetime("2026-10-07T03:54:03+01:00") == "2026-10-07T04:54:03+02:00"


def test_normal_values_unchanged():
    # Korrekte Comunio-Schreibweise im Sommer und Winter bleibt identisch (kein neuer Dubletten-Schwall)
    for s in ["2026-08-14T05:06:48+02:00", "2026-12-05T04:58:06+01:00"]:
        assert canonical_datetime(s) == s
    # date[:10] (buy.date) bleibt das lokale Datum
    assert canonical_datetime("2026-10-24T23:30:00+00:00")[:10] == "2026-10-25"
