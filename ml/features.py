from datetime import datetime, timedelta
import pandas as pd


def find_price_at_date(price_history, target_date):
    """Find price index at specific date."""
    if not price_history or len(price_history) == 0:
        return None

    target_ts = target_date if isinstance(target_date, datetime) else datetime.fromisoformat(target_date.replace("Z", "+00:00"))
    if target_ts.tzinfo is None:
        target_ts = target_ts.replace(tzinfo=None)

    for i, entry in enumerate(price_history):
        entry_ts = entry.get("timestamp")
        if isinstance(entry_ts, str):
            entry_ts = datetime.fromisoformat(entry_ts.replace("Z", "+00:00"))
            entry_ts = entry_ts.replace(tzinfo=None)
        elif entry_ts and entry_ts.tzinfo is not None:
            entry_ts = entry_ts.replace(tzinfo=None)

        if entry_ts and entry_ts <= target_ts:
            return i
    return None


def get_price_at_offset(price_history, days_offset):
    """Get price N days ago."""
    if not price_history or len(price_history) == 0:
        return None

    sorted_history = sorted(price_history, key=lambda x: x.get("timestamp", ""))
    target_idx = len(sorted_history) - 1 - days_offset
    if target_idx < 0:
        return None
    return sorted_history[target_idx].get("quotedPrice")


def extract_player_features(player_doc, reference_date):
    """Extract features for a player at a given date."""
    price_history = player_doc.get("price_history", [])

    if not price_history or len(price_history) == 0:
        return None

    # Sort by timestamp
    sorted_history = sorted(price_history, key=lambda x: x.get("timestamp", ""))

    # Current price (latest before reference_date)
    current_price = None
    current_idx = None
    for i, entry in enumerate(sorted_history):
        entry_ts = entry.get("timestamp")
        if isinstance(entry_ts, str):
            entry_ts = datetime.fromisoformat(entry_ts.replace("Z", "+00:00"))
            entry_ts = entry_ts.replace(tzinfo=None)
        elif entry_ts and entry_ts.tzinfo is not None:
            entry_ts = entry_ts.replace(tzinfo=None)

        ref_ts = reference_date if isinstance(reference_date, datetime) else datetime.fromisoformat(str(reference_date).replace("Z", "+00:00"))
        if ref_ts.tzinfo is not None:
            ref_ts = ref_ts.replace(tzinfo=None)

        if entry_ts and entry_ts <= ref_ts:
            current_price = entry.get("quotedPrice")
            current_idx = i

    if current_price is None:
        return None

    # Price 3 days before transfer (3-day rule)
    price_3d_ago = get_price_at_offset(sorted_history, 3)

    # Other historical prices
    price_7d_ago = get_price_at_offset(sorted_history, 7)
    price_14d_ago = get_price_at_offset(sorted_history, 14)
    price_30d_ago = get_price_at_offset(sorted_history, 30)

    # Price trends
    if price_7d_ago and price_7d_ago > 0:
        price_trend_7d = ((current_price - price_7d_ago) / price_7d_ago) * 100
    else:
        price_trend_7d = 0

    if price_30d_ago and price_30d_ago > 0:
        price_trend_30d = ((current_price - price_30d_ago) / price_30d_ago) * 100
    else:
        price_trend_30d = 0

    # Points calculation
    point_history = player_doc.get("point_history", [])
    if not isinstance(point_history, list):
        point_history = []
    if len(point_history) == 0:
        # Extract points from matchday structure
        all_points = []
        for ph in point_history:
            matchday = ph.get("matchday", {})
            if isinstance(matchday, dict):
                pts = matchday.get("points")
                if pts is not None:
                    all_points.append(pts)

        # Last 10 games average
        if len(all_points) >= 10:
            avg_points = sum(all_points[-10:]) / 10
        elif len(all_points) > 0:
            avg_points = sum(all_points) / len(all_points)
        else:
            avg_points = 0

        # Points trend: last 5 avg vs season avg
        if len(all_points) >= 5:
            last_5_avg = sum(all_points[-5:]) / 5
            season_avg = sum(all_points) / len(all_points) if len(all_points) > 0 else 0
            if season_avg > 0:
                points_trend = ((last_5_avg - season_avg) / season_avg) * 100
            else:
                points_trend = 0
        else:
            points_trend = 0
    else:
        avg_points = 0
        points_trend = 0

    # Position from club info (if available)
    position = player_doc.get("position", "Unknown")

    return {
        "current_price": current_price,
        "price_3d_ago": price_3d_ago if price_3d_ago else 0,
        "price_7d_ago": price_7d_ago if price_7d_ago else 0,
        "price_14d_ago": price_14d_ago if price_14d_ago else 0,
        "price_30d_ago": price_30d_ago if price_30d_ago else 0,
        "price_trend_7d": price_trend_7d,
        "price_trend_30d": price_trend_30d,
        "avg_points": avg_points,
        "points_trend": points_trend,
        "position": position,
    }