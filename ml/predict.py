"""
Prediction demo script for Transfer Prediction Model.
Shows purchase probability and predicted price for each member.
"""
import os
import sys
from pathlib import Path
from datetime import datetime, timedelta

# Add project root to path for ml imports
sys.path.insert(0, str(Path(__file__).parent.parent))

from ml.transfer_predictor import TransferPredictor
from ml.data_prep import get_db, load_players
from ml.features import extract_player_features


def train_if_needed():
    """Train models if they don't exist."""
    predictor = TransferPredictor()

    # Check if models are already trained by attempting to train
    db = get_db()
    metrics = predictor.train(db)

    if "error" in metrics:
        print(f"Error during training: {metrics['error']}")
        return None

    print("\nTraining complete!")
    print(f"Purchase AUC-ROC: {metrics['purchase_model']['auc_roc']:.4f}")
    print(f"Price MAE: {metrics['price_model']['mae']:,.2f}")
    print(f"Price MAPE: {metrics['price_model']['mape']:.2f}%")

    return predictor


def get_sample_players(db, n=5):
    """Get sample players with sufficient price history."""
    players_df = load_players(db)

    # Filter players with enough price history
    sample_players = []
    for _, player in players_df.iterrows():
        price_history = player.get("price_history", [])
        if price_history and len(price_history) >= 30:
            sample_players.append({
                "id": player.get("id"),
                "name": player.get("name"),
                "price_history": price_history
            })
        if len(sample_players) >= n:
            break

    return sample_players


def get_current_price(player_doc):
    """Get the current price from player's price history."""
    price_history = player_doc.get("price_history", [])
    if not price_history:
        return None

    sorted_history = sorted(price_history, key=lambda x: x.get("timestamp", ""))
    return sorted_history[-1].get("quotedPrice")


def predict_for_player(predictor, player_doc, member_name):
    """
    Predict purchase probability and price for a player-member pair.

    Args:
        predictor: TransferPredictor instance
        player_doc: Player document from database
        member_name: Name of the member

    Returns:
        dict with 'purchase_prob' and 'predicted_price'
    """
    # Get reference date (latest price history date)
    price_history = player_doc.get("price_history", [])
    if not price_history:
        return None

    sorted_history = sorted(price_history, key=lambda x: x.get("timestamp", ""))
    latest_ts = sorted_history[-1].get("timestamp")

    if isinstance(latest_ts, str):
        reference_date = datetime.fromisoformat(latest_ts.replace("Z", "+00:00"))
        reference_date = reference_date.replace(tzinfo=None)
    else:
        reference_date = latest_ts

    # Extract player features
    player_features = extract_player_features(player_doc, reference_date)
    if player_features is None:
        return None

    # Get member features
    member_feat = predictor.member_features.get(member_name, {})

    # Build feature vector in correct order
    feature_names = [
        "current_price", "price_3d_ago", "price_7d_ago", "price_14d_ago", "price_30d_ago",
        "price_trend_7d", "price_trend_30d", "avg_points", "points_trend",
        "trades_per_week", "avg_purchase_price", "max_purchase_price", "total_trades",
    ]

    # Create feature vector
    import pandas as pd
    features = {}
    for fname in feature_names:
        if fname in player_features:
            features[fname] = player_features[fname]
        elif fname in member_feat:
            features[fname] = member_feat.get(fname, 0)
        else:
            features[fname] = 0

    X = pd.DataFrame([features])

    # Predict purchase probability
    purchase_prob = predictor.purchase_model.predict_proba(X)[0]

    # Predict price change and calculate predicted price
    price_change_pct = predictor.price_model.predict(X)[0]
    current_price = player_features.get("current_price", 0)
    predicted_price = current_price * (1 + price_change_pct / 100)

    return {
        "purchase_prob": purchase_prob,
        "predicted_price": predicted_price,
        "current_price": current_price,
    }


def format_currency(value):
    """Format price as currency string."""
    if value is None:
        return "N/A"
    if value >= 1_000_000:
        return f"{value / 1_000_000:.2f} Mio. €"
    elif value >= 1_000:
        return f"{value / 1_000:.0f} Tsd. €"
    else:
        return f"{value:,.0f} €"


def print_predictions(predictor, player_doc, members):
    """Print predictions for a player as a formatted table."""
    player_id = player_doc.get("id")
    player_name = player_doc.get("name", "Unknown")
    current_price = get_current_price(player_doc)

    print(f"\n=== Predictions for {player_name} ===")
    print(f"Player ID: {player_id}, Current Price: {format_currency(current_price) if current_price else 'N/A'}")
    print()
    print("| Member          | Purchase Probability | Predicted Price |")
    print("|-----------------|---------------------|-----------------|")

    for member_name in members:
        result = predict_for_player(predictor, player_doc, member_name)

        if result is None:
            print(f"| {member_name:<14} | N/A                  | N/A             |")
        else:
            prob_str = f"{result['purchase_prob']:.2f}"
            price_str = format_currency(result['predicted_price'])
            print(f"| {member_name:<14} | {prob_str:<19} | {price_str:<15} |")


def main():
    """Main prediction demo."""
    print("=" * 60)
    print("Transfer Prediction Model - Demo")
    print("=" * 60)

    # Train or load models
    print("\nTraining models...")
    predictor = train_if_needed()

    if predictor is None:
        print("Failed to train models. Exiting.")
        return

    # Get sample players
    db = get_db()
    sample_players = get_sample_players(db, n=5)

    if not sample_players:
        print("No players with sufficient data found.")
        return

    # Get all members for predictions
    members = list(predictor.member_features.keys())[:5]  # Limit to first 5 members for demo

    print(f"\nSample players: {[p['name'] for p in sample_players]}")
    print(f"Demonstrating for members: {members}")

    # Show predictions for each sample player
    for player_info in sample_players:
        player_id = player_info["id"]
        player_name = player_info["name"]

        # Get full player document from database
        from ml.data_prep import load_players
        players_df = load_players(db)
        player_doc = players_df[players_df["id"] == player_id].to_dict("records")[0]

        print_predictions(predictor, player_doc, members)

    # Special demo for Kane (id 33838)
    print("\n" + "=" * 60)
    print("Bonus: Harry Kane (ID: 33838)")
    print("=" * 60)

    players_df = load_players(db)
    kane_data = players_df[players_df["id"] == 33838]

    if not kane_data.empty:
        kane_doc = kane_data.to_dict("records")[0]
        all_members = list(predictor.member_features.keys())
        print_predictions(predictor, kane_doc, all_members)
    else:
        print("Kane not found in database.")

    print("\n" + "=" * 60)
    print("Note: This is a demo using historical data. Real predictions require")
    print("players currently on the transfer market.")
    print("=" * 60)


if __name__ == "__main__":
    main()