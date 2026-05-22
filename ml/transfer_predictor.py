from datetime import datetime, timedelta
import pandas as pd

from ml.data_prep import load_transfers, load_players
from ml.features import extract_player_features
from ml.models import PurchaseProbabilityModel, PricePredictionModel


class TransferPredictor:
    """Main class for transfer prediction."""

    def __init__(self):
        self.purchase_model = PurchaseProbabilityModel()
        self.price_model = PricePredictionModel()
        self.member_features = {}

    def prepare_training_data(self, db):
        """Build training samples from historical transfers."""
        transfers_df = load_transfers(db)
        players_df = load_players(db)

        # Create player lookup dict
        players_dict = {p["_id"] if "_id" in p else p.get("id"): p for p in players_df.to_dict("records")}

        samples = []

        for _, transfer in transfers_df.iterrows():
            player_id = transfer["player_id"]
            buy_date_str = transfer["buy_date"]

            if not buy_date_str or player_id not in players_dict:
                continue

            # Parse buy date
            try:
                if isinstance(buy_date_str, str):
                    buy_date = datetime.fromisoformat(buy_date_str.replace("Z", "+00:00"))
                    buy_date = buy_date.replace(tzinfo=None)
                else:
                    buy_date = buy_date_str
            except (ValueError, TypeError):
                continue

            player_doc = players_dict[player_id]
            player_features = extract_player_features(player_doc, buy_date)

            if player_features is None:
                continue

            member_name = transfer["member_name"]
            member_feat = self.member_features.get(member_name, {})

            # Combine features
            sample = {
                "player_id": player_id,
                "member_name": member_name,
                "is_purchase": 1,  # All transfers are actual purchases
                **player_features,
                **member_feat,
            }
            samples.append(sample)

        df = pd.DataFrame(samples)
        df = df.fillna(0)

        return df

    def _build_member_profiles(self, transfers_df):
        """Build aggregated features per member."""
        if transfers_df.empty:
            return

        member_stats = transfers_df.groupby("member_name").agg({
            "buy_price": ["count", "mean", "max"],
        }).reset_index()

        member_stats.columns = ["member_name", "total_trades", "avg_purchase_price", "max_purchase_price"]

        # Calculate trades per week (approximate)
        min_date = transfers_df["buy_date"].min()
        max_date = transfers_df["buy_date"].max()

        if isinstance(min_date, str):
            min_date = datetime.fromisoformat(min_date.replace("Z", "+00:00"))
            min_date = min_date.replace(tzinfo=None)
        if isinstance(max_date, str):
            max_date = datetime.fromisoformat(max_date.replace("Z", "+00:00"))
            max_date = max_date.replace(tzinfo=None)

        weeks = max(1, (max_date - min_date).days / 7)

        member_stats["trades_per_week"] = member_stats["total_trades"] / weeks

        self.member_features = member_stats.set_index("member_name").to_dict("index")

    def train(self, db):
        """Train both models."""
        # Build member profiles first
        transfers_df = load_transfers(db)
        self._build_member_profiles(transfers_df)

        # Prepare training data
        train_df = self.prepare_training_data(db)

        if train_df.empty:
            return {"error": "No training data available"}

        # Features for purchase prediction
        purchase_features = [
            "current_price", "price_3d_ago", "price_7d_ago", "price_14d_ago", "price_30d_ago",
            "price_trend_7d", "price_trend_30d", "avg_points", "points_trend",
            "trades_per_week", "avg_purchase_price", "max_purchase_price", "total_trades",
        ]

        X_purchase = train_df[purchase_features]
        y_purchase = train_df["is_purchase"]

        # Train test split
        X_train, X_test, y_train, y_test = train_test_split(
            X_purchase, y_purchase, test_size=0.2, random_state=42
        )

        # Train purchase model
        self.purchase_model.train(X_train, y_train)
        purchase_auc = self.purchase_model.evaluate(X_test, y_test)

        # For price prediction, we need price change targets
        # Using price_trend_30d as the target for price prediction
        train_df["price_change"] = train_df["price_trend_30d"]

        X_price = train_df[purchase_features]
        y_price = train_df["price_change"]

        X_train_p, X_test_p, y_train_p, y_test_p = train_test_split(
            X_price, y_price, test_size=0.2, random_state=42
        )

        # Train price model
        self.price_model.train(X_train_p, y_train_p)
        price_metrics = self.price_model.evaluate(X_test_p, y_test_p)

        return {
            "purchase_model": {"auc_roc": purchase_auc},
            "price_model": price_metrics,
        }