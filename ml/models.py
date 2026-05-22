import xgboost as xgb
from sklearn.model_selection import train_test_split
from sklearn.ensemble import GradientBoostingClassifier, GradientBoostingRegressor
from sklearn.metrics import roc_auc_score, mean_absolute_error, mean_absolute_percentage_error


class PurchaseProbabilityModel:
    """XGBClassifier wrapper for predicting purchase probability."""

    def __init__(self):
        self.model = xgb.XGBClassifier(
            n_estimators=100,
            max_depth=6,
            learning_rate=0.1,
            random_state=42,
            use_label_encoder=False,
            eval_metric="logloss",
        )

    def predict_proba(self, X):
        """Predict purchase probability."""
        return self.model.predict_proba(X)[:, 1]

    def train(self, X, y):
        """Train the model."""
        self.model.fit(X, y)

    def evaluate(self, X, y):
        """Evaluate using AUC-ROC."""
        y_pred = self.predict_proba(X)
        return roc_auc_score(y, y_pred)


class PricePredictionModel:
    """GradientBoostingRegressor wrapper for predicting price changes."""

    def __init__(self):
        self.model = GradientBoostingRegressor(
            n_estimators=100,
            max_depth=6,
            learning_rate=0.1,
            random_state=42,
        )

    def predict(self, X):
        """Predict price change."""
        return self.model.predict(X)

    def train(self, X, y):
        """Train the model."""
        self.model.fit(X, y)

    def evaluate(self, X, y):
        """Evaluate using MAE, MAPE, and within_10pct."""
        y_pred = self.predict(X)

        mae = mean_absolute_error(y, y_pred)

        # MAPE - handle division by zero
        non_zero_mask = y != 0
        if non_zero_mask.sum() > 0:
            mape = mean_absolute_percentage_error(y[non_zero_mask], y_pred[non_zero_mask])
        else:
            mape = 0

        # Within 10% accuracy
        within_10pct = (abs(y_pred - y) / (y + 1e-10) <= 0.10).mean()

        return {
            "mae": mae,
            "mape": mape * 100,  # as percentage
            "within_10pct": within_10pct * 100,  # as percentage
        }