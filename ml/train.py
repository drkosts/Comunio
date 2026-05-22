import sys
from pathlib import Path

# Add project root to path for ml imports
sys.path.insert(0, str(Path(__file__).parent.parent))

from ml.transfer_predictor import TransferPredictor
from ml.data_prep import get_db


def main():
    """Train transfer prediction models."""
    db = get_db()
    predictor = TransferPredictor()
    metrics = predictor.train(db)

    if "error" in metrics:
        print(f"Error: {metrics['error']}")
        return

    print("Training Results")
    print("=" * 40)
    print(f"Purchase AUC-ROC: {metrics['purchase_model']['auc_roc']:.4f}")
    print(f"Price MAE: {metrics['price_model']['mae']:,.2f}")
    print(f"Price MAPE: {metrics['price_model']['mape']:.2f}%")
    print(f"Price within 10% accuracy: {metrics['price_model']['within_10pct']:.2f}%")


if __name__ == "__main__":
    main()