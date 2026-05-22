import os
from pymongo import MongoClient
from dotenv import load_dotenv

load_dotenv()


def get_db():
    """Returns MongoDB database connection."""
    mongo_uri = os.getenv("MONGO_URI")
    client = MongoClient(mongo_uri)
    # Extract database name from URI or use default
    # URI format: mongodb+srv://user:pass@cluster/database?params
    db_name = "test"
    return client[db_name]


def load_transfers(db):
    """Loads Transfers collection into DataFrame."""
    import pandas as pd

    transfers = list(db.Transfers.find())
    df = pd.DataFrame(transfers)

    # Flatten nested buy/sell structures
    df["buy_date"] = df["buy"].apply(lambda x: x.get("date") if x else None)
    df["buy_price"] = df["buy"].apply(lambda x: x.get("price") if x else None)
    df["buy_from_name"] = df["buy"].apply(lambda x: x.get("from_name") if x else None)
    df["buy_from_id"] = df["buy"].apply(lambda x: x.get("from_id") if x else None)

    df["sell_date"] = df["sell"].apply(lambda x: x.get("date") if x else None)
    df["sell_price"] = df["sell"].apply(lambda x: x.get("price") if x else None)
    df["sell_to_name"] = df["sell"].apply(lambda x: x.get("to_name") if x else None)
    df["sell_to_id"] = df["sell"].apply(lambda x: x.get("to_id") if x else None)

    df["is_sold"] = df["sell"].notna().astype(int)

    return df[["player_id", "player_name", "member_id", "member_name", "buy_date",
               "sell_date", "buy_price", "sell_price", "is_sold"]]


def load_players(db):
    """Loads Players collection into DataFrame."""
    import pandas as pd

    players = list(db.Players.find())
    df = pd.DataFrame(players)
    return df