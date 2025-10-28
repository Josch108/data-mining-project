# consumer/feature_engineering.py

"""
This job:
1. Loads curated.events from Mongo.
2. For each entity_id, sorts by timestamp.
3. Computes rolling statistics and behavioral flags.
4. Writes per-entity feature snapshots into Mongo collection: curated.features
"""

from pymongo import MongoClient
import pandas as pd
import numpy as np


def get_mongo_db():
    client = MongoClient("mongodb://localhost:27017")
    return client["streaming_project"]


def load_curated_events(db):
    docs = list(db["curated.events"].find({}, {"_id": 0}))
    if not docs:
        return pd.DataFrame()

    df = pd.DataFrame(docs)

    # enforce timestamp as datetime
    if "timestamp" in df.columns:
        df["timestamp"] = pd.to_datetime(df["timestamp"], errors="coerce")
    else:
        df["timestamp"] = pd.NaT

    # numeric
    df["value"] = pd.to_numeric(df["value"], errors="coerce")
    return df


def engineer_features(df):
    if df.empty:
        return pd.DataFrame()

    # sort per entity by time
    df = df.sort_values(["entity_id", "timestamp"])

    # group by entity to compute rolling windows and rates
    features_list = []

    for entity_id, g in df.groupby("entity_id"):
        g = g.copy()

        # rolling stats (window=5 last points)
        g["rolling_mean_5"] = g["value"].rolling(window=5, min_periods=2).mean()
        g["rolling_std_5"] = g["value"].rolling(window=5, min_periods=2).std()

        # latest point for this entity
        latest_row = g.iloc[-1]

        rolling_mean_latest = latest_row["rolling_mean_5"]
        rolling_std_latest = latest_row["rolling_std_5"]
        latest_value = latest_row["value"]

        if pd.isna(rolling_std_latest) or rolling_std_latest == 0:
            rolling_z = np.nan
        else:
            rolling_z = (latest_value - rolling_mean_latest) / rolling_std_latest

        # event rate per minute:
        #   take the last 5 timestamps, compute span in minutes, divide count/span
        if len(g) >= 2:
            last_times = g["timestamp"].iloc[-5:]
            span_minutes = (
                (last_times.iloc[-1] - last_times.iloc[0]).total_seconds() / 60.0
            )
            if span_minutes > 0:
                event_rate = len(last_times) / span_minutes
            else:
                event_rate = np.nan
        else:
            event_rate = np.nan

        # silent gap:
        #   time gap (minutes) between last 2 events
        if len(g) >= 2:
            gap_minutes = (
                g["timestamp"].iloc[-1] - g["timestamp"].iloc[-2]
            ).total_seconds() / 60.0
        else:
            gap_minutes = np.nan

        is_spiking = (not pd.isna(rolling_z)) and (rolling_z > 2)
        is_silent = (not pd.isna(gap_minutes)) and (gap_minutes > 2)

        features_list.append(
            {
                "entity_id": entity_id,
                "timestamp_snapshot": latest_row["timestamp"].isoformat() + "Z"
                if pd.notna(latest_row["timestamp"])
                else None,
                "latest_value": latest_value,
                "rolling_mean_5": float(rolling_mean_latest) if pd.notna(rolling_mean_latest) else None,
                "rolling_std_5": float(rolling_std_latest) if pd.notna(rolling_std_latest) else None,
                "rolling_zscore_latest": float(rolling_z) if pd.notna(rolling_z) else None,
                "event_rate_per_min": float(event_rate) if pd.notna(event_rate) else None,
                "gap_minutes_since_prev": float(gap_minutes) if pd.notna(gap_minutes) else None,
                "is_spiking": bool(is_spiking),
                "is_silent": bool(is_silent),
            }
        )

    return pd.DataFrame(features_list)


def save_features(db, df_feat):
    if df_feat.empty:
        print("[feature_engineering] nothing to write.")
        return

    records = df_feat.to_dict(orient="records")
    db["curated.features"].insert_many(records)
    print(f"[feature_engineering] inserted {len(records)} rows into curated.features")


def main():
    db = get_mongo_db()
    df_curated = load_curated_events(db)
    df_feat = engineer_features(df_curated)
    save_features(db, df_feat)


if __name__ == "__main__":
    main()
