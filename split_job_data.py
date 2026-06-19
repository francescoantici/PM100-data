#!/usr/bin/env python3
"""Split job data based on command line arguments."""

import os
import sys

import pandas as pd


def main():
    if len(sys.argv) != 5:
        print(
            f"Usage: {sys.argv[0]} <path> <output_split> <split_feature> <config_json>",
            file=sys.stderr,
        )
        sys.exit(1)

    path = sys.argv[1]
    output_split = sys.argv[2]
    split_feature = sys.argv[3]

    # Read the parquet file
    input_path = os.path.join(path, "monthly", "by-job", "parquet", "a_0.parquet")
    df = pd.read_parquet(input_path)

    # Convert split_feature to datetime for time-based splitting
    df["split_ts"] = pd.to_datetime(df[split_feature])

    # Determine time bucket for each row based on output_split
    if output_split == "weekly":
        df["time_bucket"] = df["split_ts"].dt.strftime("%Y-%U")
    elif output_split == "daily":
        df["time_bucket"] = df["split_ts"].dt.strftime("%Y-%m-%d")
    elif output_split == "hourly":
        df["time_bucket"] = df["split_ts"].dt.strftime("%Y-%m-%d_%H")
    elif output_split == "minute":
        df["time_bucket"] = df["split_ts"].dt.strftime("%Y-%m-%d_%H%M")
    else:
        print(f"Unknown split type: {output_split}", file=sys.stderr)
        sys.exit(1)

    # Get unique time buckets
    time_buckets = sorted(df["time_bucket"].unique())

    # Create output directory
    output_dir = os.path.join(path, output_split, "by-job", "parquet")
    os.makedirs(output_dir, exist_ok=True)

    # Split and save data for each time bucket
    for bucket in time_buckets:
        subset = df[df["time_bucket"] == bucket]
        # Drop the helper columns
        subset = subset.drop(columns=["split_ts", "time_bucket"])

        # Build output filename from first and last timestamp in bucket
        timestamps = subset["split_ts"]
        start_time = timestamps.min().strftime("%Y%m%d_%H%M%S")
        end_time = timestamps.max().strftime("%Y%m%d_%H%M%S")
        output_filename = f"{start_time}:{end_time}_a_0.parquet"
        output_path = os.path.join(output_dir, output_filename)

        subset.to_parquet(output_path, index=False)
        print(f"Saved {len(subset)} rows to {output_path}")


if __name__ == "__main__":
    main()
