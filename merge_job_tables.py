import pandas as pd
import os
from pathlib import Path


def merge_parquet_files(base_path: str) -> None:
    """
    Merge all parquet files from monthly/by-job/parquet folders into a single file.

    Args:
        base_path: The root path containing monthly/by-job/parquet folders
    """
    # Define source and destination paths
    source_dir = Path(base_path) / "monthly" / "by-job" / "parquet"
    dest_dir = Path(base_path) / "global" / "by-job" / "parquet"
    dest_file = dest_dir / "global_a_0.parquet"

    # Ensure destination directory exists
    dest_dir.mkdir(parents=True, exist_ok=True)

    # Collect all parquet files from source directory
    parquet_files = list(source_dir.glob("*.parquet"))

    if not parquet_files:
        print(f"No parquet files found in {source_dir}")
        return

    print(f"Found {len(parquet_files)} parquet files to merge")

    # Read and concatenate all parquet files
    dfs = []
    for parquet_file in parquet_files:
        print(f"Reading {parquet_file.name}...")
        df = pd.read_parquet(parquet_file)
        dfs.append(df)
        del df

    # Concatenate all dataframes
    merged_df = pd.concat(dfs, ignore_index=True)

    # Save merged file
    merged_df.to_parquet(dest_file, index=False)
    print(f"Merged job table saved to {dest_file}")
    print(f"Total rows: {len(merged_df)}")


def main():
    import argparse

    parser = argparse.ArgumentParser(
        description='Merge monthly job table parquet files into a single global file'
    )
    parser.add_argument(
        '--path',
        required=True,
        help='Base path containing monthly/by-job/parquet folders'
    )

    args = parser.parse_args()

    merge_parquet_files(args.path)


if __name__ == "__main__":
    main()
