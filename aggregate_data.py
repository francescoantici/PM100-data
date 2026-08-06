import pyarrow.dataset as ds
import pandas as pd
from tqdm import tqdm
import multiprocessing
import argparse
import json
import os

class LazyMetricStore:
    """
    Wraps a partitioned parquet dataset.
    Data is read only when a job requests it.
    """

    def __init__(self, path: str):
        # Zero data loaded here — just schema + file list
        self.dataset = ds.dataset(path, format="parquet")

    def get_for_job(
        self,
        job_id: object,
        nodes: list[str],
        start: pd.Timestamp,
        end: pd.Timestamp,
        return_dict: bool = False,
        metrics: list[str] | None = None,      # None = all metrics
    ) -> pd.DataFrame:
        """Fetch only the rows and columns needed for one job."""
        try:
            filt = (
                ds.field("node").isin(nodes)
                & (ds.field("timestamp") >= start)
                & (ds.field("timestamp") <= end)
            )

            # Scan with filter pushdown: only read matching rows
            res = self.dataset.\
                scanner(columns=["value"], filter=filt).\
                    to_table().\
                        to_pandas()["value"].\
                        to_list()
        except Exception as e:
            print(f"Error fetching metrics: {e}")
            res = []
        if return_dict:
            return {"job_id": job_id, "value": res}
        return res

def filter_exclusive_jobs(
    jobs_df: pd.DataFrame,
    job_id_field: str,
    job_start_time_field: str,
    job_end_time_field: str,
    job_nodes_field: str,
) -> pd.DataFrame:
    """
    Filter to only jobs that ran exclusively on their allocated nodes.

    A job ran exclusively if no other job was running concurrently on any
    of the nodes allocated to it during its runtime.

    Uses a sweep-line scan per node: O(n log n) from sorting, then O(n)
    per-node. Memory overhead is one exploded intermediate DataFrame.
    """
    # Explode nodes so each (node, job_id) is one row
    per_node = jobs_df.explode(job_nodes_field).reset_index(drop=True)

    # Sort by node then start time → sweep-line order
    per_node = per_node.sort_values([job_nodes_field, job_start_time_field])

    # Forward scan: for each job, the latest end time among all earlier jobs
    # on the same node. If this job started before that, it overlaps.
    per_node['_max_end_prior'] = (
        per_node.groupby(job_nodes_field)[job_end_time_field]
        .cummax()
        .shift(1)
    )
    overlaps_prev = per_node[job_start_time_field] < per_node['_max_end_prior']

    # Backward scan: if the next job on this node starts before this one
    # ends, they overlap.
    per_node['_next_start'] = (
        per_node.groupby(job_nodes_field)[job_start_time_field]
        .shift(-1)
    )
    overlaps_next = per_node['_next_start'] < per_node[job_end_time_field]

    # Non-exclusive = overlap found on *any* of the job's nodes
    per_node['_overlap'] = overlaps_prev | overlaps_next
    non_exclusive_ids = per_node.loc[per_node['_overlap'], job_id_field].unique()

    exclusive_count = len(jobs_df) - len(non_exclusive_ids)
    print(
        f"Filtered to {exclusive_count} exclusive jobs "
        f"(removed {len(non_exclusive_ids)} non-exclusive)"
    )

    return jobs_df[~jobs_df[job_id_field].isin(non_exclusive_ids)]


def load_config(config_path: str) -> dict:
    """Load unified configuration from JSON file."""
    with open(config_path, 'r') as f:
        return json.load(f)

def parse_args():
    """Parse command line arguments using argparse."""
    parser = argparse.ArgumentParser(
        description='Lazy extract job metrics from parquet datasets'
    )
    parser.add_argument(
        '--config',
        required=True,
        help='Path to unified configuration JSON file'
    )
    parser.add_argument(
        '--n-threads',
        type=int,
        default=1,
        help='Number of threads for parallel processing (default: 1). Pass -1 if you want to execute on all the cores.'
    )
    parser.add_argument(
        '--mpi',
        action="store_true",
        help='Enable mpi execution'
    )
    return parser.parse_args()

if __name__ == "__main__":
    args = parse_args()

    # Load unified configuration
    config = load_config(args.config)

    # Extract fields from job_config section
    job_config = config.get('job_config', {})
    job_table_path = job_config['job_table_path']
    out_path = job_config.get('output_path', job_config.get('out_path', './'))
    split = job_config.get('split', 'monthly')
    filter_exclusive = job_config.get('filter_exclusive', False)

    # Field names from job_config
    job_id_field = job_config.get('job_id_field', 'job_id')
    job_start_time_field = job_config.get('job_start_time_field', 'start_time')
    job_end_time_field = job_config.get('job_end_time_field', 'end_time')
    job_nodes_field = job_config.get('job_nodes_field', 'nodes')
    columns = job_config.get('columns', '*')

    # Extract fields from metrics_config section
    metrics_config = config.get('metrics_config', {})
    dataset_root = metrics_config.get('dataset_root', './')
    year_month = metrics_config.get('year_month', '')
    plugins = metrics_config.get('plugins', [])

    # Load runtime options
    n_threads = args.n_threads
    if n_threads == -1:
        n_threads = os.cpu_count()
    mpi = args.mpi

    # Load job table (jobs with timestamps and node assignments)
    print(f"Loading job table from: {job_table_path}")
    jobs_df = pd.read_parquet(job_table_path)

    # Filter rows where job fields are null/empty (clean malformed data)
    for f in [job_id_field, job_start_time_field, job_end_time_field, job_nodes_field]:
        jobs_df = jobs_df[~jobs_df[f].isna()]
        jobs_df = jobs_df[jobs_df[f] != ""]
        jobs_df = jobs_df[jobs_df[f] != " "]
        jobs_df = jobs_df[jobs_df[f] != 0]
        jobs_df = jobs_df[jobs_df[f] != None]

    if pd.api.types.is_string_dtype(jobs_df[job_nodes_field]):
        jobs_df[job_nodes_field] = jobs_df[job_nodes_field].apply(lambda n: list(map(str, json.loads(n))))
    # Filter jobs with correct list of nodes
    jobs_df = jobs_df[jobs_df[job_nodes_field].apply(len) > 0]
    jobs_df = jobs_df.sort_values(job_end_time_field)

    if filter_exclusive:
        jobs_df = filter_exclusive_jobs(
            jobs_df,
            job_id_field,
            job_start_time_field,
            job_end_time_field,
            job_nodes_field,
        )

    print(f"Loaded {len(jobs_df)} jobs")

    # Build metrics paths dict: {metric_name: path}
    metrics_paths = {f'{plugin_info["plugin_name"]}_{metric}': os.path.join(dataset_root, f'year_month={year_month}', f'plugin={plugin_info["plugin_name"]}', f'metric={metric}', 'a_0.parquet') for plugin_info in plugins for metric in plugin_info['metrics']}
    metrics_list = list(metrics_paths.items())

    # Main processing loop: collect metrics for each metric column
    if mpi:

        try:
            from mpi4py import MPI
        except ImportError:
            raise Exception("Install mpi4py to execute this code with mpi.")
        except Exception as e:
            raise Exception(f"Error when trying to execute with mpi: {e}")
        
        # MPI parallelization: distribute metrics across ranks
        comm = MPI.COMM_WORLD
        rank = comm.Get_rank()
        size = comm.Get_size()

        # Distribute metrics across ranks (each rank processes a subset of metrics)
        my_metrics = [metrics_list[i] for i in range(rank, len(metrics_list), size)]

        # Process assigned metrics
        for metric, path in tqdm(my_metrics, desc=f"Rank {rank}/{size}"):
            # Load metrics data lazily for each metric
            metric_store = LazyMetricStore(path)
            job_metrics = {}
            # Parallelize across jobs for this metric (multithreaded)
            if n_threads > 1:
                with multiprocessing.Pool(n_threads) as p:
                    results = p.starmap_async(
                        metric_store.get_for_job,
                        [(job[job_id_field], job[job_nodes_field], job[job_start_time_field], job[job_end_time_field], True)
                         for _, job in jobs_df[[job_id_field, job_start_time_field, job_end_time_field, job_nodes_field]].iterrows()]
                    ).get()
                for res in results:
                    job_metrics[res["job_id"]] = res["value"]
            # Single-threaded loop
            else:
                for _, job in tqdm(jobs_df[[job_id_field, job_start_time_field, job_end_time_field, job_nodes_field]].iterrows()):
                    job_metrics[job[job_id_field]] = metric_store.get_for_job(
                        job_id=job[job_id_field],
                        nodes=job[job_nodes_field],
                        start=job[job_start_time_field],
                        end=job[job_end_time_field],
                    )

            # Assign collected metrics back to dataframe
            jobs_df[metric] = jobs_df[job_id_field].apply(job_metrics.get)

        # Gather results on rank 0
        if rank != 0:
            comm.send(jobs_df, dest=0)
        else:
            for src in range(1, size):
                remote_df = comm.recv(source=src)
                # Merge columns from other ranks
                for col in remote_df.columns:
                    if col not in jobs_df.columns:
                        jobs_df[col] = remote_df[col]
    else:
        # Single rank / non-MPI execution: loop over all metrics
        for metric, path in tqdm(metrics_paths.items()):
            metric_store = LazyMetricStore(path)
            job_metrics = {}
            # Parallelize across jobs for this metric (multithreaded)
            if n_threads > 1:
                with multiprocessing.Pool(n_threads) as p:
                    results = p.starmap_async(
                        metric_store.get_for_job,
                        [(job[job_id_field], job[job_nodes_field], job[job_start_time_field], job[job_end_time_field], True)
                         for _, job in jobs_df[[job_id_field, job_start_time_field, job_end_time_field, job_nodes_field]].iterrows()]
                    ).get()
                for res in results:
                    job_metrics[res["job_id"]] = res["value"]
            # Single-threaded loop
            else:
                for _, job in tqdm(jobs_df[[job_id_field, job_start_time_field, job_end_time_field, job_nodes_field]].iterrows()):
                    job_metrics[job[job_id_field]] = metric_store.get_for_job(
                        job_id=job[job_id_field],
                        nodes=job[job_nodes_field],
                        start=job[job_start_time_field],
                        end=job[job_end_time_field],
                    )

            # Assign collected metrics back to dataframe
            jobs_df[metric] = jobs_df[job_id_field].apply(job_metrics.get)

    # Save final job table with all metrics appended as columns
    final_table_path = os.path.join(out_path, split, 'by-job', 'parquet')
    os.makedirs(final_table_path, exist_ok=True)

    # Save the final job table to the specified file path
    jobs_df.to_parquet(os.path.join(final_table_path, f'{year_month}_a_0.parquet'), index=False)
    print(f"Aggregated job table saved to {os.path.join(final_table_path, 'a_0.parquet')}")

    