# Job Metric Aggregator

This repository contains tools for aggregating, splitting, and merging job metrics from partitioned Parquet datasets.

## Scripts

- [aggregate_data.py](#aggregatedatapy) - Aggregate time-series metrics into job tables
- [merge_job_tables.py](#merge_job_tablespy) - Merge multiple monthly job tables into a global table
- [split_job_data.py](#split_job_datapy) - Split job data by time buckets

---

## aggregate_data.py

This script extracts and aggregates time-series metrics from partitioned Parquet datasets for a table of jobs, adding metric values as new columns to the job table based on time ranges and node assignments.

### Overview

The script performs the following steps:

1. **Load job table**: Reads a Parquet file containing job metadata (job ID, start/end times, nodes)
2. **Load metrics configuration**: Reads paths to metric Parquet datasets organized by plugin and metric name
3. **Query metrics**: For each job, queries metric data for:
   - The specified time range (start to end time)
   - The assigned nodes
4. **Aggregate results**: Adds metric value lists as columns to the job table
5. **Output**: Saves the enriched job table with metrics

Metrics are stored in a partitioned Parquet structure like:
```
dataset_root/year_month=<year_month>/plugin=<plugin_name>/metric=<metric_name>/a_0.parquet
```

### Command Line Arguments

| Argument | Required | Default | Description |
|----------|----------|---------|-------------|
| `--job-config` | Yes | - | Path to job table configuration JSON file |
| `--metrics-config` | Yes | - | Path to metrics configuration JSON file |
| `--n-threads` | No | 1 | Number of threads for parallel processing (use -1 for all cores) |
| `--mpi` | No | False | Enable mpi execution |

### Thread Configuration

- `--n-threads 1`: Single-threaded (sequential job processing)
- `--n-threads > 1`: Use multiprocessing pool for parallel job queries
- `--n-threads -1`: Use all available CPU cores

### MPI Configuration

Use `--mpi` to run with MPI across multiple nodes/processes. Metrics are distributed evenly across ranks (each rank processes ~1/N of the metrics).

Example MPI launch:
```bash
mpirun -n 4 python aggregate_data.py --job-config jobs.json --metrics-config metrics.json --mpi
```

### Job Table Configuration (`job_config.json`)

The job config file specifies how to find and process the job table.

#### Required Fields

| Field | Type | Description |
|-------|------|-------------|
| `job_table_path` | string | Path to the Parquet file containing job data |

#### Optional Fields

| Field | Type | Default | Description |
|-------|------|---------|-------------|
| `output_path` / `out_path` | string | `'./'` | Directory to save output |
| `split` | string | `'monthly'` | Subdirectory under output_path (e.g., yearly, monthly, daily) |
| `filter_exclusive` | boolean | `false` | Reserved for future filtering logic |
| `job_id_field` | string | `'job_id'` | Column name for job ID in the job table |
| `job_start_time_field` | string | `'start_time'` | Column name for job start timestamp |
| `job_end_time_field` | string | `'end_time'` | Column name for job end timestamp |
| `job_nodes_field` | string | `'nodes'` | Column name for node list (JSON array) |
| `columns` | string/array | `'*'` | Columns to include from job table |

#### Example Job Config

```json
{
  "job_table_path": "/data/jobs_2024.parquet",
  "output_path": "/output",
  "split": "monthly",
  "job_id_field": "id",
  "job_start_time_field": "timestamp_begin",
  "job_end_time_field": "timestamp_end",
  "job_nodes_field": "assigned_nodes"
}
```

### Metrics Configuration (`metrics_config.json`)

The metrics config defines where to find metric data and how to process it.

#### Required Fields

| Field | Type | Description |
|-------|------|-------------|
| `dataset_root` | string | Base directory for metric Parquet files |
| `year_month` | string | Partition key for year-month (e.g., `'2024-01'`) |
| `plugins` | array | List of plugin/metric definitions |

#### Plugins Array

Each plugin object contains:

| Field | Type | Description |
|-------|------|-------------|
| `plugin_name` | string | Name of the plugin (used in path construction) |
| `metrics` | array | List of metric names to merge into the job table |

#### Example Metrics Config

```json
{
  "dataset_root": "/data/metrics",
  "year_month": "2024-01",
  "plugins": [
    {
      "plugin_name": "cpu",
      "metrics": ["usage_percent", "iowait"]
    },
    {
      "plugin_name": "memory",
      "metrics": ["used_gb", "free_percent"]
    },
    {
      "plugin_name": "network",
      "metrics": ["bytes_sent", "bytes_recv"]
    }
  ]
}
```

With the above config and dataset root `/data/metrics`, the script will look for:
- `/data/metrics/year_month=2024-01/plugin=cpu/metric=usage_percent/a_0.parquet`
- `/data/metrics/year_month=2024-01/plugin=cpu/metric=iowait/a_0.parquet`
- `/data/metrics/year_month=2024-01/plugin=memory/metric=used_gb/a_0.parquet`
- And so on...

### Job Table Format

The input job table should be a Parquet file with columns for:

| Column | Type | Description |
|--------|------|-------------|
| job_id | string/int | Unique identifier for each job |
| start_time | datetime/timestamp | Job start time (inclusive) |
| end_time | datetime/timestamp | Job end time (inclusive) |
| nodes | string/array | List of node names (JSON string or actual array) |

Example Parquet schema:
```
job_id: string
start_time: timestamp[ns]
end_time: timestamp[ns]
nodes: list<item: string>
```

If nodes are stored as JSON strings, they are automatically parsed.

### Output

The output is saved to:
```
{output_path}/{split}/by-job/parquet/a_0.parquet
```

Each metric becomes a new column containing a list of values for that job. For example:
```
job_id | start_time | end_time  | nodes          | cpu_usage_percent | memory_used_gb
-------|------------|-----------|----------------|-------------------|---------------
job1   | 2024-01-01 | 2024-01-02 | ["node1", "node2"] | [45.2, 52.1]    | [8.5]
```

### Performance Considerations

1. **Lazy Loading**: Metrics are read using PyArrow's scanner with filter pushdown, only reading matching rows
2. **Parallel Processing**: Use `--n-threads -1` for maximum parallelism within a node
3. **Distributed Processing**: Use `--mpi` to spread metrics across multiple nodes
4. **Memory**: Only one metric's values are loaded into memory at a time (streaming approach)

### Example Usage

#### Single Node, Multi-threaded
```bash
python aggregate_data.py \
  --job-config job_config.json \
  --metrics-config metrics_config.json \
  --n-threads -1
```

#### Distributed with MPI (4 nodes, 24 total threads)
```bash
mpirun -n 4 python aggregate_data.py \
  --job-config job_config.json \
  --metrics-config metrics_config.json \
  --n-threads 32 \
  --mpi
```

#### Single-threaded (debugging)
```bash
python aggregate_data.py \
  --job-config job_config.json \
  --metrics-config metrics_config.json
```

---

## merge_job_tables.py

This script merges multiple monthly job table Parquet files into a single global file.

### Overview

The script:
1. Scans all Parquet files in `monthly/by-job/parquet/` subdirectory
2. Reads and concatenates all files into a single dataframe
3. Saves the merged result to `global/by-job/parquet/global_a_0.parquet`

### Command Line Arguments

| Argument | Required | Description |
|----------|----------|-------------|
| `--path` | Yes | Base path containing `monthly/by-job/parquet/` folders |

### Usage Example

```bash
python merge_job_tables.py --path /data/output
```

This will:
- Read all Parquet files from `/data/output/monthly/by-job/parquet/`
- Merge them into a single table
- Save to `/data/output/global/by-job/parquet/global_a_0.parquet`

### Output

The merged table is saved to:
```
{path}/global/by-job/parquet/global_a_0.parquet
```

The script prints:
- Number of files found
- Number of rows processed per file
- Total rows in merged output

---

## split_job_data.py

This script splits job data into time-based buckets for easier querying and analysis.

### Overview

The script:
1. Reads the job table from `monthly/by-job/parquet/a_0.parquet`
2. Adds a time bucket column based on the specified split feature
3. Splits data into separate Parquet files for each time bucket
4. Names output files using the start and end timestamps in each bucket

### Command Line Arguments

| Argument | Required | Description |
|----------|----------|-------------|
| `<path>` | Yes | Base path containing the monthly job table |
| `<output_split>` | Yes | Split granularity: `weekly`, `daily`, `hourly`, or `minute` |
| `<split_feature>` | Yes | Column name to use for time-based splitting (e.g., `start_time`, `end_time`) |
| `<config_json>` | Yes | Path to a JSON config file (reserved for future use) |

### Usage Example

Split by day:
```bash
python split_job_data.py /data/output daily start_time config.json
```

Split by hour:
```bash
python split_job_data.py /data/output hourly start_time config.json
```

### Output

Files are saved to `{path}/{output_split}/by-job/parquet/` with names like:
```
20240101_000000:20240101_235959_a_0.parquet
```

The filename format is `{start_timestamp}:{end_timestamp}_a_0.parquet` where timestamps are in `YYYYMMDD_HHMMSS` format.

### Split Granularities

| Option | Format | Example |
|--------|--------|---------|
| `weekly` | Year-Week | `2024-01` (week 1 of 2024) |
| `daily` | Year-Month-Day | `2024-01-01` |
| `hourly` | Year-Month-Day_Hour | `2024-01-01_14` (2 PM) |
| `minute` | Year-Month-Day_HHMM | `2024-01-01_1430` (2:30 PM) |
