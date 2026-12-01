# pgSTAC GeoParquet Exporter

Export STAC collections from pgSTAC to GeoParquet format with support for complete and incremental exports.

## Features

- **Complete Export**: Full export of collections with optional yearly partitioning
- **Incremental Export**: Sync only changed items since last run
- **Configuration-based**: YAML config for collections and partitioning strategy

## Installation

```bash
uv pip install -e .
```

## Usage

Set required environment variables:

```bash
export PGHOST=localhost
export PGPORT=5432
export PGDATABASE=pgstac
export PGUSER=postgres
export PGPASSWORD=secret
export CONFIG_PATH=/path/to/export-config.yaml
export OUTPUT_PATH=/output
export EXPORT_MODE=incremental  # or "complete"
```

Run the exporter:

```bash
python -m pgstac_geoparquet_exporter
```

### Azure Blob Storage

`OUTPUT_PATH` accepts `abfs://<container>@<account>.dfs.core.windows.net/<path>` (or `abfss://`)
URLs, written through `pyarrow.fs.AzureFileSystem`.

Authentication uses `DefaultAzureCredential`, so workload identity, managed identity, or
`AZURE_CLIENT_ID`/`AZURE_TENANT_ID`/`AZURE_CLIENT_SECRET` environment variables all work.

## Configuration

Create `export-config.yaml`:

```yaml
collections:
  - name: sentinel-2
    partition_frequency: YS  # One file per pgstac partition
  - name: landsat  # Single file
    complete_filename: baseline.parquet  # Optional, defaults to "full.parquet"
    incremental_dirname: delta  # Optional, defaults to "updates" (directory)
```

### Configuration Options

Per-collection settings:

- `name`: Collection ID (required)
- `partition_frequency`: If set (to any value), complete mode writes one file per pgstac partition of the collection. pgstac's own partitioning decides the split, so the value (`YS`, `MS`, ...) is not used
- `chunk_size`: Number of items per chunk (default: 8192)
- `statement_timeout`: Query timeout in milliseconds
- `rewrite`: Whether to overwrite an existing single-file export (default: false)
- `updated_after`: Incremental mode only: export the pgstac partitions updated since this datetime
- `complete_filename`: Filename for non-partitioned complete exports (default: `full.parquet`)
- `incremental_dirname`: Directory name for incremental run files (default: `updates`)

## Docker

Build:

```bash
docker build -t pgstac-geoparquet-exporter .
```

Run:

```bash
docker run --rm \
  -e PGHOST=localhost \
  -e PGDATABASE=pgstac \
  -e PGUSER=postgres \
  -e PGPASSWORD=secret \
  -e EXPORT_MODE=incremental \
  -v $(pwd)/config:/config \
  -v $(pwd)/output:/output \
  pgstac-geoparquet-exporter
```

## Export Modes

### Complete Mode

Exports entire collections to `{collection-name}/full.parquet`. This creates a baseline snapshot of all items in the collection.

- Without `partition_frequency`: Single `full.parquet` file
- With `partition_frequency`: One file per pgstac partition, e.g. `items_20200101_20210101.parquet` (`items.parquet` for an unpartitioned collection)

Collections are read twice (schema pass, then write pass), so memory stays per chunk. Empty objects such as `assets: {}` are written with a null `_empty` child, because Parquet cannot store empty structs; stac-geoparquet readers drop it, other readers (DuckDB, pyarrow) show it as a column. A property that is a list in some items and a scalar in others is written as a list.

### Incremental Mode

Writes new files to `{collection-name}/updates/` (or your configured `incremental_dirname` directory) on each run. The exporter keeps no state between runs:

- Default (no `updated_after`): the whole collection, `{timestamp}_{runid}.parquet`
- With `updated_after`: one file per matching partition window, `{timestamp}_{runid}_{partition}.parquet`
- Examples: `updates/20260505T142300Z_deadbeef.parquet`, `updates/20260505T142300Z_deadbeef_items_202401.parquet`

**Typical Workflow:**

1. Generate monthly baseline: `EXPORT_MODE=complete` → creates `{collection}/full.parquet`
2. Daily/weekly updates: `EXPORT_MODE=incremental` → writes new files in `{collection}/updates/`
3. Monthly refresh: Regenerate `full.parquet`, then archive or clear old files from `updates/`

**Custom Filenames Example:**

```yaml
collections:
  - name: sentinel-2
    complete_filename: baseline.parquet
    incremental_dirname: delta
```

This creates `sentinel-2/baseline.parquet` (complete) and per-run incremental files under `sentinel-2/delta/`.

**Note:** `updated_after` is a fixed datetime from your configuration, not the time of the last run, so each run exports the same window again. Without it, each run writes a full copy of the collection.
