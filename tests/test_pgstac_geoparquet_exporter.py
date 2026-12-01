import os
from datetime import datetime, timezone
from unittest.mock import patch, mock_open, MagicMock

import pyarrow.fs as pafs
import pytest

FileType = pafs.FileType

from pgstac_geoparquet_exporter.__main__ import (  # noqa: E402
    build_incremental_output_file,
    inject_stac_links,
    main,
    parse_abfs_url,
)


@pytest.fixture
def base_env():
    return {
        "PGHOST": "testhost",
        "PGDATABASE": "testdb",
        "PGUSER": "testuser",
        "PGPASSWORD": "testpass",
        "STAC_API_URL": "http://localhost:8000/stac/v1",
    }


def _partition(collection: str, name: str, year: int) -> MagicMock:
    start, end = (datetime(y, 1, 1, tzinfo=timezone.utc) for y in (year, year + 1))
    return MagicMock(collection=collection, partition=name, start=start, end=end)


@patch("pgstac_geoparquet_exporter.__main__.get_pgstac_partitions")
@patch("pgstac_geoparquet_exporter.__main__.export_items_to_parquet")
@patch("pathlib.Path.mkdir")
@patch(
    "builtins.open",
    new_callable=mock_open,
    read_data="collections:\n  - name: sentinel-2\n    partition_frequency: YS\n",
)
def test_partitioned_export_writes_only_own_partitions(
    mock_file, mock_mkdir, mock_to_parquet, mock_get_partitions, base_env
):
    """Each of the collection's pgstac partitions goes to its own file"""
    mock_get_partitions.return_value = [
        _partition("sentinel-2", "items_20200101_20210101.parquet", 2020),
        _partition("landsat", "items_20200101_20210101.parquet", 2020),
        _partition("sentinel-2", "items_20210101_20220101.parquet", 2021),
    ]
    base_env["EXPORT_MODE"] = "complete"

    with patch.dict(os.environ, base_env, clear=True):
        assert main() == 0

    calls = [c[1] for c in mock_to_parquet.call_args_list]
    assert [c["output_path"] for c in calls] == [
        "/output/sentinel-2/items_20200101_20210101.parquet",
        "/output/sentinel-2/items_20210101_20220101.parquet",
    ]
    assert {c["collection"] for c in calls} == {"sentinel-2"}
    assert calls[1]["start_datetime"] == datetime(2021, 1, 1, tzinfo=timezone.utc)
    assert calls[1]["end_datetime"] == datetime(2022, 1, 1, tzinfo=timezone.utc)


@patch("pgstac_geoparquet_exporter.__main__.export_items_to_parquet")
@patch("pathlib.Path.mkdir")
@patch("pathlib.Path.exists")
@patch(
    "builtins.open",
    new_callable=mock_open,
    read_data="collections:\n  - name: landsat\n",
)
def test_no_partition_creates_single_file(
    mock_file, mock_exists, mock_mkdir, mock_to_parquet, base_env
):
    """Verify collection without partition_frequency creates single file"""
    mock_exists.return_value = False
    base_env["EXPORT_MODE"] = "complete"

    with patch.dict(os.environ, base_env, clear=True):
        main()

    # Verify export_items_to_parquet was called
    mock_to_parquet.assert_called_once()
    call_kwargs = mock_to_parquet.call_args[1]
    assert "testhost" in call_kwargs["conninfo"]
    assert call_kwargs["output_path"] == "/output/landsat/full.parquet"
    assert call_kwargs["collection"] == "landsat"
    assert call_kwargs["chunk_size"] == 8192  # default


@patch("pgstac_geoparquet_exporter.__main__.export_items_to_parquet")
@patch("pathlib.Path.mkdir")
@patch("pathlib.Path.exists")
@patch(
    "builtins.open",
    new_callable=mock_open,
    read_data="collections:\n  - name: col1\n  - name: col2\n",
)
def test_multiple_collections_all_exported(
    mock_file, mock_exists, mock_mkdir, mock_to_parquet, base_env
):
    """Verify all collections in config are exported"""
    mock_exists.return_value = False
    base_env["EXPORT_MODE"] = "complete"

    with patch.dict(os.environ, base_env, clear=True):
        main()

    assert mock_to_parquet.call_count == 2
    collections = [call[1]["collection"] for call in mock_to_parquet.call_args_list]
    assert "col1" in collections
    assert "col2" in collections


@patch("pgstac_geoparquet_exporter.__main__.export_items_to_parquet")
@patch("pathlib.Path.mkdir")
@patch("builtins.open", new_callable=mock_open, read_data="collections: []\n")
def test_incremental_mode_supported(mock_file, mock_mkdir, mock_to_parquet, base_env):
    """Verify incremental mode is now supported"""
    base_env["EXPORT_MODE"] = "incremental"

    with patch.dict(os.environ, base_env, clear=True):
        result = main()

    assert result == 0
    # Nothing exported because no collections
    mock_to_parquet.assert_not_called()


@patch("pgstac_geoparquet_exporter.__main__.export_items_to_parquet")
@patch("pathlib.Path.mkdir")
@patch("pathlib.Path.exists")
@patch(
    "builtins.open", new_callable=mock_open, read_data="collections:\n  - name: test\n"
)
def test_connection_string_format(
    mock_file, mock_exists, mock_mkdir, mock_to_parquet, base_env
):
    """Verify PostgreSQL connection string contains all required parts"""
    mock_exists.return_value = False
    base_env["EXPORT_MODE"] = "complete"
    base_env["PGPORT"] = "5433"

    with patch.dict(os.environ, base_env, clear=True):
        main()

    conninfo = mock_to_parquet.call_args[1]["conninfo"]
    assert "host=testhost" in conninfo
    assert "port=5433" in conninfo
    assert "dbname=testdb" in conninfo
    assert "user=testuser" in conninfo
    assert "password=testpass" in conninfo


@patch("pgstac_geoparquet_exporter.__main__.export_items_to_parquet")
@patch("pathlib.Path.mkdir")
@patch("pathlib.Path.exists")
@patch(
    "builtins.open", new_callable=mock_open, read_data="collections:\n  - name: test\n"
)
def test_pgport_defaults_to_5432(
    mock_file, mock_exists, mock_mkdir, mock_to_parquet, base_env
):
    """Verify PGPORT defaults to 5432 when not set"""
    mock_exists.return_value = False
    base_env["EXPORT_MODE"] = "complete"
    # Don't set PGPORT

    with patch.dict(os.environ, base_env, clear=True):
        main()

    conninfo = mock_to_parquet.call_args[1]["conninfo"]
    assert "port=5432" in conninfo


@patch("pgstac_geoparquet_exporter.__main__.export_items_to_parquet")
@patch("pathlib.Path.mkdir")
@patch("pathlib.Path.exists")
@patch(
    "builtins.open", new_callable=mock_open, read_data="collections:\n  - name: test\n"
)
def test_custom_output_path(
    mock_file, mock_exists, mock_mkdir, mock_to_parquet, base_env
):
    """Verify OUTPUT_PATH env var is used"""
    mock_exists.return_value = False
    base_env["EXPORT_MODE"] = "complete"
    base_env["OUTPUT_PATH"] = "/custom/output"

    with patch.dict(os.environ, base_env, clear=True):
        main()

    output_path = mock_to_parquet.call_args[1]["output_path"]
    assert output_path == "/custom/output/test/full.parquet"


@patch("pgstac_geoparquet_exporter.__main__.export_items_to_parquet")
@patch("pathlib.Path.mkdir")
@patch("pathlib.Path.exists")
@patch(
    "builtins.open",
    new_callable=mock_open,
    read_data="collections:\n  - name: test\n",
)
def test_custom_config_path(
    mock_file, mock_exists, mock_mkdir, mock_to_parquet, base_env
):
    """Verify CONFIG_PATH env var is used"""
    mock_exists.return_value = False
    base_env["EXPORT_MODE"] = "complete"
    base_env["CONFIG_PATH"] = "/custom/config.yaml"

    with patch.dict(os.environ, base_env, clear=True):
        main()

    mock_file.assert_called_with("/custom/config.yaml")


@patch("pgstac_geoparquet_exporter.__main__.export_items_to_parquet")
@patch("pathlib.Path.mkdir")
@patch("pathlib.Path.exists")
@patch(
    "builtins.open", new_callable=mock_open, read_data="collections:\n  - name: test\n"
)
def test_returns_zero_on_success(
    mock_file, mock_exists, mock_mkdir, mock_to_parquet, base_env
):
    """Verify main returns 0 on successful execution"""
    mock_exists.return_value = False
    base_env["EXPORT_MODE"] = "complete"

    with patch.dict(os.environ, base_env, clear=True):
        assert main() == 0


@patch("pgstac_geoparquet_exporter.__main__.export_items_to_parquet")
@patch("pathlib.Path.mkdir")
@patch("pathlib.Path.exists")
@patch(
    "builtins.open",
    new_callable=mock_open,
    read_data="collections:\n  - name: test\n    rewrite: true\n    chunk_size: 16384\n",
)
def test_collection_config_options(
    mock_file, mock_exists, mock_mkdir, mock_to_parquet, base_env
):
    """Verify collection config options are passed correctly"""
    mock_exists.return_value = False
    base_env["EXPORT_MODE"] = "complete"

    with patch.dict(os.environ, base_env, clear=True):
        main()

    # Check export_items_to_parquet call
    call_kwargs = mock_to_parquet.call_args[1]
    assert call_kwargs["chunk_size"] == 16384


@patch("pgstac_geoparquet_exporter.__main__.export_items_to_parquet")
@patch("pathlib.Path.mkdir")
@patch("pathlib.Path.exists")
@patch(
    "builtins.open",
    new_callable=mock_open,
    read_data="collections:\n  - name: test\n    rewrite: false\n",
)
def test_rewrite_false_skips_existing_file(
    mock_file, mock_exists, mock_mkdir, mock_to_parquet, base_env
):
    """Verify rewrite=false skips existing files"""
    mock_exists.return_value = True  # File exists
    base_env["EXPORT_MODE"] = "complete"

    with patch.dict(os.environ, base_env, clear=True):
        main()

    # Should not call export_items_to_parquet
    mock_to_parquet.assert_not_called()


@pytest.mark.parametrize(
    ("rewrite", "file_type", "expect_export"),
    [
        ("false", FileType.File, False),
        ("false", FileType.NotFound, True),
        ("true", FileType.File, True),
    ],
)
@patch("pgstac_geoparquet_exporter.__main__.export_items_to_parquet")
@patch("pathlib.Path.exists")
def test_rewrite_checks_remote_filesystem(
    mock_exists, mock_to_parquet, rewrite, file_type, expect_export, base_env
):
    """Verify rewrite=false checks the remote filesystem, not the local disk."""
    base_env["EXPORT_MODE"] = "complete"
    base_env["OUTPUT_PATH"] = "abfs://exports@myacct.dfs.core.windows.net/out"
    azure_fs = MagicMock()
    azure_fs.get_file_info.return_value.type = file_type
    config = f"collections:\n  - name: test\n    rewrite: {rewrite}\n"

    with (
        patch("builtins.open", mock_open(read_data=config)),
        patch("pyarrow.fs.AzureFileSystem", return_value=azure_fs),
        patch.dict(os.environ, base_env, clear=True),
    ):
        result = main()

    assert result == 0
    mock_exists.assert_not_called()
    if rewrite == "false":
        azure_fs.get_file_info.assert_called_once_with("exports/out/test/full.parquet")
    assert mock_to_parquet.called == expect_export


@patch("pgstac_geoparquet_exporter.__main__.export_items_to_parquet")
@patch("pgstac_geoparquet_exporter.__main__.build_incremental_output_file")
@patch("pathlib.Path.mkdir")
@patch(
    "builtins.open",
    new_callable=mock_open,
    read_data="collections:\n  - name: test\n",
)
def test_incremental_mode_with_collection(
    mock_file, mock_mkdir, mock_build_output, mock_to_parquet, base_env
):
    """Verify incremental mode writes to generated dataset file path"""
    mock_build_output.return_value = (
        "/output/test/updates/20260505T142300Z_deadbeef.parquet"
    )
    base_env["EXPORT_MODE"] = "incremental"

    with patch.dict(os.environ, base_env, clear=True):
        result = main()

    assert result == 0
    mock_to_parquet.assert_called_once()
    call_kwargs = mock_to_parquet.call_args[1]
    assert call_kwargs["collection"] == "test"
    assert (
        call_kwargs["output_path"]
        == "/output/test/updates/20260505T142300Z_deadbeef.parquet"
    )
    assert mock_mkdir.call_count == 2


@patch("pgstac_geoparquet_exporter.__main__.get_pgstac_partitions")
@patch("pgstac_geoparquet_exporter.__main__.export_items_to_parquet")
@patch("pathlib.Path.mkdir")
@patch(
    "builtins.open",
    new_callable=mock_open,
    read_data="collections:\n  - name: test\n    updated_after: 2024-01-15T00:00:00Z\n",
)
def test_incremental_mode_passes_updated_after_as_partition_windows(
    mock_file, mock_mkdir, mock_to_parquet, mock_get_partitions, base_env
):
    """Verify incremental mode filters by updated_after via partition windows."""
    mock_partition = MagicMock()
    mock_partition.collection = "test"
    mock_partition.partition = "items.parquet"
    mock_partition.start = datetime(2024, 1, 15, 0, 0, tzinfo=timezone.utc)
    mock_partition.end = datetime(2024, 1, 16, 0, 0, tzinfo=timezone.utc)
    mock_get_partitions.return_value = [mock_partition]
    base_env["EXPORT_MODE"] = "incremental"

    with patch.dict(os.environ, base_env, clear=True):
        result = main()

    assert result == 0
    mock_to_parquet.assert_called_once()
    call_kwargs = mock_to_parquet.call_args[1]
    assert call_kwargs["collection"] == "test"
    assert call_kwargs["start_datetime"] == datetime(
        2024, 1, 15, 0, 0, tzinfo=timezone.utc
    )
    assert call_kwargs["end_datetime"] == datetime(
        2024, 1, 16, 0, 0, tzinfo=timezone.utc
    )
    mock_get_partitions.assert_called_once()


@patch("pgstac_geoparquet_exporter.__main__.export_items_to_parquet")
@patch("pgstac_geoparquet_exporter.__main__.build_incremental_output_file")
@patch("pathlib.Path.mkdir")
@patch(
    "builtins.open",
    new_callable=mock_open,
    read_data="collections:\n  - name: test\n    complete_filename: baseline.parquet\n    incremental_dirname: delta\n",
)
def test_custom_filenames(
    mock_file, mock_mkdir, mock_build_output, mock_to_parquet, base_env
):
    """Verify custom filenames are used when configured"""
    # Test complete mode with custom filename
    base_env["EXPORT_MODE"] = "complete"

    with patch("pathlib.Path.exists", return_value=False):
        with patch.dict(os.environ, base_env, clear=True):
            result = main()

    assert result == 0
    call_kwargs = mock_to_parquet.call_args[1]
    assert call_kwargs["output_path"] == "/output/test/baseline.parquet"

    # Reset mock
    mock_to_parquet.reset_mock()

    # Test incremental mode with custom filename
    base_env["EXPORT_MODE"] = "incremental"

    mock_build_output.return_value = (
        "/output/test/delta/20260505T142300Z_deadbeef.parquet"
    )
    with patch.dict(os.environ, base_env, clear=True):
        result = main()

    assert result == 0
    call_kwargs = mock_to_parquet.call_args[1]
    assert (
        call_kwargs["output_path"]
        == "/output/test/delta/20260505T142300Z_deadbeef.parquet"
    )


@patch("pgstac_geoparquet_exporter.__main__.export_items_to_parquet")
@patch("pgstac_geoparquet_exporter.__main__.build_incremental_output_file")
@patch("pathlib.Path.mkdir")
@patch(
    "builtins.open",
    new_callable=mock_open,
    read_data="collections:\n  - name: test\n",
)
def test_incremental_mode_writes_new_run_file(
    mock_file,
    mock_mkdir,
    mock_build_output,
    mock_to_parquet,
    base_env,
):
    """Verify incremental mode writes to a new per-run dataset file."""
    mock_build_output.return_value = (
        "/output/test/updates/20260505T142300Z_deadbeef.parquet"
    )
    base_env["EXPORT_MODE"] = "incremental"

    with patch.dict(os.environ, base_env, clear=True):
        result = main()

    assert result == 0
    call_kwargs = mock_to_parquet.call_args[1]
    assert (
        call_kwargs["output_path"]
        == "/output/test/updates/20260505T142300Z_deadbeef.parquet"
    )


@patch("pgstac_geoparquet_exporter.__main__.export_items_to_parquet")
@patch("pgstac_geoparquet_exporter.__main__.build_incremental_output_file")
@patch("pathlib.Path.mkdir")
@patch(
    "builtins.open",
    new_callable=mock_open,
    read_data="collections:\n  - name: test\n",
)
def test_incremental_mode_s3_writes_new_run_file(
    mock_file,
    mock_mkdir,
    mock_build_output,
    mock_to_parquet,
    base_env,
):
    """Verify incremental mode writes per-run files for custom filesystems too."""
    mock_build_output.return_value = (
        "bucket/output/test/updates/20260505T142300Z_deadbeef.parquet"
    )
    base_env["EXPORT_MODE"] = "incremental"
    base_env["OUTPUT_PATH"] = "s3://bucket/output"
    base_env["AWS_ENDPOINT_URL"] = "http://s3.example:9000"
    base_env["AWS_ACCESS_KEY_ID"] = "test"
    base_env["AWS_SECRET_ACCESS_KEY"] = "test"

    with patch("pyarrow.fs.S3FileSystem", return_value=MagicMock()) as mock_s3fs:
        with patch.dict(os.environ, base_env, clear=True):
            result = main()

    assert result == 0
    s3_fs = mock_s3fs.return_value
    call_kwargs = mock_to_parquet.call_args[1]
    assert (
        call_kwargs["output_path"]
        == "bucket/output/test/updates/20260505T142300Z_deadbeef.parquet"
    )
    assert call_kwargs["filesystem"] == s3_fs


@patch("pgstac_geoparquet_exporter.__main__.export_items_to_parquet")
@patch("pathlib.Path.mkdir")
@patch(
    "builtins.open",
    new_callable=mock_open,
    read_data="collections:\n  - name: test\n",
)
def test_incremental_mode_abfs_writes_new_run_file(
    mock_file,
    mock_mkdir,
    mock_to_parquet,
    base_env,
):
    """Verify abfs:// output uses AzureFileSystem with the default credential."""
    base_env["EXPORT_MODE"] = "incremental"
    base_env["OUTPUT_PATH"] = "abfs://exports@myacct.dfs.core.windows.net/geoparquet"

    with patch("pyarrow.fs.AzureFileSystem", return_value=MagicMock()) as mock_azfs:
        with patch.dict(os.environ, base_env, clear=True):
            result = main()

    assert result == 0
    mock_azfs.assert_called_once_with(account_name="myacct")
    call_kwargs = mock_to_parquet.call_args[1]
    assert call_kwargs["output_path"].startswith("exports/geoparquet/test/updates/")
    assert call_kwargs["filesystem"] == mock_azfs.return_value
    mock_mkdir.assert_not_called()


@patch("pgstac_geoparquet_exporter.__main__.export_items_to_parquet")
@patch("pathlib.Path.mkdir")
@patch("pathlib.Path.exists", return_value=False)
@patch(
    "builtins.open",
    new_callable=mock_open,
    read_data="collections:\n  - name: landsat\n",
)
def test_complete_mode_abfs_skips_local_mkdir(
    mock_file, mock_exists, mock_mkdir, mock_to_parquet, base_env
):
    """Verify complete mode writes to Azure without creating local directories."""
    base_env["EXPORT_MODE"] = "complete"
    base_env["OUTPUT_PATH"] = "abfss://exports@myacct.dfs.core.windows.net/out/"
    azure_fs = MagicMock()
    azure_fs.get_file_info.return_value.type = FileType.NotFound

    with patch("pyarrow.fs.AzureFileSystem", return_value=azure_fs):
        with patch.dict(os.environ, base_env, clear=True):
            result = main()

    assert result == 0
    mock_mkdir.assert_not_called()
    call_kwargs = mock_to_parquet.call_args[1]
    assert call_kwargs["output_path"] == "exports/out/landsat/full.parquet"


def test_parse_abfs_url_account_in_host():
    assert parse_abfs_url("abfs://exports@myacct.dfs.core.windows.net/geoparquet") == (
        "myacct",
        "exports/geoparquet",
    )


def test_parse_abfs_url_abfss_trailing_slash():
    assert parse_abfs_url("abfss://exports@myacct.dfs.core.windows.net/a/b/") == (
        "myacct",
        "exports/a/b",
    )


def test_parse_abfs_url_container_only():
    assert parse_abfs_url("abfs://exports@myacct.dfs.core.windows.net") == (
        "myacct",
        "exports",
    )


def test_parse_abfs_url_missing_account_raises():
    with pytest.raises(ValueError, match="container>@<account>"):
        parse_abfs_url("abfs://exports/geoparquet")


def test_unknown_mode_returns_error(base_env):
    """Verify unknown export mode returns error code"""
    base_env["EXPORT_MODE"] = "unknown"

    with patch.dict(os.environ, base_env, clear=True):
        with patch("builtins.open", mock_open(read_data="collections: []\n")):
            result = main()

    assert result == 1


@patch("builtins.open", new_callable=mock_open, read_data="collections: []\n")
def test_missing_stac_api_url_returns_error(mock_file):
    """Verify missing STAC_API_URL returns error code"""
    env = {
        "PGHOST": "testhost",
        "PGDATABASE": "testdb",
        "PGUSER": "testuser",
        "PGPASSWORD": "testpass",
        # STAC_API_URL is intentionally missing
        "EXPORT_MODE": "complete",
    }

    with patch.dict(os.environ, env, clear=True):
        result = main()

    assert result == 1


def test_inject_stac_links():
    """Verify link injection adds correct links to STAC items."""
    stac_api_url = "https://example.com/stac/v1"
    add_links = inject_stac_links(stac_api_url)

    item = {
        "id": "test-item-123",
        "collection": "sentinel-2",
        "type": "Feature",
        "geometry": {},
        "properties": {},
    }

    result = add_links(item)

    assert "links" in result
    assert len(result["links"]) == 4

    # Check each link type
    links_by_rel = {link["rel"]: link["href"] for link in result["links"]}

    assert (
        links_by_rel["self"]
        == "https://example.com/stac/v1/collections/sentinel-2/items/test-item-123"
    )
    assert (
        links_by_rel["parent"] == "https://example.com/stac/v1/collections/sentinel-2"
    )
    assert (
        links_by_rel["collection"]
        == "https://example.com/stac/v1/collections/sentinel-2"
    )
    assert links_by_rel["root"] == "https://example.com/stac/v1"


def test_inject_stac_links_preserves_item_data():
    """Verify link injection doesn't remove other item properties."""
    add_links = inject_stac_links("http://localhost/stac")

    item = {
        "id": "item-1",
        "collection": "test-col",
        "properties": {"datetime": "2024-01-01T00:00:00Z"},
        "assets": {"visual": {"href": "s3://bucket/image.tif"}},
    }

    result = add_links(item)

    # Verify original data is preserved
    assert result["id"] == "item-1"
    assert result["collection"] == "test-col"
    assert result["properties"]["datetime"] == "2024-01-01T00:00:00Z"
    assert "visual" in result["assets"]
    # And links were added
    assert "links" in result


def test_build_incremental_output_file_normalizes_separators():
    """Verify incremental output file path does not duplicate separators."""
    output_file = build_incremental_output_file("/output/test/", "/updates/")

    assert output_file.startswith("/output/test/updates/")
    assert "//updates//" not in output_file
    assert output_file.endswith(".parquet")


def test_build_incremental_output_file_empty_dirname_falls_back_to_updates():
    """Verify empty incremental dirname falls back to updates directory."""
    output_file = build_incremental_output_file("/output/test", "")

    assert output_file.startswith("/output/test/updates/")
    assert output_file.endswith(".parquet")


@patch("pgstac_geoparquet_exporter.__main__.export_items_to_parquet")
@patch("pathlib.Path.mkdir")
@patch("pathlib.Path.exists")
@patch(
    "builtins.open",
    new_callable=mock_open,
    read_data="collections:\n  - name: empty-col\n",
)
def test_empty_collection_does_not_crash(
    mock_file, mock_exists, mock_mkdir, mock_to_parquet, base_env
):
    """Verify empty collection raises StopIteration and is handled gracefully"""
    mock_exists.return_value = False
    mock_to_parquet.side_effect = StopIteration  # Empty collection
    base_env["EXPORT_MODE"] = "complete"

    with patch.dict(os.environ, base_env, clear=True):
        result = main()

    # Should exit 0 when only empty collections are skipped
    assert result == 0
    mock_to_parquet.assert_called_once()


@patch("pgstac_geoparquet_exporter.__main__.export_items_to_parquet")
@patch("pathlib.Path.mkdir")
@patch("pathlib.Path.exists")
@patch(
    "builtins.open",
    new_callable=mock_open,
    read_data="collections:\n  - name: valid-col\n  - name: empty-col\n",
)
def test_mixed_valid_and_empty_collections(
    mock_file, mock_exists, mock_mkdir, mock_to_parquet, base_env
):
    """Verify mixed case: one valid collection and one empty exports valid one and exits 0"""
    mock_exists.return_value = False
    # First call succeeds, second raises StopIteration
    mock_to_parquet.side_effect = [None, StopIteration]
    base_env["EXPORT_MODE"] = "complete"

    with patch.dict(os.environ, base_env, clear=True):
        result = main()

    # Should exit 0 when only empty collections are skipped
    assert result == 0
    assert mock_to_parquet.call_count == 2


@patch("pgstac_geoparquet_exporter.__main__.export_items_to_parquet")
@patch("pathlib.Path.mkdir")
@patch("pathlib.Path.exists")
@patch(
    "builtins.open",
    new_callable=mock_open,
    read_data="collections:\n  - name: error-col\n",
)
def test_real_error_causes_nonzero_exit(
    mock_file, mock_exists, mock_mkdir, mock_to_parquet, base_env
):
    """Verify real error (not StopIteration) causes non-zero exit"""
    mock_exists.return_value = False
    mock_to_parquet.side_effect = RuntimeError("Network error")
    base_env["EXPORT_MODE"] = "complete"

    with patch.dict(os.environ, base_env, clear=True):
        result = main()

    # Should exit 1 when real errors occur
    assert result == 1
    mock_to_parquet.assert_called_once()


@patch("pgstac_geoparquet_exporter.__main__.export_items_to_parquet")
@patch("pathlib.Path.mkdir")
@patch("pathlib.Path.exists")
@patch(
    "builtins.open",
    new_callable=mock_open,
    read_data="collections:\n  - name: col1\n  - name: col2\n  - name: col3\n",
)
def test_all_collections_fail_returns_nonzero(
    mock_file, mock_exists, mock_mkdir, mock_to_parquet, base_env, caplog
):
    """Verify exit code 1 when all collections fail"""
    caplog.set_level("INFO")
    mock_exists.return_value = False
    mock_to_parquet.side_effect = RuntimeError("DB connection failed")
    base_env["EXPORT_MODE"] = "complete"

    with patch.dict(os.environ, base_env, clear=True):
        result = main()

    assert result == 1
    assert mock_to_parquet.call_count == 3
    log_text = caplog.text
    assert "Failed: 3" in log_text
    assert "Exported successfully: 0" in log_text


@patch("pgstac_geoparquet_exporter.__main__.export_items_to_parquet")
@patch("pathlib.Path.mkdir")
@patch("pathlib.Path.exists")
@patch(
    "builtins.open",
    new_callable=mock_open,
    read_data="collections:\n  - name: col1\n  - name: col2\n  - name: col3\n",
)
def test_summary_stats_logged(
    mock_file, mock_exists, mock_mkdir, mock_to_parquet, base_env, caplog
):
    """Verify summary statistics are logged correctly"""
    caplog.set_level("INFO")
    mock_exists.return_value = False
    # col1: success, col2: empty, col3: error
    mock_to_parquet.side_effect = [None, StopIteration, RuntimeError("Test error")]
    base_env["EXPORT_MODE"] = "complete"

    with patch.dict(os.environ, base_env, clear=True):
        result = main()

    log_text = caplog.text
    # Check summary is present
    assert "Export Summary" in log_text
    assert "Total collections seen: 3" in log_text
    assert "Exported successfully: 1" in log_text
    assert "Skipped (empty): 1" in log_text
    assert "Failed: 1" in log_text
    assert "Exported collections: col1" in log_text
    assert "Failed collection col3: RuntimeError: Test error" in log_text
    # Should exit 1 because of the error
    assert result == 1


@patch("pgstac_geoparquet_exporter.__main__.get_pgstac_partitions")
@patch("pgstac_geoparquet_exporter.__main__.export_items_to_parquet")
@patch("pathlib.Path.mkdir")
@patch(
    "builtins.open",
    new_callable=mock_open,
    read_data="collections:\n  - name: empty-partitioned\n    partition_frequency: YS\n",
)
def test_empty_partitioned_collection_does_not_crash(
    mock_file, mock_mkdir, mock_to_parquet, mock_get_partitions, base_env, caplog
):
    """A partitioned collection with no items is skipped, not failed"""
    caplog.set_level("INFO")
    mock_get_partitions.return_value = [
        _partition("other", "items.parquet", 2020),
        _partition("empty-partitioned", "items.parquet", 2020),
    ]
    mock_to_parquet.side_effect = StopIteration  # Partition without items
    base_env["EXPORT_MODE"] = "complete"

    with patch.dict(os.environ, base_env, clear=True):
        result = main()

    # Should exit 0 when only empty collections are skipped
    assert result == 0
    mock_to_parquet.assert_called_once()
    assert "Skipped (empty): 1" in caplog.text


@patch("pgstac_geoparquet_exporter.__main__.export_items_to_parquet")
@patch("pathlib.Path.mkdir")
@patch(
    "builtins.open",
    new_callable=mock_open,
    read_data="collections:\n  - name: empty-col\n",
)
def test_incremental_mode_empty_collection(
    mock_file, mock_mkdir, mock_to_parquet, base_env
):
    """Verify incremental mode handles empty collections gracefully"""
    mock_to_parquet.side_effect = StopIteration
    base_env["EXPORT_MODE"] = "incremental"

    with patch.dict(os.environ, base_env, clear=True):
        result = main()

    # Should exit 0 when only empty collections are skipped
    assert result == 0
    mock_to_parquet.assert_called_once()


@patch("pgstac_geoparquet_exporter.__main__.export_items_to_parquet")
@patch("pathlib.Path.mkdir")
@patch("pathlib.Path.exists")
@patch(
    "builtins.open",
    new_callable=mock_open,
    read_data="collections:\n  - name: col1\n  - name: col2\n    rewrite: false\n",
)
def test_skipped_file_not_counted_as_failure(
    mock_file, mock_exists, mock_mkdir, mock_to_parquet, base_env, caplog
):
    """Verify that skipped files (rewrite=false) are tracked separately"""
    caplog.set_level("INFO")

    # First call is col1 (doesn't exist), second is col2 (exists)
    mock_exists.side_effect = [False, True]
    base_env["EXPORT_MODE"] = "complete"

    with patch.dict(os.environ, base_env, clear=True):
        result = main()

    # col1 should be exported, col2 should skip due to file existing and rewrite=false
    assert mock_to_parquet.call_count == 1  # Only col1
    assert result == 0  # Should still exit 0

    log_text = caplog.text
    assert "Total collections seen: 2" in log_text
    assert "Exported successfully: 1" in log_text
    assert "Skipped (existing): 1" in log_text
    assert "Skipped (empty): 0" in log_text
    assert "Failed: 0" in log_text


# Tests for cross-collection bug fix


@patch("pgstac_geoparquet_exporter.__main__.export_items_to_parquet")
@patch("pathlib.Path.mkdir")
@patch(
    "builtins.open",
    new_callable=mock_open,
    read_data="collections:\n  - name: collection-a\n  - name: collection-b\n",
)
def test_incremental_mode_multiple_collections_isolated(
    mock_file, mock_mkdir, mock_to_parquet, base_env
):
    """Verify incremental mode writes dataset files separately for each collection"""
    base_env["EXPORT_MODE"] = "incremental"

    with patch.dict(os.environ, base_env, clear=True):
        result = main()

    assert result == 0
    assert mock_to_parquet.call_count == 2

    # Verify each collection was exported with its own collection parameter
    calls = mock_to_parquet.call_args_list
    call_collections = [call[1]["collection"] for call in calls]
    assert "collection-a" in call_collections
    assert "collection-b" in call_collections

    # Verify output paths point to per-run files under updates/
    call_paths = [call[1]["output_path"] for call in calls]
    assert any(path.startswith("/output/collection-a/updates/") for path in call_paths)
    assert any(path.startswith("/output/collection-b/updates/") for path in call_paths)
    assert all(path.endswith(".parquet") for path in call_paths)


@patch("pgstac_geoparquet_exporter.__main__.export_items_to_parquet")
@patch("pathlib.Path.mkdir")
@patch(
    "builtins.open",
    new_callable=mock_open,
    read_data="collections:\n  - name: noaa-emergency-response\n  - name: sentinel-2-iceland\n  - name: eric.test\n  - name: eric.test2\n",
)
def test_incremental_mode_regression_cross_collection_isolation(
    mock_file, mock_mkdir, mock_to_parquet, base_env
):
    """
    Regression test for cross-collection contamination bug.

    Bug: When syncing collection X in incremental mode, files were written to
    .../geoparquet/X/Y/items.parquet where Y is a different collection.

    This test verifies that each collection writes to its own updates/ run file.
    """
    base_env["EXPORT_MODE"] = "incremental"

    with patch.dict(os.environ, base_env, clear=True):
        result = main()

    assert result == 0
    assert mock_to_parquet.call_count == 4

    # Verify each call writes to the correct updates/ run file
    calls = mock_to_parquet.call_args_list
    for call in calls:
        collection = call[1]["collection"]
        output_path = call[1]["output_path"]

        expected_prefix = f"/output/{collection}/updates/"
        assert output_path.startswith(
            expected_prefix
        ), f"Output path {output_path} does not start with {expected_prefix}"
        assert output_path.endswith(".parquet")

        # Verify collection parameter is passed
        assert "collection" in call[1]


@patch("pgstac_geoparquet_exporter.__main__.export_items_to_parquet")
@patch("pgstac_geoparquet_exporter.__main__.get_all_collections")
@patch("pathlib.Path.mkdir")
@patch("pathlib.Path.exists")
@patch(
    "builtins.open",
    new_callable=mock_open,
    read_data=(
        "exportAll: true\nsettings:\n  chunk_size: 1000\n  statement_timeout: 60000\n"
    ),
)
def test_export_all_applies_top_level_settings(
    mock_file, mock_exists, mock_mkdir, mock_get_all, mock_to_parquet, base_env
):
    """Top-level settings from the chart ConfigMap reach the exporter"""
    mock_exists.return_value = False
    mock_get_all.return_value = [{"name": "col1"}]
    base_env["EXPORT_MODE"] = "complete"

    with patch.dict(os.environ, base_env, clear=True):
        assert main() == 0

    call_kwargs = mock_to_parquet.call_args[1]
    assert call_kwargs["chunk_size"] == 1000
    assert call_kwargs["statement_timeout"] == 60000


@patch("pgstac_geoparquet_exporter.__main__.export_items_to_parquet")
@patch("pathlib.Path.mkdir")
@patch("pathlib.Path.exists")
@patch(
    "builtins.open",
    new_callable=mock_open,
    read_data=(
        "collections:\n  - name: col1\n    chunk_size: 500\n"
        "settings:\n  chunk_size: 1000\n  statement_timeout: 60000\n"
    ),
)
def test_collection_settings_override_defaults(
    mock_file, mock_exists, mock_mkdir, mock_to_parquet, base_env
):
    """Per-collection keys take precedence over top-level settings"""
    mock_exists.return_value = False
    base_env["EXPORT_MODE"] = "complete"

    with patch.dict(os.environ, base_env, clear=True):
        assert main() == 0

    call_kwargs = mock_to_parquet.call_args[1]
    assert call_kwargs["chunk_size"] == 500
    assert call_kwargs["statement_timeout"] == 60000


@patch("pgstac_geoparquet_exporter.__main__.export_items_to_parquet")
@patch("pathlib.Path.mkdir")
@patch("pathlib.Path.exists")
@patch(
    "builtins.open",
    new_callable=mock_open,
    read_data=(
        "failOnCollectionError: false\ncollections:\n  - name: col1\n  - name: col2\n"
    ),
)
def test_fail_on_collection_error_false_returns_zero(
    mock_file, mock_exists, mock_mkdir, mock_to_parquet, base_env, caplog
):
    """Partial failures exit 0 when failOnCollectionError is false"""
    caplog.set_level("INFO")
    mock_exists.return_value = False
    mock_to_parquet.side_effect = [None, RuntimeError("Test error")]
    base_env["EXPORT_MODE"] = "complete"

    with patch.dict(os.environ, base_env, clear=True):
        result = main()

    assert result == 0
    assert "Failed: 1" in caplog.text
    assert "Failed collection col2: RuntimeError: Test error" in caplog.text
