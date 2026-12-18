import os

import pytest
from dbt.adapters.duckdb import DuckDBConnectionManager
from dbt.tests.util import relation_from_name, run_dbt

# Follow-up to #1021: register_upstream_external_models reads an unselected
# upstream external model from its files, and without partition types DuckDB
# guesses them from the hive paths (DECIMAL/BOOLEAN become VARCHAR).

upstream_sql = """
{{ config(materialized="external", format="parquet", options={"partition_by": "amount, flag"}) }}
select 1 as id, 1.50::decimal(10,2) as amount, true as flag
"""

downstream_sql = """
{{ config(materialized="table") }}
select * from {{ ref('upstream') }}
"""

schema_yml = """
version: 2
models:
  - name: upstream
    columns:
      - name: id
        data_type: integer
      - name: amount
        data_type: decimal(10,2)
      - name: flag
        data_type: boolean
"""

hive_types_upstream_sql = """
{{ config(
    materialized="external",
    format="parquet",
    options={"partition_by": "amount, flag"},
    parquet_read_options={"union_by_name": false, "hive_types": {"amount": "VARCHAR", "flag": "VARCHAR"}},
) }}
select 1 as id, 1.50::decimal(10,2) as amount, true as flag
"""

EXPECTED_MODEL_TYPES = {"amount": "DECIMAL(10,2)", "flag": "BOOLEAN"}
EXPECTED_HIVE_TYPES = {"amount": "VARCHAR", "flag": "VARCHAR"}


def partition_column_types(project, name):
    relation = relation_from_name(project.adapter, name)
    rows = project.run_sql(
        f"select column_name, column_type from (describe {relation}) "
        f"where column_name in ('amount', 'flag')",
        fetch="all",
    )
    return {row[0]: row[1] for row in rows}


def run_downstream_only(project):
    run_dbt(["run", "--select", "downstream"])
    assert partition_column_types(project, "upstream") == EXPECTED_MODEL_TYPES
    assert partition_column_types(project, "downstream") == EXPECTED_MODEL_TYPES


class _ExternalRoot:
    @pytest.fixture(scope="class")
    def dbt_profile_target(self, dbt_profile_target, tmp_path_factory):
        extroot = str(tmp_path_factory.getbasetemp() / self._extroot_name)
        os.mkdir(extroot)
        dbt_profile_target["external_root"] = extroot
        return dbt_profile_target

    @pytest.fixture(scope="class")
    def project_config_update(self):
        return {"on-run-start": ["{{ register_upstream_external_models() }}"]}


class TestUpstreamPartitionTypesYaml(_ExternalRoot):
    """YAML data_type on the partition columns is used on a fresh database."""

    _extroot_name = "upstream_partition_types_yaml"

    @pytest.fixture(scope="class")
    def models(self):
        return {
            "upstream.sql": upstream_sql,
            "downstream.sql": downstream_sql,
            "schema.yml": schema_yml,
        }

    def test_yaml_types_on_fresh_db(self, project):
        run_dbt(["run"])
        assert partition_column_types(project, "upstream") == EXPECTED_MODEL_TYPES

        DuckDBConnectionManager.close_all_connections()
        run_downstream_only(project)


class TestUpstreamPartitionTypesExistingView(_ExternalRoot):
    """An existing view's partition types are kept when the upstream model is not selected.

    No YAML data_type, so the types have to come from the view the first run
    created, read before register_upstream_external_models replaces it. On a
    file-based database the connections are closed first so the view is loaded
    back from the file, as in a later dbt invocation.
    """

    _extroot_name = "upstream_partition_types_existing_view"

    @pytest.fixture(scope="class")
    def models(self):
        return {
            "upstream.sql": upstream_sql,
            "downstream.sql": downstream_sql,
        }

    def test_existing_view_types(self, project, profile_type):
        run_dbt(["run"])
        assert partition_column_types(project, "upstream") == EXPECTED_MODEL_TYPES

        if profile_type not in ("memory", "nightly"):
            DuckDBConnectionManager.close_all_connections()
        run_downstream_only(project)


class TestUpstreamPartitionTypesHiveTypes(_ExternalRoot):
    """Explicit hive_types in the read options win over YAML data_type."""

    _extroot_name = "upstream_partition_types_hive_types"

    @pytest.fixture(scope="class")
    def models(self):
        return {
            "upstream.sql": hive_types_upstream_sql,
            "downstream.sql": downstream_sql,
            "schema.yml": schema_yml,
        }

    def test_explicit_hive_types_win(self, project):
        run_dbt(["run"])
        assert partition_column_types(project, "upstream") == EXPECTED_HIVE_TYPES

        DuckDBConnectionManager.close_all_connections()
        run_dbt(["run", "--select", "downstream"])
        assert partition_column_types(project, "upstream") == EXPECTED_HIVE_TYPES
        assert partition_column_types(project, "downstream") == EXPECTED_HIVE_TYPES
