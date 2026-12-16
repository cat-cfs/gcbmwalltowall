import duckdb
import psutil
import logging
import itertools
import multiprocessing
import pandas as pd
from concurrent.futures import ProcessPoolExecutor
from concurrent.futures import as_completed
from typing import Any
from functools import cached_property
from pathlib import Path
from collections import defaultdict
from arrow_space import dataset_common
from arrow_space.raster_indexed_dataset import RasterIndexedDataset
from arrow_space.flattened_coordinate_dataset import FlattenedCoordinateDataset
from cbm4.app.spatial.gcbm_input.timestep_interpreter import TimestepInterpreter


class ParameterDatasetPreprocessor:

    def __init__(
        self,
        timestep_interpreter: TimestepInterpreter,
        cbm_defaults_path: str | Path,
        max_workers: int | None = None,
    ):
        self._timestep_interpreter = timestep_interpreter
        self._cbm_defaults_path = str(cbm_defaults_path)
        self._max_workers = max_workers

    def preprocess(
        self,
        input_dataset_config: dict[str, str],
        output_dataset_config: dict[str, str]
    ):
        logging.info("Preprocessing spatial timeseries parameters")
        input_ds = FlattenedCoordinateDataset(**input_dataset_config)
        dataset_common.create_empty(
            output_dataset_config["dataset_name"],
            output_dataset_config["storage_type"],
            output_dataset_config["storage_path_or_uri"],
            input_ds.chunks,
            {
                "chunk_index": "int32",
                "timestep": "int32",
            },
            input_ds.get_geo_metadata(),
        )

        attribute_tables = self._get_attribute_tables(input_ds)
        layers_by_timestep = self._get_layers_by_timestep(input_ds, attribute_tables)
        partitions = input_ds.get_partition_values()
        jobs = list(itertools.product(layers_by_timestep.items(), partitions))

        chunk_x_size = input_ds.meta.get_chunks()[0].x_size
        chunk_y_size = input_ds.meta.get_chunks()[0].y_size
        max_workers_cap = int(
            psutil.virtual_memory().available
            / (len(layers_by_timestep) * 8 * chunk_x_size * chunk_y_size)
        )

        max_workers = min(
            max(
                min(self._max_workers or psutil.cpu_count() or 1, len(jobs) or 1),
                1
            ),
            max_workers_cap
        )

        futures = []
        with ProcessPoolExecutor(
            max_workers, mp_context=multiprocessing.get_context("spawn")
        ) as pool:
            for (timestep, layers), partition in jobs:
                futures.append(
                    pool.submit(
                        self._preprocess_chunk, input_dataset_config, output_dataset_config, layers, attribute_tables, timestep, partition
                    )
                )

            n_futures = len(futures)
            i = 0
            for _ in as_completed(futures):
                i += 1
                logging.info(f"  chunk {i} / {n_futures}")

    def _preprocess_chunk(
        self,
        input_dataset_config: dict[str, str],
        output_dataset_config: dict[str, str],
        layers: list[str],
        attribute_tables: dict[str, pd.DataFrame],
        timestep: int,
        partition: dict[str, Any]
    ):
        input_ds = FlattenedCoordinateDataset(**input_dataset_config)
        output_ds = RasterIndexedDataset(**output_dataset_config)
        partition_filter = [(k, "=", v) for k, v in partition.items()]
        partition_data = defaultdict(list)
        for layer in layers:
            layer_data = input_ds.read_pandas(
                filters=partition_filter,
                read_cols=["chunk_index", "raster_index", layer],
            )

            timeseries_tag = next(t for t in input_ds.get_tags(layer) if "timeseries" in t)
            if timeseries_tag.count(":") == 2:
                _, timeseries_name, year = timeseries_tag.split(":")
                timestep = self._timestep_interpreter.get_timestep({"year": year})
                layer_data["timestep"] = timestep
                partition_data[timeseries_name].append(
                    layer_data.rename(columns={layer: timeseries_name})
                )
            else:
                _, timeseries_name = timeseries_tag.split(":")
                partition_data[timeseries_name].append(
                    pd.merge(
                        layer_data,
                        attribute_tables[layer],
                        left_on=layer,
                        right_on="id",
                    )[["chunk_index", "raster_index", "timestep", "value"]].rename(
                        columns={"value": timeseries_name}
                    ).query(f"timestep == {timestep}")
                )

        joined_data = None
        for timeseries_data in partition_data.values():
            timeseries_data = pd.concat(timeseries_data).drop_duplicates(
                subset=["timestep", "chunk_index", "raster_index"]
            )

            if joined_data is None:
                joined_data = timeseries_data
            else:
                joined_data = pd.merge(
                    joined_data,
                    timeseries_data,
                    how="outer",
                    on=["timestep", "chunk_index", "raster_index"]
                )

        out_data, out_data_raster_index = output_ds.as_raster_indexed(joined_data)
        out_data = self._ensure_correct_data_types(out_data)
        out_data_raster_index["timestep"] = timestep
        output_ds.write(out_data)
        output_ds.write_raster_index(out_data_raster_index)

    def ensure_timeseries_coverage(
        self, parameter_ds_config: dict[str, str], start_year: int, end_year: int
    ):
        """Ensure contiguous timeseries by extending the first timestep's data
        backward to `start_year`, and all other timesteps forward to fill any
        gaps up to `end_year`.
        """
        logging.info(f"Ensuring timeseries parameter coverage from {start_year} to {end_year}")
        start_timestep = self._timestep_interpreter.get_timestep({"year": start_year})
        end_timestep = self._timestep_interpreter.get_timestep({"year": end_year})

        parameter_ds = RasterIndexedDataset(**parameter_ds_config)
        if not parameter_ds.data_exists():
            return
        
        parameter_timesteps = sorted(
            list({int(p["timestep"]) for p in parameter_ds.get_partition_values()})
            + [end_timestep + 1]
        )

        fill_timesteps = [
            (parameter_timesteps[0], list(range(start_timestep, parameter_timesteps[0]))),
            *zip(
                parameter_timesteps,
                [
                    list(range(parameter_timesteps[i] + 1, parameter_timesteps[i + 1]))
                    for i in range(len(parameter_timesteps) - 1)
                ]
            ),
        ]

        chunk_indices = {p["chunk_index"] for p in parameter_ds.get_partition_values()}
        jobs = list(itertools.product(chunk_indices, fill_timesteps))
        chunk_x_size = parameter_ds.meta.get_chunks()[0].x_size
        chunk_y_size = parameter_ds.meta.get_chunks()[0].y_size
        max_workers_cap = int(
            psutil.virtual_memory().available
            / (len(parameter_ds.get_layer_names()) * 8 * chunk_x_size * chunk_y_size)
        )

        max_workers = min(
            max(
                min(self._max_workers or psutil.cpu_count() or 1, len(jobs) or 1),
                1
            ),
            max_workers_cap
        )

        futures = []
        with ProcessPoolExecutor(
            max_workers, mp_context=multiprocessing.get_context("spawn")
        ) as pool:
            for chunk_index, (template_timestep, missing_timesteps) in jobs:
                if not missing_timesteps:
                    continue
                
                futures.append(
                    pool.submit(
                        self._ensure_chunk_timeseries_coverage,
                        parameter_ds_config,
                        chunk_index,
                        template_timestep,
                        missing_timesteps
                    )
                )

            n_futures = len(futures)
            i = 0
            for _ in as_completed(futures):
                i += 1
                logging.info(f"  chunk {i} / {n_futures}")

    def _ensure_chunk_timeseries_coverage(
        self,
        parameter_ds_config: dict[str, str],
        chunk_index: int,
        template_timestep: int,
        missing_timesteps: list[int]
    ):
        parameter_ds = RasterIndexedDataset(**parameter_ds_config)
        read_filters = [
            ["chunk_index", "=", chunk_index],
            ["timestep", "=", template_timestep]
        ]

        fill_data = parameter_ds.read_pandas(filters=read_filters)
        fill_data_raster_index = parameter_ds.read_pandas(
            parameter_ds.raster_index_table_name, filters=read_filters
        )

        for missing_timestep in missing_timesteps:
            fill_data["timestep"] = missing_timestep
            fill_data_raster_index["timestep"] = missing_timestep
            parameter_ds.write(fill_data)
            parameter_ds.write_raster_index(fill_data_raster_index)

    def _get_attribute_tables(self, ds: FlattenedCoordinateDataset) -> dict[str, pd.DataFrame]:
        attribute_tables = {
            k: v for k, v in {
                layer_name: ds.get_attributes(layer_name)
                for layer_name in ds.get_layer_names()
            }.items() if v is not None
        }

        for attribute_table in attribute_tables.values():
            attribute_table["timestep"] = attribute_table.astype(
                {"year": "int"}
            ).apply(self._timestep_interpreter.get_timestep, axis=1)

        return attribute_tables

    def _ensure_correct_data_types(self, parameter_data: pd.DataFrame):
        data_types = self._parameter_data_types
        
        return parameter_data.astype({
            c: data_types.get(c, "str") for c in parameter_data.columns
        })

    @cached_property
    def _parameter_data_types(self):
        with duckdb.connect(self._cbm_defaults_path) as cbm_defaults:
            dtypes = cbm_defaults.query(
                """
                SELECT DISTINCT
                    column_name,
                    CASE
                        WHEN data_type = 'BIGINT' THEN 'int64'
                        WHEN data_type = 'BOOLEAN' THEN 'bool'
                        WHEN data_type = 'DOUBLE' THEN 'double'
                        WHEN data_type = 'FLOAT' THEN 'float'
                        WHEN data_type = 'INTEGER' THEN 'int32'
                        WHEN data_type = 'VARCHAR' THEN 'str'
                        WHEN data_type = 'TEXT' THEN 'str'
                        ELSE 'str'
                    END AS pandas_dtype
                FROM DUCKDB_COLUMNS()
                WHERE database_name <> 'system'
                """
            ).df()

            type_map = {
                row["column_name"]: row["pandas_dtype"]
                for _, row in dtypes.iterrows()
            }

            type_map["index"] = "int64"

        return type_map

    def _get_layers_by_timestep(
        self, input_ds: FlattenedCoordinateDataset, attribute_tables: dict[str, pd.DataFrame]
    ) -> dict[int, list[str]]:
        layers_by_timestep = defaultdict(list)
        for layer in input_ds.get_layer_names():
            layer_timesteps = []
            layer_attributes = attribute_tables.get(layer)
            if layer_attributes is not None:
                layer_timesteps = layer_attributes["timestep"].unique().tolist()
            else:
                timeseries_tag = next(t for t in input_ds.get_tags(layer) if "timeseries" in t)
                if timeseries_tag.count(":") == 2:
                    _, _, year = timeseries_tag.split(":")
                    layer_timesteps = [self._timestep_interpreter.get_timestep({"year": year})]

            for timestep in layer_timesteps:
                layers_by_timestep[timestep].append(layer)

        return layers_by_timestep
