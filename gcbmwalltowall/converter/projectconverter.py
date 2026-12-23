from __future__ import annotations
import psutil
import json
import logging
import shutil
import pathlib
import numpy as np
import pandas as pd
from arrow_space.flattened_coordinate_dataset import create as create_arrowspace_dataset
from arrow_space.input.input_layer_collection import InputLayerCollection
from cbm4.app.spatial.gcbm_input.gcbm_preprocessor_app import preprocess
from cbm_defaults.app import run as make_cbm_defaults
from sqlalchemy import create_engine
from cbmspec_cbm3.parameters.cbm_defaults import volume_to_biomass
from arrow_space.raster_indexed_dataset import RasterIndexedDataset
from cbm4.app.spatial.spatial_cbm4.classifier_tree import ClassifierTree
from contextlib import contextmanager
from tempfile import TemporaryDirectory
from typing import Any
from gcbmwalltowall.component.preparedproject import PreparedProject
from gcbmwalltowall.converter.rulebasedeventconverter import RuleBasedEventConverter
from gcbmwalltowall.configuration.gcbmconfigurer import GCBMConfigurer
from gcbmwalltowall.converter.layerconverter import (
    DefaultLayerConverter,
    DelegatingLayerConverter,
    LandClassLayerConverter,
    RollbackInfoLayerConverter,
)
from gcbmwalltowall.util.path import Path
from gcbmwalltowall.util.encoding import load_csv
from gcbmwalltowall.converter.parameterdatasetpreprocessor import ParameterDatasetPreprocessor
from cbm4.app.spatial.gcbm_input.timestep_interpreter import build_interpreter_from_config
from cbm4.app.spatial.gcbm_input.timestep_interpreter import YearOffsetTimestepInterpreterConfig
from cbmspec_cbm3.parameters.cbm_defaults import cbm4_parameter_dataset_factory


class ProjectConverter:

    def __init__(self, creation_options=None, disturbance_cohorts=False):
        self._disturbance_cohorts = disturbance_cohorts
        self._creation_options: dict[str, Any] = {
            "chunk_options": {
                "chunk_x_size_max": 2500,
                "chunk_y_size_max": 2500,
            },
            "delete_existing": True,
        }

        self._creation_options.update(creation_options or {})
        self._creation_options["max_workers"]

    def convert(
        self,
        project,
        output_path,
        aidb_path=None,
        spinup_disturbance_type=None,
        preserve_temp_files=False,
        optimize_spinup=False,
        locale="en-CA",
        allow_multiple_transitions=False,
        enable_spinup_disturbance_sequences=False,
    ):
        with TemporaryDirectory() as temp_path:
            temp_dir = Path(temp_path)
            output_path = Path(output_path)
            aidb_path = Path(aidb_path) if aidb_path else None
            shutil.rmtree(output_path, ignore_errors=True)
            output_path.mkdir(parents=True, exist_ok=True)

            self._convert_yields(project, temp_dir)
            cbm_defaults_path = self._build_input_database(project, temp_dir, aidb_path, locale)
            use_cohorts = self._cohorts_enabled(project)

            transition_disturbed_path = temp_dir.joinpath(
                "transitions.csv" if not use_cohorts else "transition_disturbed.csv"
            )

            transition_rules_disturbed_path = temp_dir.joinpath(
                "transition_rules.csv"
                if not use_cohorts
                else "transition_rules_disturbed.csv"
            )

            transitions = self._get_transitions(project)
            if project.rule_based_disturbances_path.exists():
                transitions = self._prepare_rule_based_disturbances(
                    project,
                    transitions,
                    temp_dir
                )
            
            if not transitions.empty:
                transitions.to_csv(transition_disturbed_path, index=False)

            transition_rules = self._get_transition_rules(project)
            if not transition_rules.empty:
                transition_rules.to_csv(transition_rules_disturbed_path, index=False)

            if use_cohorts:
                transition_undisturbed = self._get_transition_undisturbed(project)
                if not transition_undisturbed.empty:
                    transition_undisturbed.to_csv(
                        temp_dir.joinpath("transition_undisturbed.csv"), index=False
                    )

                transition_rules_undisturbed = self._get_transition_rules_undisturbed(
                    project
                )
                if not transition_rules_undisturbed.empty:
                    transition_rules_undisturbed.to_csv(
                        temp_dir.joinpath("transition_rules_undisturbed.csv"),
                        index=False,
                    )

            subconverters = [
                LandClassLayerConverter(),
                RollbackInfoLayerConverter(),
                DefaultLayerConverter(
                    name_remappings={
                        "initial_age": "age",
                        "inventory_delay": "delay",
                    }
                ),
            ]

            cbm4_config = self._create_cbm4_config(
                project, output_path, spinup_disturbance_type, locale, allow_multiple_transitions
            )
            
            layer_converter = DelegatingLayerConverter(subconverters)
            self._convert_spatial_data(layer_converter, project, temp_dir)
            max_workers = min(
                self._creation_options.get("max_workers") or psutil.cpu_count() or 1,
                int((psutil.virtual_memory().available * 0.8) / (4 * 1024**3))
            )

            preprocess_config = {
                "data_dir": str(temp_dir),
                "inventory_dataset": {
                    "dataset_name": "inventory",
                    "storage_type": "local_storage",
                    "path_or_uri": str(output_path.joinpath("inventory")),
                },
                "disturbance_dataset": {
                    "dataset_name": "disturbance",
                    "storage_type": "local_storage",
                    "path_or_uri": str(output_path.joinpath("disturbance")),
                },
                "timestep_interpreter": {
                    "type": "year_offset",
                    "year_offset": cbm4_config["start_year"] - 1,
                },
                "disturbance_event_sorter": {
                    "type": "list",
                    "sort_order": cbm4_config["disturbance_order"],
                },
                "cbm_defaults_locale": cbm4_config.get("cbm_defaults_locale", "en-CA"),
                "default_inventory_values": cbm4_config.get(
                    "default_inventory_values"
                ),
                "default_inventory_tags": cbm4_config.get(
                    "default_inventory_tags"
                ),
                "max_workers": max_workers,
                "enable_spinup_disturbance_sequences": enable_spinup_disturbance_sequences,
            }

            for extra_data_file in (
                project.disturbance_rules_path,
                project.cohort_sorts_path,
                project.cohort_filters_path,
            ):
                if extra_data_file.exists():
                    shutil.copyfile(
                        extra_data_file, temp_dir.joinpath(extra_data_file.name)
                    )

            preprocess(preprocess_config)

            parameter_ds_path = temp_dir.joinpath("parameters.arrowspace")
            if parameter_ds_path.exists():
                parameter_preprocessor = ParameterDatasetPreprocessor(
                    build_interpreter_from_config(
                        YearOffsetTimestepInterpreterConfig.model_validate(
                            preprocess_config["timestep_interpreter"]
                        )
                    ),
                    cbm_defaults_path,
                    max_workers=self._creation_options.get("max_workers"),
                )

                out_parameter_ds_config = {
                    "dataset_name": "step_parameters",
                    "storage_type": "local_storage",
                    "storage_path_or_uri": str(output_path.joinpath("step_parameters"))
                }

                parameter_preprocessor.preprocess(
                    {
                        "dataset_name": "parameters",
                        "storage_type": "local_storage",
                        "storage_path_or_uri": str(parameter_ds_path)
                    },
                    out_parameter_ds_config,
                )

                parameter_preprocessor.ensure_timeseries_coverage(
                    out_parameter_ds_config,
                    cbm4_config["start_year"],
                    cbm4_config["end_year"],
                )

                cbm4_parameter_dataset_factory.step_parameter_dataset_append(
                    RasterIndexedDataset(
                        preprocess_config["inventory_dataset"]["dataset_name"],
                        preprocess_config["inventory_dataset"]["storage_type"],
                        preprocess_config["inventory_dataset"]["path_or_uri"],
                    ),
                    RasterIndexedDataset(
                        preprocess_config["disturbance_dataset"]["dataset_name"],
                        preprocess_config["disturbance_dataset"]["storage_type"],
                        preprocess_config["disturbance_dataset"]["path_or_uri"],
                    ),
                    RasterIndexedDataset(**out_parameter_ds_config),
                    str(cbm_defaults_path),
                    locale,
                    cbm4_config["use_smoother"],
                )

                cbm4_config["cbm4_spatial_dataset"]["step_parameters"] = {
                    "dataset_name": out_parameter_ds_config["dataset_name"],
                    "storage_type": out_parameter_ds_config["storage_type"],
                    "path_or_uri": out_parameter_ds_config["dataset_name"],
                }

                json.dump(
                    cbm4_config,
                    open(output_path.joinpath("cbm4_config.json"), "w", encoding="utf8"),
                    indent=4,
                    ensure_ascii=False,
                )

            if optimize_spinup:
                self._optimize_spinup(preprocess_config, cbm_defaults_path, output_path)

            if preserve_temp_files:
                shutil.copytree(temp_dir, output_path.joinpath("temp"))

    def _optimize_spinup(
        self, preprocess_config: dict, cbm_defaults_path: pathlib.Path, output_path: pathlib.Path
    ):
        inventory_ds = RasterIndexedDataset(
            preprocess_config["inventory_dataset"]["dataset_name"],
            preprocess_config["inventory_dataset"]["storage_type"],
            preprocess_config["inventory_dataset"]["path_or_uri"],
        )

        self._optimize_spinup_phase(preprocess_config, cbm_defaults_path, output_path)
        if inventory_ds.table_exists("historic_yield"):
            self._optimize_spinup_phase(preprocess_config, cbm_defaults_path, output_path, True)

    def _optimize_spinup_phase(
        self, preprocess_config: dict, cbm_defaults_path: pathlib.Path, output_path: pathlib.Path, historic: bool = False
    ):
        # Transform the yields from wide to long format.
        inventory_ds = RasterIndexedDataset(
            preprocess_config["inventory_dataset"]["dataset_name"],
            preprocess_config["inventory_dataset"]["storage_type"],
            preprocess_config["inventory_dataset"]["path_or_uri"],
        )

        yield_table = "historic_yield" if historic else "yield"
        yields = inventory_ds.read_table_pandas(yield_table)
        
        classifier_names = list(
            yields.columns[: list(yields.columns).index("species")]
        )

        inventory = inventory_ds.read_pandas()

        with TemporaryDirectory() as tmp:
            inventory_ds.extract_file_or_dir("cbm_defaults", str(cbm_defaults_path))
            transformed_yields = volume_to_biomass.volume_to_biomass(
                yields,
                n_yield_table_classifiers=len(classifier_names),
                inventory_df=inventory,
                return_format="HardwoodAndSoftwoodLong",
                cbm_defaults_db_path=str(cbm_defaults_path),
                max_workers=self._creation_options.get("max_workers"),
            )
            
            transformed_yields = transformed_yields[transformed_yields["state.age"] != "?"]

        # Generate gcid and assign to unique yields.
        yield_gcid_col = "gcid"
        inventory_gcid_col = "historic_gcid" if historic else "gcid"
        gcid_cols = [
            c for c in transformed_yields.columns if c.startswith("classifiers.")
        ]

        unique_gcids = (
            transformed_yields[gcid_cols].drop_duplicates().reset_index(drop=True)
        )
        unique_gcids.insert(0, yield_gcid_col, unique_gcids.index + 1)

        transformed_yields = pd.merge(
            transformed_yields, unique_gcids, on=gcid_cols
        )

        # Write out the yield table for use with spinup only (stepping uses ordinary curves).
        out_yield_path = output_path.joinpath(
            f"{'historic_spinup_yields' if historic else 'spinup_yields'}.parquet"
        )

        transformed_yields[
            [yield_gcid_col, "state.age"]
            + [c for c in transformed_yields.columns if "increment" in c]
        ].rename(
            columns={"state.age": "age"}
        ).to_parquet(out_yield_path, index=False)

        # Match the initial inventory (spinup) state to the spinup gcids using the
        # same classifier set matching as the model.
        c_tree = ClassifierTree(
            unique_gcids.rename({c: c.split(".")[-1] for c in gcid_cols}, axis=1),
            value_columns=[yield_gcid_col],
            classifier_columns=classifier_names,
            wildcards={c: "?" for c in classifier_names},
        )

        gcid_df = c_tree.find(inventory[classifier_names])
        inventory[inventory_gcid_col] = gcid_df

        spinup_inventory_path = Path(preprocess_config["data_dir"]).joinpath("gcid_inventory")
        inventory_ds.copy(
            "inventory",
            "local_storage",
            str(spinup_inventory_path),
        )

        spinup_inventory_ds = RasterIndexedDataset(
            "inventory", "local_storage", str(spinup_inventory_path)
        )

        # Append the "parameter" tag to the arrowspace metadata table, so that
        # gcid is interpreted as a parameter by CBM4.
        gcid_added_tags = pd.concat(
            [
                spinup_inventory_ds.meta.get_tags(),
                pd.DataFrame([{"layer_name": inventory_gcid_col, "tag": "parameter"}]),
            ]
        )

        spinup_inventory_ds.meta.write_tags(gcid_added_tags)
        spinup_inventory_ds.write(inventory)

        with GCBMConfigurer.update_json_file(
            str(output_path.joinpath("cbm4_config.json"))
        ) as cbm4_config:
            increment_table_name = "historic_increment_table" if historic else "increment_table"
            if "model_parameters" not in cbm4_config:
                cbm4_config["model_parameters"] = {}

            if "spinup" not in cbm4_config["model_parameters"]:
                cbm4_config["model_parameters"]["spinup"] = {}

            cbm4_config["model_parameters"]["spinup"][increment_table_name] = out_yield_path.name

        if historic:
            spinup_inventory_ds.delete_table("historic_yield")

        shutil.rmtree(preprocess_config["inventory_dataset"]["path_or_uri"])
        shutil.move(spinup_inventory_path, preprocess_config["inventory_dataset"]["path_or_uri"])

    @contextmanager
    def _input_db_connection(self, project):
        input_db_path = (
            project.rollback_db_path if project.has_rollback else project.input_db_path
        )

        connection_url = f"sqlite:///{input_db_path}"
        engine = create_engine(connection_url)
        with engine.connect() as conn:
            yield conn

    def _cohorts_enabled(self, project):
        use_cohorts = (
            self._disturbance_cohorts
            or project.transition_undisturbed_path.exists()
            or project.transition_rules_undisturbed_path.exists()
            or len(project.cohorts) > 0
        )

        return use_cohorts

    def _find_aidb_path(self, project):
        aidb_keys = ["aidb", "AIDBPath"]
        for json_file in project.path.rglob("*.json"):
            json_data = json.load(open(json_file))
            if not isinstance(json_data, dict):
                continue

            for aidb_key in aidb_keys:
                aidb_path = json_data.get(aidb_key)
                if aidb_path:
                    aidb_path = json_file.parent.joinpath(aidb_path).absolute()
                    if aidb_path.exists():
                        return aidb_path

        # Last resort: try the default opscale AIDB path.
        default_aidb_path = Path(
            r"C:\Program Files (x86)\Operational-Scale CBM-CFS3\Admin\DBs",
            "ArchiveIndex_Beta_Install.mdb",
        )

        if default_aidb_path.exists():
            return default_aidb_path

        raise IOError("Failed to locate AIDB.")

    def _convert_spatial_data(self, layer_converter, project, output_path):
        output_path = Path(output_path)
        all_converted_layers = layer_converter.convert(project.layers)
        base_arrowspace_layers = [
            layer for layer in all_converted_layers
            if not any(("timeseries" in tag for tag in layer.tags))
        ]

        base_arrowspace_collection = InputLayerCollection(base_arrowspace_layers)
        creation_options = self._creation_options.copy()
        creation_options["max_workers"] = self._get_max_spatial_workers(
            len(base_arrowspace_layers)
        )

        mask_layers = ["age"] + [
            mask
            for mask in project.masks
            if mask in base_arrowspace_collection.layer_names
        ]

        for optional_mask_layer in ["admin_boundary", "eco_boundary"]:
            if optional_mask_layer in base_arrowspace_collection.layer_names:
                mask_layers.append(optional_mask_layer)

        creation_options["mask_layers"] = mask_layers

        base_dataset_name = "inventory.arrowspace"
        create_arrowspace_dataset(
            base_arrowspace_collection,
            "inventory",
            "local_storage",
            str(
                output_path.joinpath(
                    base_dataset_name
                    + (".cohort0" if self._cohorts_enabled(project) else "")
                )
            ),
            creation_options,
        )

        for i, cohort in enumerate(project.cohorts, 1):
            dataset_name = base_dataset_name + f".cohort{i}"
            cohort_arrowspace_layers = layer_converter.convert(cohort)
            cohort_layer_names = [l.name for l in cohort_arrowspace_layers]
            for base_layer in base_arrowspace_layers:
                if (
                    "historic_disturbance" in base_layer.tags
                    or base_layer.name in cohort_layer_names
                ):
                    continue

                cohort_arrowspace_layers.append(base_layer)

            cohort_arrowspace_collection = InputLayerCollection(
                cohort_arrowspace_layers
            )

            create_arrowspace_dataset(
                cohort_arrowspace_collection,
                "inventory",
                "local_storage",
                str(output_path.joinpath(dataset_name)),
                creation_options,
            )

        timeseries_layers = [
            layer for layer in all_converted_layers
            if any(("timeseries" in tag for tag in layer.tags))
        ]

        if timeseries_layers:
            creation_options = self._creation_options.copy()
            creation_options["max_workers"] = self._get_max_spatial_workers(
                len(timeseries_layers)
            )

            create_arrowspace_dataset(
                InputLayerCollection(timeseries_layers),
                "parameters",
                "local_storage",
                str(output_path.joinpath("parameters.arrowspace")),
                creation_options,
            )

    def _get_max_spatial_workers(self, n_layers: int):
        max_workers = min(
            self._creation_options.get("max_workers") or psutil.cpu_count() or 1,
            int(
                psutil.virtual_memory().available
                / (
                    n_layers
                    * 8
                    * self._creation_options["chunk_options"]["chunk_x_size_max"]
                    * self._creation_options["chunk_options"]["chunk_y_size_max"]
                )
            )
        )

        return max_workers

    def _flatten_pivot_columns(self, pivot_data):
        pivot_data.columns = [
            (
                pivot_data.columns.get_level_values(1)[i]
                if pivot_data.columns.get_level_values(1)[i] != ""
                else pivot_data.columns.get_level_values(0)[i]
            )
            for i in range(len(pivot_data.columns))
        ]

    def _convert_yields(self, project, output_path):
        with self._input_db_connection(project) as conn:
            supports_historic_yields = (
                "historic" in pd.read_sql("SELECT * FROM growth_curve LIMIT 1", conn).columns
            )

            has_historic_yields = supports_historic_yields and (
                len(pd.read_sql("SELECT DISTINCT historic FROM growth_curve", conn)) == 2
            )

            if has_historic_yields:
                self._convert_period_yields(conn, project, output_path, True)
                self._convert_period_yields(conn, project, output_path, False)
            else:
                self._convert_period_yields(conn, project, output_path)

    def _convert_period_yields(self, conn, project, output_path, historic=None):
        gc_filter = f"WHERE gc.historic IS {historic}" if historic is not None else ""
        components = (
            pd.read_sql(
                f"""
                SELECT
                    gcc.id AS growth_curve_component_id, c.name AS classifier_name,
                    cv.value AS classifier_value
                FROM growth_curve gc
                INNER JOIN growth_curve_component gcc
                    ON gc.id = gcc.growth_curve_id
                INNER JOIN growth_curve_classifier_value gccv
                    ON gcc.growth_curve_id = gccv.growth_curve_id
                INNER JOIN classifier_value cv
                    ON gccv.classifier_value_id = cv.id
                INNER JOIN classifier c
                    ON cv.classifier_id = c.id
                {gc_filter}
                """,
                conn,
            )
            .pivot(index="growth_curve_component_id", columns="classifier_name")
            .reset_index()
            .set_index("growth_curve_component_id")
        )
        self._flatten_pivot_columns(components)

        component_species = pd.read_sql(
            f"""
            SELECT gcc.id AS growth_curve_component_id, s.name AS species
            FROM growth_curve gc
            INNER JOIN growth_curve_component gcc
                ON gc.id = gcc.growth_curve_id
            INNER JOIN species s
                ON gcc.species_id = s.id
            {gc_filter}
            """,
            conn,
        ).set_index("growth_curve_component_id")

        component_values = pd.read_sql(
            """
            SELECT gcc.id AS growth_curve_component_id, gcv.age, gcv.merchantable_volume
            FROM growth_curve_component gcc
            INNER JOIN growth_curve_component_value gcv
                ON gcc.id = gcv.growth_curve_component_id
            """,
            conn,
        ).pivot(index="growth_curve_component_id", columns="age")
        self._flatten_pivot_columns(component_values)

        yield_output_path = output_path.joinpath(
            "historic_yield.csv" if historic else "yield.csv"
        )

        yield_curves = (
            components.join(component_species).join(component_values).reset_index()
        )
        
        yield_curves.drop("growth_curve_component_id", axis=1).to_csv(
            yield_output_path, index=False
        )

    def _get_transitions(self, project):
        with self._input_db_connection(project) as conn:
            transitions = (
                pd.read_sql(
                    """
                    SELECT
                        t.id,
                        t.regen_delay AS "state.regeneration_delay",
                        CASE WHEN t.age = -1 THEN '?' ELSE t.age END AS "state.age",
                        'classifiers.' || c.name AS classifier_name,
                        cv.value AS classifier_value
                    FROM transition t
                    INNER JOIN transition_classifier_value tcv
                        ON t.id = tcv.transition_id
                    INNER JOIN classifier_value cv
                        ON tcv.classifier_value_id = cv.id
                    INNER JOIN classifier c
                        ON cv.classifier_id = c.id
                    """,
                    conn,
                )
                .pivot(
                    index=["id", "state.regeneration_delay", "state.age"],
                    columns="classifier_name",
                )
                .reset_index()
            )
            self._flatten_pivot_columns(transitions)

        return self._sort_transition_data_cols(transitions)

    def _get_transition_rules(self, project):
        transitions = self._get_transitions(project)
        with self._input_db_connection(project) as conn:
            transition_rules = (
                pd.read_sql(
                    """
                    SELECT
                        tr.id,
                        tr.transition_id,
                        dt.code AS "parameters.disturbance_type_match",
                        'classifiers.' || c.name || '_match' AS classifier_name,
                        cv.value AS classifier_value
                    FROM transition_rule tr
                    INNER JOIN disturbance_type dt
                        ON tr.disturbance_type_id = dt.id
                    INNER JOIN transition_rule_classifier_value tcv
                        ON tr.id = tcv.transition_rule_id
                    INNER JOIN classifier_value cv
                        ON tcv.classifier_value_id = cv.id
                    INNER JOIN classifier c
                        ON cv.classifier_id = c.id
                    """,
                    conn,
                )
                .pivot(
                    index=["id", "transition_id", "parameters.disturbance_type_match"],
                    columns="classifier_name",
                )
                .reset_index()
            )
            self._flatten_pivot_columns(transition_rules)

        transition_rule_data = transition_rules.merge(
            transitions, left_on="transition_id", right_on="id", suffixes=(None, "_")
        )

        transition_rule_data.drop(
            ["transition_id"]
            + [c for c in transition_rule_data.columns if c.endswith("_")],
            axis=1,
            inplace=True,
        )

        return self._sort_transition_data_cols(transition_rule_data)

    def _get_transition_undisturbed(self, project):
        if not project.transition_undisturbed_path.exists():
            return pd.DataFrame()

        return self._format_transition_undisturbed(
            project, load_csv(str(project.transition_undisturbed_path))
        )

    def _get_transition_rules_undisturbed(self, project):
        if not project.transition_rules_undisturbed_path.exists():
            return pd.DataFrame()

        return self._format_transition_undisturbed(
            project, load_csv(str(project.transition_rules_undisturbed_path))
        )

    def _format_transition_undisturbed(self, project, transition_data):
        if "disturbance_type" in transition_data.columns:
            project_dist_types = self._load_disturbance_types(project)
            dist_type_map = pd.DataFrame(
                {
                    "disturbance_type": project_dist_types.keys(),
                    "disturbance_type_id": project_dist_types.values(),
                }
            )

            transition_data = transition_data.merge(
                dist_type_map, on="disturbance_type"
            )
            transition_data.drop("disturbance_type", axis=1, inplace=True)
        transition_data["age_after"] = transition_data["age_after"].astype(str)
        transition_data.loc[
            (
                (transition_data["age_after"] == "-1")
                | (transition_data["age_after"] == "-1.0")
            ),
            "age_after"
        ] = "?"
        transition_data.rename(
            columns={
                "age_after": "state.age",
                "regen_delay": "state.regeneration_delay",
                "disturbance_type_id": "parameters.disturbance_type_match",
            },
            inplace=True,
        )

        for classifier in project.classifiers:
            transition_data.rename(
                columns={
                    classifier: f"classifiers.{classifier}",
                    f"{classifier}_match": f"classifiers.{classifier}_match",
                },
                inplace=True,
            )

        return self._sort_transition_data_cols(transition_data)

    def _sort_transition_data_cols(self, transition_data):
        cols = transition_data.columns.tolist()
        sorted_cols = sorted(
            cols,
            key=lambda item: (
                0
                if item == "id"
                else (
                    1
                    if "disturbance_type" in item
                    else (
                        2
                        if item.endswith("_match")
                        else (
                            3
                            if item == "state.age"
                            else 4 if item == "state.regeneration_delay" else 5
                        )
                    )
                )
            ),
        )

        return transition_data[sorted_cols]

    def _build_input_database(self, project, output_path, aidb_path=None, locale="en-CA"):
        aidb_path = aidb_path or self._find_aidb_path(project)
        output_cbm_defaults_path = output_path.joinpath("cbm_defaults.db")
        if aidb_path.suffix == ".db":
            shutil.copyfile(aidb_path, output_cbm_defaults_path)
        else:
            make_cbm_defaults(
                {
                    "output_path": output_cbm_defaults_path,
                    "default_locale": locale,
                    "locales": [{"id": 1, "code": locale}],
                    "archive_index_data": [{"locale": locale, "path": str(aidb_path)}],
                }
            )

        return output_cbm_defaults_path

    def _load_disturbance_order(self, project: PreparedProject) -> dict[str, int]:
        ordered_db_dist_types = self._load_disturbance_types(project)
        # ensure no duplicates in the user disturbance type order
        user_disturbance_order = project.disturbance_order
        unique_user_dist_types = set(user_disturbance_order)
        if not len(unique_user_dist_types) == len(user_disturbance_order):
            raise ValueError(
                f"duplicate values detected in user disturbance type order"
            )

        # check that every disturbance type in the user order exists in the database
        unknown_disturbance_types = unique_user_dist_types.difference(
            set(ordered_db_dist_types.keys())
        )

        if unknown_disturbance_types:
            logging.warning(
                "entries in user disturbance type order not found in database - ignoring: "
                f"{unknown_disturbance_types}"
            )

            for unknown_disturbance_type in unknown_disturbance_types:
                user_disturbance_order.remove(unknown_disturbance_type)

        output_order = [
            ordered_db_dist_types[dist_type] for dist_type in user_disturbance_order
        ] + [
            dist_code
            for dist_type, dist_code in ordered_db_dist_types.items()
            if dist_type not in unique_user_dist_types
        ]

        return output_order

    def _load_disturbance_types(self, project) -> dict:
        with self._input_db_connection(project) as conn:
            dist_types = pd.read_sql_query(
                """
                SELECT code, name
                FROM disturbance_type
                WHERE code > 0
                ORDER BY code
                """,
                conn,
            )

        return {str(row["name"]): int(row["code"]) for _, row in dist_types.iterrows()}

    def _create_cbm4_config(
        self, project, output_path, spinup_disturbance_type=None, locale="en-CA", allow_multiple_transitions=False,
    ):
        default_inventory_values = {}
        for required_layer in {
            *project.classifiers, *project.reporting_classifiers, "admin_boundary", "eco_boundary"
        }:
            config_file = GCBMConfigurer.find_config_file(
                project.gcbm_config_path, "Variables", required_layer
            )

            layer_value = json.load(open(config_file, "rb"))["Variables"][
                required_layer
            ]
            if isinstance(layer_value, dict):
                continue

            default_inventory_values[required_layer] = layer_value

        if spinup_disturbance_type:
            default_inventory_values["historic_disturbance_type"] = (
                spinup_disturbance_type
            )
            default_inventory_values["last_pass_disturbance_type"] = (
                spinup_disturbance_type
            )

        if not GCBMConfigurer.find_config_file(
            project.gcbm_config_path, "Variables", "inventory_delay"
        ):
            default_inventory_values["delay"] = 0

        default_inventory_tags = {c: ["reporting_classifier"] for c in project.reporting_classifiers}
        default_inventory_tags.update({c: ["classifier"] for c in project.classifiers})

        config = {
            "resolution": project.resolution,
            "cbm_defaults_locale": locale,
            "cbm4_spatial_dataset": {
                name: {
                    "dataset_name": name,
                    "storage_type": "local_storage",
                    "path_or_uri": name,
                }
                for name in ("inventory", "disturbance", "simulation")
            },
            "default_inventory_values": default_inventory_values,
            "default_inventory_tags": default_inventory_tags,
            "start_year": project.start_year,
            "end_year": project.end_year,
            "use_smoother": project.use_smoother,
            "allow_multiple_transitions": allow_multiple_transitions,
            "disturbance_order": self._load_disturbance_order(project),
        }

        json.dump(
            config,
            open(output_path.joinpath("cbm4_config.json"), "w", encoding="utf8"),
            indent=4,
            ensure_ascii=False,
        )

        return config

    def _prepare_rule_based_disturbances(
        self,
        project,
        transitions,
        temp_dir
    ):
        next_transition_id = np.nanmax((
            transitions.loc[~transitions["id"].isna(), "id"].max() + 1,
            1
        ))

        converter = RuleBasedEventConverter(next_transition_id)
        events, event_transitions = converter.convert(project.rule_based_disturbances_path)
        events.to_csv(
            temp_dir.joinpath(project.rule_based_disturbances_path.name),
            index=False
        )
        
        if event_transitions is None:
            return transitions

        all_transitions = pd.concat([transitions, event_transitions])

        return all_transitions
