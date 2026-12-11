import json
import numpy as np
import pandas as pd
from pathlib import Path
from gcbmwalltowall.util.encoding import load_csv


class RuleBasedEventConverter:

    def __init__(self, next_transition_id: int = 1):
        self._next_transition_id = int(next_transition_id)

    def convert(
        self,
        *rule_based_disturbance_paths: str | Path,
    ) -> tuple[pd.DataFrame, pd.DataFrame | None]:
        event_data = []
        transition_data = []
        for rule_based_disturbance_path in rule_based_disturbance_paths:
            events = load_csv(rule_based_disturbance_path).astype(
                {"event_id": "str"}
            )
            
            if "transition" not in events:
                event_data.append(events)
                continue

            unique_transitions = events.loc[
                ~events["transition"].isna(), ["transition"]
            ].drop_duplicates().reset_index(drop=True)

            unique_transitions["disturbed_transition_id"] = (
                np.arange(len(unique_transitions)) + self._next_transition_id
            )

            transition_lookup = dict(
                zip(
                    unique_transitions["transition"],
                    unique_transitions["disturbed_transition_id"]
                )
            )
            
            events["disturbed_transition_id"] = events["transition"].map(
                lambda t: transition_lookup.get(t, -1)
            )

            transitions = pd.DataFrame(
                {
                    "id": row["disturbed_transition_id"],
                    **json.loads(row["transition"])
                }
                for _, row in unique_transitions.iterrows()
            )

            transitions = transitions.astype(
                {c: "str" for c in transitions.columns if c.startswith("classifiers.")}
            )

            required_cols = {
                ("id", "int"): -1,
                ("state.regeneration_delay", "int"): 0,
                ("state.age", "object"): "?",
            }

            for (col, dtype), default_value in required_cols.items():
                if col not in transitions:
                    transitions[col] = default_value
                else:
                    transitions = transitions.astype({col: dtype})
                    transitions.loc[transitions[col].isna(), col] = default_value

            for classifier in (
                c for c in transitions.columns if c.startswith("classifiers.")
            ):
                transitions.loc[transitions[classifier].isna(), classifier] = "?"

            events = events.drop(columns="transition").astype(
                {"disturbed_transition_id": "int"}
            )

            max_merged_transition_id = transitions["id"].max()
            if not np.isnan(max_merged_transition_id):
                self._next_transition_id = int(max_merged_transition_id + 1)
    
            event_data.append(events)
            transition_data.append(transitions)

        all_events = pd.concat(event_data)
        all_transitions = pd.concat(transition_data) if transition_data else None

        if "adjustment_mode" in all_events:
            all_events.fillna({"adjustment_mode": "add_events"}, inplace=True)
        
        return all_events, all_transitions
