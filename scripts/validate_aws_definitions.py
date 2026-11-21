"""Static syntax and reference checks for local AWS workflow artifacts."""

from __future__ import annotations

import json
import re
from pathlib import Path
from typing import Any

import yaml

ROOT = Path(__file__).resolve().parents[1]


class CloudFormationLoader(yaml.SafeLoader):
    """Safe YAML loader that preserves CloudFormation intrinsic tags as data."""


def _construct_intrinsic(loader: CloudFormationLoader, tag: str, node: yaml.Node) -> Any:
    if isinstance(node, yaml.ScalarNode):
        value = loader.construct_scalar(node)
    elif isinstance(node, yaml.SequenceNode):
        value = loader.construct_sequence(node)
    else:
        value = loader.construct_mapping(node)
    return {tag: value}


CloudFormationLoader.add_multi_constructor("!", _construct_intrinsic)


def _targets(state: dict[str, Any]) -> list[str]:
    targets = []
    if isinstance(state.get("Next"), str):
        targets.append(state["Next"])
    if isinstance(state.get("Default"), str):
        targets.append(state["Default"])
    for choice in state.get("Choices", []):
        if isinstance(choice.get("Next"), str):
            targets.append(choice["Next"])
    for catcher in state.get("Catch", []):
        if isinstance(catcher.get("Next"), str):
            targets.append(catcher["Next"])
    return targets


def validate() -> None:
    definition_path = ROOT / "orchestration/state-machine.asl.json"
    template_paths = sorted((ROOT / "infrastructure").glob("*.yaml"))
    definition = json.loads(definition_path.read_text(encoding="utf-8"))
    templates = {
        path.name: yaml.load(path.read_text(encoding="utf-8"), Loader=CloudFormationLoader)
        for path in template_paths
    }

    states = definition["States"]
    if definition.get("StartAt") not in states:
        raise ValueError("state machine StartAt does not reference a defined state")
    for name, state in states.items():
        missing = set(_targets(state)) - states.keys()
        if missing:
            raise ValueError(f"state {name} targets undefined states: {sorted(missing)}")

    workflow_resources = templates["orchestration-monitoring.yaml"].get("Resources", {})
    glue_resources = templates["glue-silver-job.yaml"].get("Resources", {})
    if "BatchStateMachine" not in workflow_resources or "FailedExecutionAlarm" not in workflow_resources:
        raise ValueError("CloudFormation template is missing workflow monitoring resources")
    if "SilverBatchJob" not in glue_resources:
        raise ValueError("Glue CloudFormation template is missing SilverBatchJob")
    substitutions = workflow_resources["BatchStateMachine"]["Properties"].get(
        "DefinitionSubstitutions", {}
    )
    placeholders = set(re.findall(r"\$\{([^}]+)\}", definition_path.read_text(encoding="utf-8")))
    if placeholders != substitutions.keys():
        raise ValueError(
            "state machine definition substitutions do not match the CloudFormation template: "
            f"placeholders={sorted(placeholders)}, substitutions={sorted(substitutions)}"
        )


if __name__ == "__main__":
    validate()
    print("AWS workflow JSON/YAML parsed; state references and substitutions are valid.")
