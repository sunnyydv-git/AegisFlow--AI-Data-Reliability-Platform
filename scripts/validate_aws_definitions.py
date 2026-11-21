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
    template_path = ROOT / "infrastructure/orchestration-monitoring.yaml"
    definition = json.loads(definition_path.read_text(encoding="utf-8"))
    template = yaml.load(template_path.read_text(encoding="utf-8"), Loader=CloudFormationLoader)

    states = definition["States"]
    if definition.get("StartAt") not in states:
        raise ValueError("state machine StartAt does not reference a defined state")
    for name, state in states.items():
        missing = set(_targets(state)) - states.keys()
        if missing:
            raise ValueError(f"state {name} targets undefined states: {sorted(missing)}")

    resources = template.get("Resources", {})
    if "BatchStateMachine" not in resources or "FailedExecutionAlarm" not in resources:
        raise ValueError("CloudFormation template is missing workflow monitoring resources")
    substitutions = resources["BatchStateMachine"]["Properties"].get(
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
