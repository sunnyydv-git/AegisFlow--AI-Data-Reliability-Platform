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
    streaming_resources = templates["streaming-consumer.yaml"].get("Resources", {})
    if "BatchStateMachine" not in workflow_resources or "FailedExecutionAlarm" not in workflow_resources:
        raise ValueError("CloudFormation template is missing workflow monitoring resources")
    if "SilverBatchJob" not in glue_resources or "SilverCatalogDatabase" not in glue_resources:
        raise ValueError("Glue CloudFormation template is missing the job or Silver Catalog database")
    required_streaming_resources = {
        "EventStream",
        "StreamConsumer",
        "StreamEventSourceMapping",
        "ConsumerErrorsAlarm",
        "ConsumerThrottlesAlarm",
        "ConsumerIteratorAgeAlarm",
    }
    if required_streaming_resources - streaming_resources.keys():
        raise ValueError("Streaming CloudFormation template is missing a required consumer resource")
    mapping = streaming_resources["StreamEventSourceMapping"]["Properties"]
    if mapping.get("StartingPosition") != "LATEST" or mapping.get("MaximumBatchingWindowInSeconds") != 1:
        raise ValueError("Streaming event mapping must start at LATEST with a one-second batch window")
    if mapping.get("BatchSize", 0) > 10 and mapping.get("MaximumBatchingWindowInSeconds", 0) < 1:
        raise ValueError("Kinesis batches larger than 10 require a batching window of at least one second")
    stream_properties = streaming_resources["EventStream"]["Properties"]
    if stream_properties.get("ShardCount") != 1 or stream_properties.get("RetentionPeriodHours") != 24:
        raise ValueError("Demo Kinesis stream must retain one shard for the minimum 24 hours")
    consumer_properties = streaming_resources["StreamConsumer"]["Properties"]
    if consumer_properties.get("Handler") != "ingestion.streaming.lambda_consumer.handler":
        raise ValueError("Streaming Lambda handler must point to the tested consumer entry point")
    if consumer_properties.get("Timeout") != 30 or consumer_properties.get("MemorySize") != 256:
        raise ValueError("Streaming Lambda must use the documented bounded timeout and memory")
    glue_job = glue_resources["SilverBatchJob"]["Properties"]
    catalog_name = {"Ref": "CatalogDatabaseName"}
    if glue_job["DefaultArguments"].get("--CATALOG_DATABASE") != catalog_name:
        raise ValueError("Glue job catalog database argument must match its stack database")
    if glue_job["DefaultArguments"].get("--enable-continuous-cloudwatch-log") != "true":
        raise ValueError("Glue job must enable continuous CloudWatch logs for EMF quality metrics")
    if glue_job["DefaultArguments"].get("--STREAM_MANIFEST_URIS") != "[]":
        raise ValueError("Glue job streaming marker argument must default to an empty JSON array")
    catalog_properties = glue_resources["SilverCatalogDatabase"]["Properties"]
    if catalog_properties["DatabaseInput"].get("Name") != catalog_name:
        raise ValueError("Glue Catalog database name must match the Glue job argument")
    substitutions = workflow_resources["BatchStateMachine"]["Properties"].get(
        "DefinitionSubstitutions", {}
    )
    placeholders = set(re.findall(r"\$\{([^}]+)\}", definition_path.read_text(encoding="utf-8")))
    if placeholders != substitutions.keys():
        raise ValueError(
            "state machine definition substitutions do not match the CloudFormation template: "
            f"placeholders={sorted(placeholders)}, substitutions={sorted(substitutions)}"
        )
    if "RunStreamingSilverJob" not in states:
        raise ValueError("state machine is missing the streaming-to-Silver Glue path")
    stream_arguments = states["RunStreamingSilverJob"]["Parameters"]["Arguments"]
    if stream_arguments.get("--STREAM_MANIFEST_URIS.$") != "States.JsonToString($.stream_manifest_uris)":
        raise ValueError("streaming marker URIs must be serialized for the Glue job argument")

    for path in sorted((ROOT / "sql/gold").glob("*.sql")):
        sql = path.read_text(encoding="utf-8")
        required = (
            "aegisflow_silver.batch_publications",
            "glue_job_run_id",
            "status = 'SUCCEEDED'",
        )
        if any(fragment not in sql for fragment in required):
            raise ValueError(f"Gold view {path.name} is missing the publication marker gate")


if __name__ == "__main__":
    validate()
    print("AWS workflow JSON/YAML parsed; state references and substitutions are valid.")
