"""Shared sensor evaluation for per-source post-upgrade jobs (ADR 0066, ADR 0073)."""

from __future__ import annotations

import json
from collections.abc import Collection, Mapping, Sequence
from dataclasses import dataclass

import dagster as dg
from analytics_client_config.run_tags import EXCLUSIVE_RESOURCE

from analytics_ingestion.kit.dagster import ACTIVE, active_runs, run_setting
from analytics_ingestion.kit.runtime import resource_tag

ATTEMPTS = 3
WAITING = tuple(ACTIVE)


@dataclass(frozen=True)
class SensorSpec:
    """A per-source upgrade job and the tag that fingerprints each request."""

    job_name: str
    op_name: str
    fingerprint_tag: str


@dataclass(frozen=True)
class Evaluation:
    """Current inputs for one post-upgrade sensor tick."""

    fingerprints: Mapping[str, str]
    recorded: Mapping[str, str]
    runs: Mapping[str, Sequence[dg.DagsterRunStatus]]
    blocked: Collection[str] = ()


@dataclass(frozen=True)
class Decision:
    """Run requests to issue and source fingerprints to save in the cursor."""

    requests: list[dg.RunRequest]
    cursor: dict[str, str]


def decide(spec: SensorSpec, state: Evaluation) -> Decision:
    """Decide which sources need a run and which fingerprints are recorded."""
    cursor = {s: f for s, f in state.recorded.items() if s in state.fingerprints}
    requests: list[dg.RunRequest] = []
    for source, current in sorted(state.fingerprints.items()):
        if state.recorded.get(source) == current or source in state.blocked:
            continue
        key = f"{source}:{current}"
        statuses = state.runs.get(key, ())
        if any(status in WAITING for status in statuses):
            continue
        if dg.DagsterRunStatus.SUCCESS in statuses:
            cursor[source] = current
        elif len(statuses) < ATTEMPTS:
            requests.append(
                dg.RunRequest(
                    run_key=f"{key}:{len(statuses) + 1}",
                    run_config={"ops": {spec.op_name: {"config": {"source": source}}}},
                    tags={
                        EXCLUSIVE_RESOURCE: resource_tag(source),
                        spec.fingerprint_tag: key,
                    },
                )
            )
    return Decision(requests, cursor)


def active_sources(instance: dg.DagsterInstance, spec: SensorSpec) -> frozenset[str]:
    """Sources with an active or queued run of ``spec.job_name``."""
    found: set[str] = set()
    for run in active_runs(instance, job=spec.job_name):
        if tag := run.tags.get(spec.fingerprint_tag):
            found.add(tag.split(":")[0])
        elif isinstance(source := run_setting(run, spec.op_name, "source"), str):
            found.add(source)
    return frozenset(found)


def evaluate(
    context: dg.SensorEvaluationContext,
    spec: SensorSpec,
    fingerprints: Mapping[str, str],
    blocked: Collection[str] = (),
) -> dg.SensorResult:
    """Inspect recent runs for changed sources and produce a sensor result."""
    recorded: dict[str, str] = json.loads(context.cursor) if context.cursor else {}
    runs: dict[str, list[dg.DagsterRunStatus]] = {}
    for source, current in fingerprints.items():
        if recorded.get(source) == current or source in blocked:
            continue
        key = f"{source}:{current}"
        found = context.instance.get_runs(
            filters=dg.RunsFilter(
                job_name=spec.job_name, tags={spec.fingerprint_tag: key}
            )
        )
        runs[key] = [run.status for run in found]
    decision = decide(spec, Evaluation(fingerprints, recorded, runs, blocked))
    return dg.SensorResult(
        run_requests=decision.requests,
        cursor=json.dumps(decision.cursor, sort_keys=True),
    )
