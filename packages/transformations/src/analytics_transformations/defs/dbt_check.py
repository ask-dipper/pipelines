"""Check a draft of the client's dbt project in a scratch namespace.

A tool that writes the client's models for a person, such as Dipper, commits
the draft to a branch of the client repository and starts ``dbt_check`` with
that ``ref`` and a ``name``. The run reads the project from that commit
(``client_project``), parses it and runs the toolkit's manifest checks, then
builds it, tests included, into ``<environment>_check_<name>``, the name's
runs of underscores each brought to one: schemas such as
``development_check_orders_staging`` and ``development_check_orders_marts``,
apart from the ones people read. When the environment's namespace keeps a
successful build, it builds only what the draft changes and what depends on
it, reading the rest from that build (``dbt_state``, ADR 0079). It then checks
that each model it compiled reads only what its ``ref()`` and ``source()``
calls declare (``compiled_reads``), a rule failure like the manifest checks'.

Like ``dbt_build``, it fails fast when an enabled source still has an
unmigrated legacy raw schema, and skips toolkit staging whose raw tables have
not loaded yet (logging one warning and reporting ``skipped_raw_tables`` and
``skipped_models``). Client models built on skipped staging or missing client
sources still fail the check, and a check whose exclusions leave zero models or
tests to run fails at ``step="build"`` so required tests are never bypassed.

It reports each model's and test's outcome as run metadata, which Dagster's
API returns: a status, the rows the warehouse says a statement wrote where it
says, how many rows broke each failed test, and dbt's own message for each
node that did not succeed. A failed check also names the step that stopped it
(parse, rules or build) and, when the model checks did, every problem they
found, each with its rule and the node it is about, so the draft is fixed in
one pass. A message is dbt's and the warehouse's text, which can quote a
value, so a consumer shows it only to the people who may read the models. The
run fails when a check or the build does, and its reason ends with each failed
node's message.

Running again with the same name replaces that scratch build. A scratch
namespace holds a copy of the client's models, so its schemas need the same
care as the real ones; ``dbt_check_drop`` removes it.
"""

import os
import re
import tempfile
from collections.abc import Mapping, Sequence
from dataclasses import asdict, dataclass
from pathlib import Path

import dagster as dg
from analytics_client_config.run_tags import CHECK_LANE, startable_tags
from pydantic import Field

from analytics_transformations.client_project import client_project
from analytics_transformations.dbt_runs import (
    EVERYTHING,
    BuiltRelation,
    Narrowing,
    NodeResult,
    Unloaded,
    Where,
    built_relations,
    dbt_build,
    failure_reason,
    log_skipped,
    parse_build,
    reject_skipped_dependents,
    results,
    run_operation,
    unloaded,
)
from analytics_transformations.dbt_state import (
    MANIFEST,
    KeptBuild,
    changed,
    draft_changes,
    last_build,
    narrowable,
    same_macros,
    seeds_compared,
    still_kept,
)
from analytics_transformations.defs.dbt_docs import docs_namespace
from analytics_transformations.drops import DROP_NAMESPACE, active_runs, run_setting
from analytics_transformations.manifest_checks import (
    ManifestProblems,
    check_compiled,
    check_manifest,
)
from analytics_transformations.manifest_values import Problem, read_json

JOB_NAME = "dbt_check"
NAME = re.compile(r"[a-z][a-z0-9_]{0,39}")


class CheckConfig(dg.Config):
    """Which draft to check, and where its scratch build goes."""

    ref: str = Field(
        description=(
            "The branch, tag or commit ID in the client repository that holds "
            "the draft."
        )
    )
    name: str = Field(
        description=(
            "Lowercase letters, digits and underscores naming the scratch "
            "build, such as orders_draft. A later check with the same name "
            "replaces it."
        )
    )
    config_from_ref: bool = Field(
        default=False,
        description="Read client.yaml from the same commit as the models.",
    )


@dataclass(frozen=True)
class Report:
    """What a check found: the commit, the namespace, and each node's outcome."""

    commit: str | None
    namespace: str
    nodes: Sequence[NodeResult]
    config_from_ref: bool
    relations: Sequence[BuiltRelation] = ()
    # The step that stopped a failed check: parse, rules or build.
    step: str = ""
    # Each broken model check, when the rules step stopped it.
    problems: Sequence[Problem] = ()
    skipped: Unloaded = Unloaded()
    # The namespace whose last build the check read unchanged nodes from;
    # empty when it built everything.
    deferred_to: str = ""

    def metadata(
        self,
    ) -> dict[str, dg.TextMetadataValue | dg.IntMetadataValue | dg.JsonMetadataValue]:
        failed = [node for node in self.nodes if node.status in ("error", "fail")]
        return {
            "commit": dg.MetadataValue.text(self.commit or ""),
            "namespace": dg.MetadataValue.text(self.namespace),
            "failed": dg.MetadataValue.int(len(failed)),
            "nodes": dg.MetadataValue.json([asdict(node) for node in self.nodes]),
            "config_source": dg.MetadataValue.text(
                "commit" if self.config_from_ref else "mounted"
            ),
            "relations": dg.MetadataValue.json(
                [asdict(each) for each in self.relations]
            ),
            "step": dg.MetadataValue.text(self.step),
            "problems": dg.MetadataValue.json([asdict(each) for each in self.problems]),
            "skipped_raw_tables": dg.MetadataValue.json(list(self.skipped.tables)),
            "skipped_models": dg.MetadataValue.json(list(self.skipped.models)),
            "deferred_to": dg.MetadataValue.text(self.deferred_to),
        }


def _scratch_name(name: str) -> str:
    """``name`` as its scratch namespace ends: each run of underscores as one,
    none at the end. A staging model's name, stg_<source>__<entity>, has two
    underscores in a row, which generate_schema_name refuses in a namespace."""
    return re.sub("_+", "_", name).rstrip("_")


def scratch_namespace(env: Mapping[str, str], name: str) -> str:
    if not NAME.fullmatch(name):
        raise ValueError(
            f"{name!r} must be lowercase letters, digits and underscores, "
            "starting with a letter, at most 40 characters"
        )
    return f"{docs_namespace(env)}_check_{_scratch_name(name)}"


def check(
    env: Mapping[str, str], ref: str, name: str, *, config_from_ref: bool = False
) -> Report:
    """Parse, check and build the draft at ``ref``; raise ``dg.Failure`` with
    the report when any step fails."""
    draft = CheckConfig(ref=ref, name=name, config_from_ref=config_from_ref)
    return run_check(env, draft, build=True)


@dataclass(frozen=True)
class _Plan:
    """What a check builds, and the kept build it reads the rest from."""

    narrowing: Narrowing = EVERYTHING
    kept: KeptBuild | None = None
    deferred_to: str = ""


def _plan(
    env: Mapping[str, str], where: Where, skipped: Unloaded, manifest: object
) -> _Plan:
    """Build only what the draft changes when the environment's namespace
    keeps a build to read the rest from; build everything when it keeps
    none or the draft changes nothing dbt builds (ADR 0079)."""
    namespace = docs_namespace(env)
    narrow = narrowable(manifest) and seeds_compared(manifest)
    kept = last_build(env, where, namespace) if narrow else None
    kept = kept if kept is not None and same_macros(manifest, kept) else None
    modified = [] if kept is None else changed(env, where, kept, skipped)
    if kept is None or not modified:
        return _Plan()
    return _Plan(draft_changes(manifest, kept, skipped, modified), kept, namespace)


def _build(
    env: Mapping[str, str], where: Where, skipped: Unloaded, plan: _Plan
) -> None:
    """Build as ``plan`` says; fail when a build wrote to the namespace the
    check read from meanwhile, as the check may have read two builds."""
    try:
        dbt_build(env, where, skipped, plan.narrowing)
    except RuntimeError:
        _still_kept(env, plan)
        raise
    _still_kept(env, plan)


def _deferred(plan: _Plan) -> object:
    """The kept build's manifest a build that deferred to it read from."""
    state = plan.narrowing.state
    if not plan.narrowing.defer or state is None:
        return None
    return read_json(state / MANIFEST)


def _still_kept(env: Mapping[str, str], plan: _Plan) -> None:
    if plan.kept is not None and not still_kept(env, plan.deferred_to, plan.kept):
        raise RuntimeError(
            f"a dbt build of {plan.deferred_to} ran while the check read from "
            "it; run the check again"
        )


def run_check(env: Mapping[str, str], draft: CheckConfig, *, build: bool) -> Report:
    """As ``check``; ``build=False`` stops after the model checks, so the
    warehouse is never opened."""
    ref, name, config_from_ref = draft.ref, draft.name, draft.config_from_ref
    namespace = scratch_namespace(env, name)
    with (
        client_project(env, ref, config_from_ref=config_from_ref) as project,
        tempfile.TemporaryDirectory(prefix="dbt-check-") as folder,
    ):
        where = Where(project.path, namespace, Path(folder))
        dbt_env = project.environment(env)
        step = "parse"
        skipped = Unloaded()
        deferred_to = ""
        try:
            parse_build(dbt_env, where)
            step = "rules"
            manifest = read_json(where.target / "manifest.json")
            check_manifest(manifest, namespace=namespace)
            if build:
                step = "build"
                skipped = unloaded(dbt_env, where)
                reject_skipped_dependents(manifest, skipped)
                plan = _plan(dbt_env, where, skipped, manifest)
                deferred_to = plan.deferred_to
                # Start from an empty scratch namespace, so none of an
                # earlier check of this name is left to read.
                _ = run_operation(dbt_env, DROP_NAMESPACE, {}, where)
                _build(dbt_env, where, skipped, plan)
                if skipped.models and not results(where.target):
                    tables = ", ".join(skipped.tables) or "none"
                    raise RuntimeError(
                        "dbt check ran no models or tests because every enabled "
                        f"toolkit model's raw tables have not loaded yet ({tables})"
                    )
                step = "rules"
                check_compiled(
                    read_json(where.target / "manifest.json"), state=_deferred(plan)
                )
        except (RuntimeError, ValueError) as error:
            nodes = results(where.target)
            problems = error.problems if isinstance(error, ManifestProblems) else ()
            report = Report(
                project.commit,
                namespace,
                nodes,
                config_from_ref,
                step=step,
                problems=problems,
                skipped=skipped,
                deferred_to=deferred_to,
            )
            reason = failure_reason(str(error), nodes)
            raise dg.Failure(reason, metadata=report.metadata()) from None
        nodes = results(where.target)
        relations = built_relations(where.target, nodes) if config_from_ref else ()
        return Report(
            project.commit,
            namespace,
            nodes,
            config_from_ref,
            relations,
            skipped=skipped,
            deferred_to=deferred_to,
        )


@dg.op(
    description="Check and build the draft into its scratch namespace.",
    out=dg.Out(dg.Nothing),
)
def check_dbt_draft(
    context: dg.OpExecutionContext, config: CheckConfig
) -> dg.Output[None]:
    report = check(
        os.environ, config.ref, config.name, config_from_ref=config.config_from_ref
    )
    log_skipped(context.log, report.skipped)
    context.log.info("dbt check passed in %s", report.namespace)
    return dg.Output(None, metadata=report.metadata())


def active_check(instance: dg.DagsterInstance, name: str) -> dg.DagsterRun | None:
    """A check that is queued or running and so still builds into ``name``'s
    scratch namespace, whatever its own name's underscores; None when there
    is none."""
    for run in active_runs(instance, JOB_NAME):
        other = run_setting(run, check_dbt_draft.name, "name")
        if isinstance(other, str) and _scratch_name(other) == _scratch_name(name):
            return run
    return None


job = dg.JobDefinition(
    graph_def=dg.GraphDefinition(name=JOB_NAME, node_defs=[check_dbt_draft]),
    description=(
        "Check a draft of the client's dbt project from a branch or commit of "
        "its repository: parse it, run the toolkit's model checks, and build "
        "it with every test into a scratch namespace named for the draft. "
        "Reports each model's and test's outcome, never a row. Needs the "
        "client repository mounted."
    ),
    executor_def=dg.in_process_executor,
    tags={**startable_tags("check"), **CHECK_LANE, "dagster/max_retries": "0"},
)

defs = dg.Definitions(jobs=[job])
