"""Check a draft of the client's dbt project against the model checks alone.

``dbt_rules`` takes the same settings as ``dbt_check`` and runs its first two
steps: it reads the draft from ``ref``, runs ``dbt parse`` and the toolkit's
model checks, and stops there. It builds nothing and opens no warehouse, so it
queues in a lane of its own and runs beside a load even on a DuckDB target
(ADR 0060). A tool that writes models for a person, such as Dipper, runs it
when it saves a draft, so every broken rule is named in seconds, before a
full check is spent.

It reports as ``dbt_check`` does: a failed run names the step that stopped it
(``parse`` or ``rules``) and, for the rules, every problem with its rule and
node.
"""

import os
from collections.abc import Mapping

import dagster as dg
from analytics_client_config.run_tags import RULES_LANE, startable_tags

from analytics_transformations.defs.dbt_check import CheckConfig, Report, run_check

JOB_NAME = "dbt_rules"


def rules(
    env: Mapping[str, str],
    ref: str,
    name: str,
    *,
    config_from_ref: bool = False,
) -> Report:
    """Parse the draft at ``ref`` and run the model checks; raise
    ``dg.Failure`` with the report when either fails."""
    draft = CheckConfig(ref=ref, name=name, config_from_ref=config_from_ref)
    return run_check(env, draft, build=False)


@dg.op(
    description="Parse the draft and run the toolkit's model checks.",
    out=dg.Out(dg.Nothing),
)
def check_dbt_rules(
    context: dg.OpExecutionContext, config: CheckConfig
) -> dg.Output[None]:
    report = rules(
        os.environ, config.ref, config.name, config_from_ref=config.config_from_ref
    )
    context.log.info("The draft at %s keeps every model check", report.commit)
    return dg.Output(None, metadata=report.metadata())


job = dg.JobDefinition(
    graph_def=dg.GraphDefinition(name=JOB_NAME, node_defs=[check_dbt_rules]),
    description=(
        "Check a draft of the client's dbt project from a branch or commit of "
        "its repository against the toolkit's model checks alone: parse it "
        "and report every broken rule at once, with its node. Builds nothing "
        "and opens no warehouse, so it runs beside a load. Needs the client "
        "repository mounted."
    ),
    executor_def=dg.in_process_executor,
    tags={**startable_tags("check"), **RULES_LANE, "dagster/max_retries": "0"},
)

defs = dg.Definitions(jobs=[job])
