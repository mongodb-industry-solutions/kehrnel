"""Discoverable environment selection for every public openEHR endpoint."""

from fastapi import Header, Query


def environment_parameters(
    env_id: str = Query(
        default=None,
        description="Environment override. Optional with a single-environment API key or KEHRNEL_DEFAULT_ENV_ID.",
    ),
    x_active_env: str = Header(
        default=None,
        alias="X-Active-Env",
        description="Environment override; takes precedence over env_id. Authorization still applies.",
    ),
):
    # Resolution and authorization remain in the database dependency. Declaring
    # these inputs here makes Swagger's Try it out fields editable on all routes.
    return None
