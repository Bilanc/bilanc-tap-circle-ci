"""tap-circle-ci sync."""

from typing import Dict

import singer

from tap_circle_ci.client import Client
from tap_circle_ci.exceptions import ClientError, Http403RequestError
from tap_circle_ci.streams import STREAMS

LOGGER = singer.get_logger()


def get_all_projects(client: Client, org_slug: str) -> list:
    """Fetches all projects available in the CircleCI account."""
    if not org_slug:
        return []
    params = {}
    response = client.get(
        endpoint=f"https://circleci.com/api/v2/insights/{org_slug}/summary",
        params=params,
        headers={},
    )
    projects = (response or {}).get("all_projects") or []
    return [f"{org_slug}/{project}" for project in projects]


def get_org_slugs(client: Client, config: dict) -> list:
    if config.get("org_slug"):
        return [config["org_slug"]]
    response = client.get(
        endpoint="https://circleci.com/api/v2/me/collaborations",
        params={},
        headers={},
    )
    if not isinstance(response, list):
        return []
    return [org["slug"] for org in response if org.get("slug")]


def discover_projects(client: Client, config: dict) -> list:
    if config.get("org_slug"):
        return get_all_projects(client, config["org_slug"])
    projects = []
    for org_slug in get_org_slugs(client, config):
        try:
            projects += get_all_projects(client, org_slug)
        except Http403RequestError as error:
            LOGGER.warning("Skipping CircleCI organization %s: %s", org_slug, error)
    return projects


def sync(config: dict, state: Dict, catalog: singer.Catalog):
    """performs sync for selected streams."""
    client = Client(config)
    projects = (
        list(filter(None, client.config["project_slugs"].split(" ")))
        if config.get("project_slugs")
        else discover_projects(client, config)
    )
    with singer.Transformer() as transformer:
        for stream in catalog.get_selected_streams(state):
            tap_stream_id = stream.tap_stream_id
            stream_schema = stream.schema.to_dict()
            stream_metadata = singer.metadata.to_map(stream.metadata)
            stream_obj = STREAMS[tap_stream_id](client)
            LOGGER.info("Starting sync for stream: %s", tap_stream_id)
            state = singer.set_currently_syncing(state, tap_stream_id)
            singer.write_state(state)
            singer.write_schema(tap_stream_id, stream_schema, stream_obj.key_properties, stream.replication_key)
            for project in projects:
                stream_obj.project = project
                LOGGER.info("Starting sync for project: %s", project)
                state = stream_obj.sync(
                    state=state, schema=stream_schema, stream_metadata=stream_metadata, transformer=transformer
                )
            singer.write_state(state)

    state = singer.set_currently_syncing(state, None)
    singer.write_state(state)
