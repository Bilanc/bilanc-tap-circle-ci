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


def resumable_state(state: Dict) -> Dict:
    bookmarks = {
        stream: {key: value for key, value in saved.items() if key != "currently_syncing"}
        for stream, saved in ((state or {}).get("bookmarks") or {}).items()
    }
    bookmarks["workflows"] = {
        project: pipeline_ids
        for project, pipeline_ids in bookmarks.get("workflows", {}).items()
        if isinstance(pipeline_ids, list)
    }
    return {"bookmarks": bookmarks}


def sync(config: dict, state: Dict, catalog: singer.Catalog):
    """performs sync for selected streams."""
    client = Client(config)
    projects = (
        list(filter(None, client.config["project_slugs"].split(" ")))
        if config.get("project_slugs")
        else discover_projects(client, config)
    )
    state = resumable_state(state)
    selected = {stream.tap_stream_id: stream for stream in catalog.get_selected_streams(state)}
    streams = [(STREAMS[name](client), selected[name]) for name in STREAMS if name in selected]
    for stream_obj, stream in streams:
        singer.write_schema(
            stream.tap_stream_id, stream.schema.to_dict(), stream_obj.key_properties, stream.replication_key
        )
    with singer.Transformer() as transformer:
        for project in projects:
            for stream_obj, stream in streams:
                LOGGER.info("Syncing %s for project %s", stream.tap_stream_id, project)
                stream_obj.project = project
                state = stream_obj.sync(
                    state=state,
                    schema=stream.schema.to_dict(),
                    stream_metadata=singer.metadata.to_map(stream.metadata),
                    transformer=transformer,
                )
            singer.write_state(state)
    singer.write_state(state)
