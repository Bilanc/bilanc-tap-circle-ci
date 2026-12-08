"""tap-circle-ci releases stream module."""
from typing import Dict, Iterator, Optional

from singer import get_logger

from .abstracts import FullTableStream

LOGGER = get_logger()

API_ROOT = "https://circleci.com/api/v2"
PAGE_SIZE = 100


class Releases(FullTableStream):
    """class for `releases` stream.

    CircleCI has no endpoint that lists releases directly. A release is a
    version of a deploy component that was deployed to an environment, so this
    stream walks the project's components and lists the versions of each.
    Versions change in place (e.g. `is_live`), so the stream is full table.
    """

    stream = "releases"
    tap_stream_id = "releases"
    key_properties = ["id"]
    url_endpoint = f"{API_ROOT}/deploy/components"
    project = None

    def _paginate(self, url: str, params: Dict) -> Iterator[Dict]:
        params = dict(params)
        seen_tokens = set()
        while True:
            response = self.client.get(url, params, {}) or {}
            yield from response.get("items") or []
            next_page_token = response.get("next_page_token")
            if not next_page_token or next_page_token in seen_tokens:
                break
            seen_tokens.add(next_page_token)
            params["page-token"] = next_page_token

    def _get_project(self) -> Optional[Dict]:
        project = self.client.get(f"{API_ROOT}/project/{self.project}", {}, {})
        if not project or not project.get("id") or not project.get("organization_id"):
            LOGGER.warning("Unable to resolve CircleCI project %s; skipping releases", self.project)
            return None
        return project

    def _get_environment_names(self, org_id: str) -> Dict[str, str]:
        cache = getattr(self.client, "shared_environment_names", None)
        if cache is None:
            cache = {}
            self.client.shared_environment_names = cache
        if org_id not in cache:
            cache[org_id] = {
                environment["id"]: environment.get("name")
                for environment in self._paginate(
                    f"{API_ROOT}/deploy/environments", {"org-id": org_id, "page-size": PAGE_SIZE}
                )
                if environment.get("id")
            }
        return cache[org_id]

    def get_records(self) -> Iterator[Dict]:
        project = self._get_project()
        if project is None:
            return
        org_id, project_id = project["organization_id"], project["id"]
        environment_names = self._get_environment_names(org_id)
        components = self._paginate(
            self.url_endpoint, {"org-id": org_id, "project-id": project_id, "page-size": PAGE_SIZE}
        )
        for component in components:
            component_id = component.get("id")
            if not component_id:
                continue
            versions = self._paginate(f"{API_ROOT}/deploy/components/{component_id}/versions", {})
            for version in versions:
                environment_id = version.get("environment_id")
                yield {
                    **version,
                    "id": ":".join(
                        [component_id, environment_id or "", version.get("namespace") or "", version.get("name") or ""]
                    ),
                    "component_id": component_id,
                    "component_name": component.get("name"),
                    "component_labels": component.get("labels"),
                    "environment_name": environment_names.get(environment_id),
                    "project_id": project_id,
                    "project_slug": self.project,
                    "organization_id": org_id,
                }
