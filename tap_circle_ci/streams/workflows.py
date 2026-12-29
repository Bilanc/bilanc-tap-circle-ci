"""tap-circle-ci workflows stream module."""
from datetime import timedelta
from typing import Dict, List, Tuple

from singer import Transformer, get_logger, metrics, utils, write_record
from singer.utils import strptime_to_utc

from .abstracts import IncrementalStream
from .pipelines import Pipelines

LOGGER = get_logger()

UNFINISHED_STATUSES = {"running", "failing", "on_hold"}
UNFINISHED_FOR = timedelta(days=7)


class Workflows(IncrementalStream):
    """class for workflow stream."""

    stream = "workflows"
    tap_stream_id = "workflows"
    key_properties = ["id"]
    replication_key = "created_at"
    valid_replication_keys = ["created_at"]
    config_start_key = "start_date"
    url_endpoint = "https://circleci.com/api/v2/pipeline/PIPELINE_ID/workflow"
    project = None

    def get_records(self, pipeline_id: str) -> List[Dict]:
        # pylint: disable=W0221
        """performs api querying and pagination of response."""
        params = {}
        extraction_url = self.url_endpoint.replace("PIPELINE_ID", pipeline_id)
        records = []
        while True:
            response = self.client.get(extraction_url, params, {})
            raw_records = response.get("items", [])
            records += raw_records
            next_page_token = response.get("next_page_token")
            if not raw_records or next_page_token is None:
                return records
            params["page-token"] = next_page_token

    def share_workflows(self, workflows: List[Tuple[str, str, str]]) -> None:
        names = {}
        for _, name, pipeline_id in workflows:
            names.setdefault(name, pipeline_id)
        self.client.shared_workflow_ids = {
            **(self.client.shared_workflow_ids or {}),
            self.project: [(workflow_id, pipeline_id) for workflow_id, _, pipeline_id in workflows],
        }
        self.client.shared_workflow_names = {
            **(self.client.shared_workflow_names or {}),
            self.project: list(names.items()),
        }

    def sync(self, state: Dict, schema: Dict, stream_metadata: Dict, transformer: Transformer) -> Dict:
        """Sync implementation for `workflows` stream."""
        # pylint: disable=R0914
        start_date = strptime_to_utc(self.client.config[self.config_start_key])
        unfinished_since = utils.now() - UNFINISHED_FOR
        previously_unfinished = state.get("bookmarks", {}).get(self.tap_stream_id, {}).get(self.project) or []
        pipeline_ids = list(
            dict.fromkeys([*Pipelines(self.client).prefetch_pipeline_ids(self.project), *previously_unfinished])
        )
        workflows, unfinished = [], []
        with metrics.Timer(self.tap_stream_id, None), metrics.Counter(self.tap_stream_id) as counter:
            for index, pipeline_id in enumerate(pipeline_ids, 1):
                LOGGER.info("Syncing workflows for pipeline *****%s (%s/%s)", pipeline_id[-4:], index, len(pipeline_ids))
                for record in self.get_records(pipeline_id):
                    workflows.append((record["id"], record["name"], pipeline_id))
                    created_at = strptime_to_utc(record[self.replication_key])
                    if record.get("status") in UNFINISHED_STATUSES and created_at >= unfinished_since:
                        unfinished.append(pipeline_id)
                    if created_at >= start_date:
                        record["inserted_at"] = utils.now().isoformat()
                        write_record(self.tap_stream_id, transformer.transform(record, schema, stream_metadata))
                        counter.increment()
        self.share_workflows(workflows)
        return self.write_bookmark(state, self.project, list(dict.fromkeys(unfinished)))

    def load_workflows(self, project: str) -> None:
        self.project = project
        if project in (self.client.shared_workflow_ids or {}):
            return
        LOGGER.info("Fetching all workflow records for project %s", project)
        self.share_workflows(
            [
                (record["id"], record["name"], pipeline_id)
                for pipeline_id in Pipelines(self.client).prefetch_pipeline_ids(project)
                for record in self.get_records(pipeline_id)
            ]
        )

    def prefetch_workflow_ids(self, project: str) -> List[Tuple[str, str]]:
        self.load_workflows(project)
        return self.client.shared_workflow_ids[project]

    def prefetch_workflow_names(self, project: str) -> List[Tuple[str, str]]:
        self.load_workflows(project)
        return self.client.shared_workflow_names[project]
