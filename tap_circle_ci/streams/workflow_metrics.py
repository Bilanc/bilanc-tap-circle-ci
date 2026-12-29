"""tap-circle-ci product-reviews stream module."""

from datetime import datetime
from typing import Dict, List, Optional, Tuple

from singer import (
    Transformer,
    clear_bookmark,
    get_bookmark,
    get_logger,
    metrics,
    utils,
    write_bookmark,
    write_record,
)

from .abstracts import IncrementalStream
from .pipelines import UNFINISHED_FOR
from .workflows import Workflows
from singer.utils import strftime, strptime_to_utc

LOGGER = get_logger()

AWAITING_METRICS = "awaiting_metrics"


class WorkflowMetrics(IncrementalStream):
    """class for jobs stream."""

    stream = "workflow_metrics"
    tap_stream_id = "workflow_metrics"
    key_properties = ["id"]
    url_endpoint = "https://circleci.com/api/v2/insights/PROJECT/workflows/WORKFLOW_NAME?all-branches=true"
    project = None
    replication_key = "created_at"
    valid_replication_keys = ["created_at"]
    config_start_key = "start_date"
    workflow_endpoint = "https://circleci.com/api/v2/workflow/WORKFLOW_ID"

    def get_records(
        self, workflow_name: str, bookmark_date: str, oldest_workflow: Optional[datetime] = None
    ) -> Tuple[List, datetime]:
        # pylint: disable=W0221
        """performs api querying and pagination of response."""
        params = {}
        extraction_url = self.url_endpoint.replace("WORKFLOW_NAME", workflow_name).replace("PROJECT", self.project)
        config_start = self.client.config.get(self.config_start_key, False)
        current_max = max(strptime_to_utc(bookmark_date or config_start), strptime_to_utc(config_start))
        earliest = max(utils.now() - UNFINISHED_FOR, strptime_to_utc(config_start))
        read_from = min(current_max, max(oldest_workflow or current_max, earliest))
        records = []
        while True:
            response = self.client.get(extraction_url, params, {})
            raw_records = response.get("items", [])
            next_page_token = response.get("next_page_token", None)
            if not raw_records:
                break
            for record in raw_records:
                record_timestamp = strptime_to_utc(record[self.replication_key])
                if record_timestamp >= read_from:
                    current_max = max(current_max, record_timestamp)
                    records.append(record)
                else:
                    next_page_token = None
                    break
            if next_page_token is None:
                break
            params["page-token"] = next_page_token

        return records, current_max

    def get_pipeline_id(self, workflow_id: str) -> Optional[str]:
        return self.client.get(self.workflow_endpoint.replace("WORKFLOW_ID", workflow_id), {}, {}).get("pipeline_id")

    def sync(self, state: Dict, schema: Dict, stream_metadata: Dict, transformer: Transformer) -> Dict:
        """Sync implementation for `workflow_metrics` stream."""
        # pylint: disable=R0914
        awaiting = state.get("bookmarks", {}).get(AWAITING_METRICS, {}).get(self.project) or {}
        workflows = {**awaiting, **Workflows(self.client).prefetch_workflows(self.project)}
        oldest_by_name = {}
        for name, _, created_at in workflows.values():
            created_at = strptime_to_utc(created_at)
            oldest_by_name[name] = min(oldest_by_name.get(name, created_at), created_at)

        received = set()
        with metrics.Timer(self.tap_stream_id, None), metrics.Counter(self.tap_stream_id) as counter:
            for index, (workflow_name, oldest_workflow) in enumerate(oldest_by_name.items(), 1):
                LOGGER.info("Syncing metrics for workflow %s (%s/%s)", workflow_name, index, len(oldest_by_name))
                bookmark_key = f"{self.project}/{workflow_name}"
                bookmark_date = get_bookmark(state, self.tap_stream_id, bookmark_key)
                if not bookmark_date:
                    bookmark_date = self.get_bookmark(state, workflow_name)
                    if bookmark_date:
                        state = clear_bookmark(state, self.tap_stream_id, workflow_name)
                records, max_bookmark = self.get_records(workflow_name, bookmark_date, oldest_workflow)
                for rec in records:
                    if rec["id"] in workflows:
                        pipeline_id = workflows[rec["id"]][1]
                    elif strptime_to_utc(rec[self.replication_key]) > strptime_to_utc(bookmark_date):
                        pipeline_id = self.get_pipeline_id(rec["id"])
                    else:
                        continue
                    received.add(rec["id"])
                    rec["_workflow_name"], rec["_pipeline_id"] = workflow_name, pipeline_id
                    rec["inserted_at"] = utils.now().isoformat()
                    write_record(self.tap_stream_id, transformer.transform(rec, schema, stream_metadata))
                    counter.increment()
                state = self.write_bookmark(state, bookmark_key, strftime(max_bookmark))

        awaited_since = utils.now() - UNFINISHED_FOR
        still_awaiting = {
            workflow_id: list(workflow)
            for workflow_id, workflow in workflows.items()
            if workflow_id not in received and strptime_to_utc(workflow[2]) >= awaited_since
        }
        return write_bookmark(state, AWAITING_METRICS, self.project, still_awaiting)
