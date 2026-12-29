"""tap-circle-ci product-reviews stream module."""

from typing import Dict, List

from singer import (
    Transformer,
    clear_bookmark,
    get_bookmark,
    get_logger,
    metrics,
    utils,
    write_record,
)

from .abstracts import IncrementalStream
from .workflows import UNFINISHED_FOR, Workflows
from singer.utils import strftime, strptime_to_utc

LOGGER = get_logger()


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
    overlap = UNFINISHED_FOR

    def get_records(self, workflow_name: str, bookmark_date: str) -> List:
        # pylint: disable=W0221
        """performs api querying and pagination of response."""
        params = {}
        extraction_url = self.url_endpoint.replace("WORKFLOW_NAME", workflow_name).replace("PROJECT", self.project)
        config_start = self.client.config.get(self.config_start_key, False)
        current_max = max(strptime_to_utc(bookmark_date or config_start), strptime_to_utc(config_start))
        read_from = self.read_from(current_max)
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

    def sync(self, state: Dict, schema: Dict, stream_metadata: Dict, transformer: Transformer) -> Dict:
        """Sync implementation for `jobs` stream."""
        # pylint: disable=R0914
        with metrics.Timer(self.tap_stream_id, None):
            workflows = Workflows(self.client).prefetch_workflow_names(self.project)
            with metrics.Counter(self.tap_stream_id) as counter:
                for index, (workflow_name, pipeline_id) in enumerate(workflows, 1):
                    LOGGER.info("Syncing metrics for workflow %s (%s/%s)", workflow_name, index, len(workflows))
                    bookmark_key = f"{self.project}/{workflow_name}"
                    bookmark_date = get_bookmark(
                        state, self.tap_stream_id, bookmark_key
                    )
                    if not bookmark_date:
                        bookmark_date = self.get_bookmark(state, workflow_name)
                        if bookmark_date:
                            state = clear_bookmark(state, self.tap_stream_id, workflow_name)
                    records, max_bookmark = self.get_records(workflow_name, bookmark_date)
                    for rec in records:
                        rec["_workflow_name"], rec["_pipeline_id"] = workflow_name, pipeline_id
                        rec["inserted_at"] = utils.now().isoformat()
                        write_record(self.tap_stream_id, transformer.transform(rec, schema, stream_metadata))
                        counter.increment()
                    state = self.write_bookmark(state, bookmark_key, strftime(max_bookmark))
        return state
