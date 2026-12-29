"""tap-circle-ci product-reviews stream module."""
from typing import Dict, List

from singer import (
    Transformer,
    get_logger,
    metrics,
    utils,
    write_record,
)

from .abstracts import FullTableStream
from .workflows import Workflows

LOGGER = get_logger()


class Jobs(FullTableStream):
    """class for jobs stream."""

    stream = "jobs"
    tap_stream_id = "jobs"
    key_properties = ["id","_workflow_id"]
    url_endpoint = "https://circleci.com/api/v2/workflow/WORKFLOW_ID/job"
    project = None

    def get_records(self, workflow_id: str) -> List:
        # pylint: disable=W0221
        """performs api querying and pagination of response."""
        params = {}
        extraction_url = self.url_endpoint.replace("WORKFLOW_ID", workflow_id)
        while True:
            response = self.client.get(extraction_url, params, {})
            raw_records = response.get("items", [])
            next_page_token = response.get("next_page_token", None)
            if not raw_records:
                break
            if next_page_token is None:
                break
            params["page-token"] = next_page_token

        return raw_records

    def sync(self, state: Dict, schema: Dict, stream_metadata: Dict, transformer: Transformer) -> Dict:
        """Sync implementation for `jobs` stream."""
        # pylint: disable=R0914
        with metrics.Timer(self.tap_stream_id, None):
            workflows = Workflows(self.client).prefetch_workflows(self.project)
            with metrics.Counter(self.tap_stream_id) as counter:
                for index, (workflow_id, (_, pipeline_id, _)) in enumerate(workflows.items(), 1):
                    LOGGER.info("Syncing jobs for workflow *****%s (%s/%s)", workflow_id[-4:], index, len(workflows))
                    for rec in self.get_records(workflow_id):
                        rec["_workflow_id"], rec["_pipeline_id"] = workflow_id, pipeline_id
                        rec['inserted_at'] = utils.now().isoformat()
                        write_record(self.tap_stream_id, transformer.transform(rec, schema, stream_metadata))
                        counter.increment()
        return state
