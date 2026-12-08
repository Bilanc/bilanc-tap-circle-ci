"""Unit tests for the releases stream."""
import unittest
from unittest import mock

from singer import Transformer

from tap_circle_ci.client import Client
from tap_circle_ci.discover import discover
from tap_circle_ci.streams.releases import API_ROOT, Releases

ORG_ID = "org-1"
PROJECT_ID = "proj-1"
PROJECT_SLUG = "gh/acme/api"

RESPONSES = {
    f"{API_ROOT}/project/{PROJECT_SLUG}": {"id": PROJECT_ID, "organization_id": ORG_ID},
    f"{API_ROOT}/deploy/environments": [
        {"items": [{"id": "env-prod", "name": "production"}], "next_page_token": "e2"},
        {"items": [{"id": "env-stg", "name": "staging"}], "next_page_token": None},
    ],
    f"{API_ROOT}/deploy/components": [
        {"items": [{"id": "comp-1", "name": "api", "labels": [{"key": "type", "value": "backend"}]}], "next_page_token": None},
    ],
    f"{API_ROOT}/deploy/components/comp-1/versions": [
        {
            "items": [
                {
                    "name": "v1.2.0",
                    "environment_id": "env-prod",
                    "namespace": "default",
                    "is_live": True,
                    "pipeline_id": "pipe-1",
                    "workflow_id": "wf-1",
                    "job_id": "job-1",
                    "job_number": 42,
                    "last_deployed_at": "2026-12-01T10:00:00Z",
                },
                {"name": "v1.1.0", "environment_id": "env-stg", "namespace": None, "is_live": False},
            ],
            "next_page_token": None,
        }
    ],
}


def fake_get(responses):
    calls = []
    pages = {url: list(body) if isinstance(body, list) else body for url, body in responses.items()}

    def get(url, params, headers):
        calls.append((url, dict(params)))
        body = pages.get(url)
        if isinstance(body, list):
            return body.pop(0) if body else {"items": []}
        return body

    return get, calls


class TestReleases(unittest.TestCase):
    def make_stream(self, responses=RESPONSES):
        client = Client({"token": "t"})
        get, calls = fake_get(responses)
        client.get = get
        stream = Releases(client)
        stream.project = PROJECT_SLUG
        return stream, calls

    def test_records_combine_component_version_and_environment(self):
        stream, calls = self.make_stream()

        records = list(stream.get_records())

        self.assertEqual(len(records), 2)
        prod, stg = records
        self.assertEqual(prod["id"], "comp-1:env-prod:default:v1.2.0")
        self.assertEqual(prod["component_name"], "api")
        self.assertEqual(prod["component_labels"], [{"key": "type", "value": "backend"}])
        self.assertEqual(prod["environment_name"], "production")
        self.assertEqual(prod["project_slug"], PROJECT_SLUG)
        self.assertEqual(prod["organization_id"], ORG_ID)
        self.assertEqual(prod["job_number"], 42)
        self.assertEqual(stg["id"], "comp-1:env-stg::v1.1.0")
        self.assertEqual(stg["environment_name"], "staging")

        components_call = next(params for url, params in calls if url.endswith("/deploy/components"))
        self.assertEqual(components_call["org-id"], ORG_ID)
        self.assertEqual(components_call["project-id"], PROJECT_ID)
        env_calls = [params for url, params in calls if url.endswith("/deploy/environments")]
        self.assertEqual(len(env_calls), 2)
        self.assertEqual(env_calls[1]["page-token"], "e2")

    def test_environments_are_fetched_once_per_org(self):
        stream, calls = self.make_stream()
        list(stream.get_records())
        stream.project = PROJECT_SLUG
        list(stream.get_records())

        env_calls = [url for url, _ in calls if url.endswith("/deploy/environments")]
        self.assertEqual(len(env_calls), 2)  # two pages, first sync only

    def test_unresolvable_project_yields_nothing(self):
        stream, calls = self.make_stream({f"{API_ROOT}/project/{PROJECT_SLUG}": {"items": []}})

        self.assertEqual(list(stream.get_records()), [])
        self.assertEqual(len(calls), 1)

    def test_repeated_page_token_stops_pagination(self):
        looping = {"items": [{"id": "env-prod", "name": "production"}], "next_page_token": "same"}
        stream, calls = self.make_stream({**RESPONSES, f"{API_ROOT}/deploy/environments": [looping] * 5})

        list(stream.get_records())

        env_calls = [url for url, _ in calls if url.endswith("/deploy/environments")]
        self.assertEqual(len(env_calls), 2)

    def test_records_match_schema(self):
        stream, _ = self.make_stream()
        catalog = discover()
        entry = catalog.get_stream("releases")
        self.assertIsNotNone(entry)
        schema = entry.schema.to_dict()
        with Transformer() as transformer, mock.patch("tap_circle_ci.streams.abstracts.write_record") as write:
            stream.sync({}, schema, {}, transformer)
        written = [call.args[1] for call in write.call_args_list]
        self.assertEqual(len(written), 2)
        self.assertEqual(written[0]["last_deployed_at"], "2026-12-01T10:00:00.000000Z")
        self.assertIn("inserted_at", written[0])


if __name__ == "__main__":
    unittest.main()
