import unittest
from types import SimpleNamespace
from unittest import mock

import tap_circle_ci
import tap_circle_ci.streams.workflow_metrics
from tap_circle_ci import nango

NANGO_CONFIG = {
    "start_date": "2026-01-01T00:00:00Z",
    "nango_secret_key": "secret",
    "nango_connection_id": "conn-1",
}


class FakeResponse:
    def __init__(self, payload, status_code=200):
        self.payload = payload
        self.status_code = status_code
        self.ok = status_code < 400
        self.reason = ""

    def json(self):
        return self.payload


def api_key_connection(api_key="key-1"):
    return FakeResponse({"credentials": {"type": "API_KEY", "apiKey": api_key}})


@mock.patch("tap_circle_ci.nango.requests.get")
class TestNangoApiKey(unittest.TestCase):
    def test_api_key_is_read_from_the_connection(self, mock_get):
        mock_get.return_value = api_key_connection()

        self.assertEqual(nango.nango_api_key(NANGO_CONFIG), "key-1")
        args, kwargs = mock_get.call_args
        self.assertTrue(args[0].endswith("/connection/conn-1"))
        self.assertEqual(kwargs["params"], {"provider_config_key": "circleci"})
        self.assertEqual(kwargs["headers"]["Authorization"], "Bearer secret")

    def test_custom_provider_config_key(self, mock_get):
        mock_get.return_value = api_key_connection()

        nango.nango_api_key({**NANGO_CONFIG, "nango_provider_config_key": "other"})

        self.assertEqual(mock_get.call_args.kwargs["params"]["provider_config_key"], "other")

    def test_connection_id_is_url_encoded(self, mock_get):
        mock_get.return_value = api_key_connection()

        nango.nango_api_key({**NANGO_CONFIG, "nango_connection_id": "a/b"})

        self.assertTrue(mock_get.call_args.args[0].endswith("/connection/a%2Fb"))

    def test_client_error_is_raised_without_retry(self, mock_get):
        mock_get.return_value = FakeResponse(
            {"error": {"code": "unknown_connection", "message": "gone"}}, 404
        )

        with self.assertRaises(nango.NangoError) as raised:
            nango.nango_api_key(NANGO_CONFIG)

        self.assertIn("unknown_connection: gone", str(raised.exception))
        self.assertEqual(mock_get.call_count, 1)

    @mock.patch("backoff._sync.time.sleep")
    def test_server_error_is_retried(self, _sleep, mock_get):
        mock_get.side_effect = [FakeResponse({}, 503), api_key_connection()]

        self.assertEqual(nango.nango_api_key(NANGO_CONFIG), "key-1")
        self.assertEqual(mock_get.call_count, 2)

    def test_connection_without_api_key_raises(self, mock_get):
        mock_get.return_value = FakeResponse({"credentials": {}})

        with self.assertRaises(nango.NangoError):
            nango.nango_api_key(NANGO_CONFIG)


class TestMainUsesNango(unittest.TestCase):
    def run_main(self, config):
        args = SimpleNamespace(
            config=config,
            discover=False,
            properties={"streams": []},
            catalog=None,
            state={},
        )
        with mock.patch("singer.utils.parse_args", return_value=args), \
                mock.patch("tap_circle_ci.do_sync", create=True) as do_sync, \
                mock.patch("tap_circle_ci.sync", create=True) as sync_fn, \
                mock.patch("tap_circle_ci.discover"), \
                mock.patch("tap_circle_ci.nango.requests.get", return_value=api_key_connection("nango-key")):
            tap_circle_ci.main()
        return do_sync, sync_fn

    def test_nango_key_is_used(self):
        config = dict(NANGO_CONFIG)

        self.run_main(config)

        self.assertEqual(config["token"], "nango-key")

    def test_nango_key_replaces_a_stored_key(self):
        config = {**NANGO_CONFIG, "token": "old-key"}

        self.run_main(config)

        self.assertEqual(config["token"], "nango-key")

    def test_config_key_is_used_without_nango(self):
        config = {"start_date": "2026-01-01T00:00:00Z", "token": "own-key"}

        with mock.patch("tap_circle_ci.nango.fetch_nango_connection") as fetch:
            self.run_main(config)

        fetch.assert_not_called()
        self.assertEqual(config["token"], "own-key")



class TestOrgSlugs(unittest.TestCase):
    def test_configured_org_slug_is_used(self):
        from tap_circle_ci.sync import get_org_slugs

        client = mock.Mock()

        self.assertEqual(get_org_slugs(client, {"org_slug": "gh/acme"}), ["gh/acme"])
        client.get.assert_not_called()

    def test_org_slugs_come_from_collaborations_without_config(self):
        from tap_circle_ci.sync import get_org_slugs

        client = mock.Mock()
        client.get.return_value = [{"slug": "gh/acme"}, {"slug": "gh/other"}, {}]

        self.assertEqual(get_org_slugs(client, {}), ["gh/acme", "gh/other"])
        self.assertTrue(client.get.call_args.kwargs["endpoint"].endswith("/me/collaborations"))

    def test_missing_collaborations_gives_no_orgs(self):
        from tap_circle_ci.sync import get_org_slugs

        client = mock.Mock()
        client.get.return_value = {"items": []}

        self.assertEqual(get_org_slugs(client, {}), [])


class TestProjectDiscovery(unittest.TestCase):
    def test_null_project_list_gives_no_projects(self):
        from tap_circle_ci.sync import get_all_projects

        client = mock.Mock()
        client.get.return_value = {"all_projects": None}

        self.assertEqual(get_all_projects(client, "gh/acme"), [])

    def test_failing_organization_is_skipped(self):
        from tap_circle_ci.exceptions import Http403RequestError
        from tap_circle_ci.sync import discover_projects

        client = mock.Mock()
        client.get.side_effect = [
            [{"slug": "gh/personal"}, {"slug": "gh/acme"}],
            Http403RequestError(),
            {"all_projects": ["api", "web"]},
        ]

        self.assertEqual(discover_projects(client, {}), ["gh/acme/api", "gh/acme/web"])

    def test_configured_organization_failure_is_raised(self):
        from tap_circle_ci.exceptions import Http403RequestError
        from tap_circle_ci.sync import discover_projects

        client = mock.Mock()
        client.get.side_effect = Http403RequestError()

        with self.assertRaises(Http403RequestError):
            discover_projects(client, {"org_slug": "gh/acme"})


class TestWorkflowMetricsBookmarks(unittest.TestCase):
    def sync_project(self, state, project):
        from tap_circle_ci.streams.workflow_metrics import WorkflowMetrics

        client = mock.Mock()
        client.config = {"start_date": "2026-01-01T00:00:00Z"}
        stream = WorkflowMetrics(client)
        stream.project = project
        seen = {}

        def get_records(workflow_name, bookmark_date):
            seen[workflow_name] = bookmark_date
            return [], tap_circle_ci.streams.workflow_metrics.strptime_to_utc("2026-03-01T00:00:00Z")

        with mock.patch.object(stream, "get_workflows", return_value=([("build", "p1")], 0)), \
                mock.patch.object(stream, "get_records", side_effect=get_records), \
                mock.patch("tap_circle_ci.streams.workflow_metrics.write_state"):
            state = stream.sync(state, {}, {}, mock.Mock())
        return state, seen["build"]

    def test_bookmarks_are_kept_per_project(self):
        state, _ = self.sync_project({}, "gh/acme/api")
        _, other_project_bookmark = self.sync_project(state, "gh/acme/web")

        bookmarks = state["bookmarks"]["workflow_metrics"]
        self.assertIn("gh/acme/api/build", bookmarks)
        self.assertEqual(other_project_bookmark, "2026-01-01T00:00:00Z")

    def test_legacy_workflow_bookmark_is_used_once(self):
        state = {"bookmarks": {"workflow_metrics": {"build": "2026-02-01T00:00:00Z"}}}

        state, bookmark = self.sync_project(state, "gh/acme/api")

        self.assertEqual(bookmark, "2026-02-01T00:00:00Z")
        self.assertIn("gh/acme/api/build", state["bookmarks"]["workflow_metrics"])


if __name__ == "__main__":
    unittest.main()
