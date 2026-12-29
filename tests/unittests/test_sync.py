import copy
import io
import json
import unittest
from contextlib import redirect_stdout
from datetime import datetime, timedelta, timezone
from unittest import mock

from singer import metadata

from tap_circle_ci.discover import discover
from tap_circle_ci.sync import sync

NOW = datetime.now(timezone.utc)


def ago(**kwargs):
    return (NOW - timedelta(**kwargs)).strftime("%Y-%m-%dT%H:%M:%S.000000Z")


class FakeCircleCi:
    def __init__(self):
        self.projects = {}
        self.metrics = {}
        self.fail_on = None
        self.requested = []

    def add(self, project, pipeline, created_at, status="success", name="build"):
        self.projects.setdefault(project, {})[pipeline] = {
            "id": f"w-{pipeline}",
            "name": name,
            "created_at": created_at,
            "status": status,
        }

    def get(self, url, _params, _headers):
        self.requested.append(url)
        if self.fail_on and self.fail_on in url:
            raise RuntimeError("interrupted")
        path = url.split("/api/v2/")[1].split("?")[0].split("/")
        if path[0] == "project" and path[-1] == "pipeline":
            workflows = self.projects["/".join(path[1:-1])]
            items = [
                {"id": key, "updated_at": workflow["created_at"], "created_at": workflow["created_at"]}
                for key, workflow in workflows.items()
            ]
            return {"items": sorted(items, key=lambda item: item["updated_at"], reverse=True)}
        if path[0] == "pipeline":
            return {
                "items": [
                    copy.deepcopy(workflows[path[1]]) for workflows in self.projects.values() if path[1] in workflows
                ]
            }
        if path[0] == "workflow":
            return {"items": [{"id": f"job-{path[1]}", "status": "success"}]}
        if path[0] == "insights":
            return {"items": copy.deepcopy(self.metrics.get("/".join(path[1:]), []))}
        return {"items": []}


class SyncTests(unittest.TestCase):
    def setUp(self):
        self.api = FakeCircleCi()
        self.catalog = discover()
        for stream in self.catalog.streams:
            stream.metadata = metadata.to_list(
                metadata.write(metadata.to_map(stream.metadata), (), "selected", True)
            )

    def run_sync(self, state=None, fails=False):
        config = {
            "token": "t",
            "start_date": ago(days=60),
            "project_slugs": " ".join(self.api.projects),
        }
        out = io.StringIO()
        with mock.patch("tap_circle_ci.sync.Client.get", side_effect=self.api.get), redirect_stdout(out):
            if fails:
                with self.assertRaises(RuntimeError):
                    sync(config, copy.deepcopy(state or {}), self.catalog)
            else:
                sync(config, copy.deepcopy(state or {}), self.catalog)
        messages = [json.loads(line) for line in out.getvalue().splitlines()]
        states = [m["value"] for m in messages if m["type"] == "STATE"]
        records = {}
        for message in messages:
            if message["type"] == "RECORD":
                records.setdefault(message["stream"], {})[message["record"]["id"]] = message["record"]
        return records, states[-1] if states else state

    def test_state_saved_after_an_interruption_loses_nothing(self):
        for project in ("gh/acme/api", "gh/acme/web"):
            for number in range(3):
                self.api.add(project, f"{project[-3:]}{number}", ago(days=10 * number + 2))
        for fail_on in ("pipeline/web1", "workflow/w-web1", "insights/gh/acme/web"):
            with self.subTest(fail_on=fail_on):
                self.api.fail_on = fail_on
                first, state = self.run_sync(fails=True)
                self.assertEqual(list(state["bookmarks"]["pipelines"]), ["gh/acme/api"])
                self.api.fail_on = None
                second, _ = self.run_sync(state)
                expected = {f"w-{name}{number}" for name in ("api", "web") for number in range(3)}
                self.assertEqual({*first["workflows"], *second["workflows"]}, expected)
                self.assertEqual(
                    {*first["jobs"], *second["jobs"]}, {f"job-{workflow}" for workflow in expected}
                )

    def test_unfinished_workflow_is_read_until_it_finishes(self):
        self.api.add("gh/acme/api", "held", ago(days=5), status="on_hold")
        self.api.add("gh/acme/api", "new", ago(hours=1))
        _, state = self.run_sync()
        self.assertEqual(state["bookmarks"]["workflows"], {"gh/acme/api": ["held"]})

        self.api.projects["gh/acme/api"]["held"]["status"] = "success"
        records, state = self.run_sync(state)
        self.assertEqual(records["workflows"]["w-held"]["status"], "success")
        self.assertIn("job-w-held", records["jobs"])
        self.assertEqual(state["bookmarks"]["workflows"], {"gh/acme/api": []})

        records, _ = self.run_sync(state)
        self.assertNotIn("w-held", records["workflows"])

    def test_workflow_left_on_hold_for_over_a_week_is_dropped(self):
        self.api.add("gh/acme/api", "abandoned", ago(days=8), status="on_hold")
        _, state = self.run_sync()
        self.assertEqual(state["bookmarks"]["workflows"], {"gh/acme/api": []})

    def test_pipelines_of_the_last_day_are_read_again(self):
        self.api.add("gh/acme/api", "old", ago(days=3))
        self.api.add("gh/acme/api", "recent", ago(hours=20))
        self.api.add("gh/acme/api", "latest", ago(hours=1))
        _, state = self.run_sync()
        records, again = self.run_sync(state)
        self.assertEqual(set(records["workflows"]), {"w-recent", "w-latest"})
        self.assertEqual(again, state)

    def test_metrics_of_a_run_that_finished_late(self):
        self.api.add("gh/acme/api", "p1", ago(hours=1))
        path = "gh/acme/api/workflows/build"
        self.api.metrics[path] = [{"id": "m-new", "created_at": ago(hours=1)}]
        _, state = self.run_sync()
        self.api.metrics[path].append({"id": "m-late", "created_at": ago(days=3)})
        records, _ = self.run_sync(state)
        self.assertEqual(set(records["workflow_metrics"]), {"m-new", "m-late"})

    def test_same_workflow_name_in_two_projects_has_metrics_for_both(self):
        for project in ("gh/acme/api", "gh/acme/web"):
            self.api.add(project, project[-3:], ago(hours=1))
            self.api.metrics[f"{project}/workflows/build"] = [
                {"id": f"m-{project[-3:]}", "created_at": ago(hours=1)}
            ]
        records, _ = self.run_sync()
        self.assertEqual(set(records["workflow_metrics"]), {"m-api", "m-web"})

    def test_state_of_the_previous_version(self):
        self.api.add("gh/acme/api", "p1", ago(hours=1))
        state = {
            "currently_syncing": "jobs",
            "bookmarks": {
                "pipelines": {"gh/acme/api": ago(hours=2)},
                "workflows": {"p0": ago(days=2), "currently_syncing": "p0"},
                "jobs": {"currently_syncing": "w-p0"},
            },
        }
        records, state = self.run_sync(state)
        self.assertEqual(set(records["workflows"]), {"w-p1"})
        self.assertEqual(set(records["jobs"]), {"job-w-p1"})
        self.assertNotIn("currently_syncing", json.dumps(state))
        self.assertEqual(state["bookmarks"]["workflows"], {"gh/acme/api": []})


if __name__ == "__main__":
    unittest.main()
