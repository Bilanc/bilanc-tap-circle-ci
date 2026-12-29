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
        if path[0] == "workflow" and path[-1] != "job":
            return {"id": path[1], "pipeline_id": f"pipeline-of-{path[1]}"}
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

    def metric(self, project, pipeline):
        workflow = self.api.projects[project][pipeline]
        runs = self.api.metrics.setdefault(f"{project}/workflows/{workflow['name']}", [])
        runs.append({"id": workflow["id"], "created_at": workflow["created_at"]})
        runs.sort(key=lambda run: run["created_at"], reverse=True)

    def test_late_metric_is_read_after_its_workflow_left_the_other_streams(self):
        self.api.add("gh/acme/api", "p1", ago(days=3), status="running", name="deploy")
        self.api.add("gh/acme/api", "p2", ago(hours=1))
        _, state = self.run_sync()
        self.api.projects["gh/acme/api"]["p1"]["status"] = "success"
        _, state = self.run_sync(state)
        self.assertEqual(state["bookmarks"]["workflows"], {"gh/acme/api": []})

        self.metric("gh/acme/api", "p1")
        records, state = self.run_sync(state)
        self.assertNotIn("w-p1", records["workflows"])
        self.assertEqual(records["workflow_metrics"]["w-p1"]["_pipeline_id"], "p1")
        self.assertNotIn("w-p1", state["bookmarks"]["awaiting_metrics"]["gh/acme/api"])

    def test_metrics_keep_the_pipeline_of_their_own_workflow(self):
        self.api.add("gh/acme/api", "p1", ago(days=5))
        self.metric("gh/acme/api", "p1")
        self.api.add("gh/acme/api", "p2", ago(days=2))
        first, state = self.run_sync()
        self.assertEqual(first["workflow_metrics"]["w-p1"]["_pipeline_id"], "p1")

        self.api.add("gh/acme/api", "p3", ago(hours=1))
        self.metric("gh/acme/api", "p2")
        self.metric("gh/acme/api", "p3")
        second, _ = self.run_sync(state)
        self.assertEqual(
            {key: record["_pipeline_id"] for key, record in second["workflow_metrics"].items()},
            {"w-p2": "p2", "w-p3": "p3"},
        )

    def test_metric_of_an_unknown_workflow_looks_up_its_pipeline(self):
        self.api.add("gh/acme/api", "p1", ago(hours=2))
        self.api.metrics["gh/acme/api/workflows/build"] = [{"id": "w-rerun", "created_at": ago(hours=1)}]
        records, _ = self.run_sync()
        self.assertEqual(records["workflow_metrics"]["w-rerun"]["_pipeline_id"], "pipeline-of-w-rerun")

    def test_old_metrics_are_not_replayed_without_the_pipelines_stream(self):
        self.catalog.streams = [s for s in self.catalog.streams if s.tap_stream_id == "workflow_metrics"]
        for pipeline, created_at in (("old", ago(days=20)), ("new", ago(hours=1))):
            self.api.add("gh/acme/api", pipeline, created_at)
            self.metric("gh/acme/api", pipeline)
        first, state = self.run_sync()
        second, _ = self.run_sync(state)
        self.assertEqual(set(first["workflow_metrics"]), {"w-old", "w-new"})
        self.assertEqual(set(second["workflow_metrics"]), {"w-new"})

    def test_workflow_without_metrics_is_awaited_for_a_week(self):
        self.api.add("gh/acme/api", "recent", ago(days=6))
        self.api.add("gh/acme/api", "old", ago(days=8))
        _, state = self.run_sync()
        self.assertEqual(list(state["bookmarks"]["awaiting_metrics"]["gh/acme/api"]), ["w-recent"])

    def test_first_sync_after_the_upgrade_finds_unfinished_workflows(self):
        self.api.add("gh/acme/api", "held", ago(days=3), status="on_hold")
        self.api.add("gh/acme/api", "latest", ago(hours=1))
        old_state = {
            "bookmarks": {
                "pipelines": {"gh/acme/api": ago(hours=1)},
                "workflows": {"held": ago(days=3), "latest": ago(hours=1)},
            }
        }
        _, state = self.run_sync(old_state)
        self.assertEqual(state["bookmarks"]["workflows"], {"gh/acme/api": ["held"]})
        self.api.projects["gh/acme/api"]["held"]["status"] = "success"
        records, _ = self.run_sync(state)
        self.assertEqual(records["workflows"]["w-held"]["status"], "success")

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
