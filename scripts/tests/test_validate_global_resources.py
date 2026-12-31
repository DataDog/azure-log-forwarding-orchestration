# Unless explicitly stated otherwise all files in this repository are licensed under the Apache-2 License.
# Copyright 2026 Datadog, Inc.

import ast
import contextlib
import copy
import hashlib
import io
import json
import os
import re
import signal
import subprocess
import tempfile
import unittest
import urllib.error
import urllib.parse
import zipfile
from datetime import datetime, timedelta
from email.message import Message
from pathlib import Path
from typing import Any
from unittest.mock import Mock, patch

from scripts import validate_global_resources as validation


class FakeAzure:
    """Model observable Azure state, including mutations committed before timeout."""

    def __init__(self, config):
        self.config = config
        self.resources = {}
        self.calls = []
        self.cloud = config["cloud"]
        self.tenant = config["tenant_id"]
        self.operator = config["operator"]
        self.error: str | None = None
        self.timeout_create = False
        self.activity = []

    def __call__(self, args):
        self.calls.append(args)
        if args[:2] == ["cloud", "show"]:
            return {
                "name": self.cloud,
                "endpoints": {
                    "resourceManager": "https://management.azure.com/",
                    "appServiceResourceId": "https://appservice.azure.com",
                },
                "suffixes": {"storageEndpoint": "core.windows.net"},
            }
        if args[:2] == ["account", "show"]:
            return {
                "id": args[args.index("--subscription") + 1],
                "tenantId": self.tenant,
                "user": self.operator,
                "state": "Enabled",
            }
        if args[:2] == ["monitor", "activity-log"]:
            return self.activity
        if args[:2] == ["group", "create"]:
            sub, name = (
                args[args.index("--subscription") + 1],
                args[args.index("--name") + 1],
            )
            target = validation.Lab.rg(sub, name)
            self.resources[target] = {
                "id": target,
                "tags": {"lfo_validation_run": args[args.index("--tags") + 1].split("=")[1]},
            }
            if self.timeout_create:
                raise validation.CLIError("timeout")
            return self.resources[target]
        if args[:2] == ["group", "show"]:
            if self.error:
                raise validation.CLIError(self.error)
            target = validation.Lab.rg(args[args.index("--subscription") + 1], args[args.index("--name") + 1])
            if target not in self.resources:
                raise validation.CLIError("not-found")
            return self.resources[target]
        if args[:2] == ["group", "delete"]:
            target = validation.Lab.rg(args[args.index("--subscription") + 1], args[args.index("--name") + 1])
            self.resources.pop(target, None)
            return None
        if args[:2] == ["resource", "show"]:
            target = args[args.index("--ids") + 1]
            if target not in self.resources:
                raise validation.CLIError("not-found")
            return self.resources[target]
        raise AssertionError(f"Unexpected fake Azure command: {args}")


def example_config():
    config = json.loads((Path(__file__).parents[1] / "global_resource_fixtures/sandbox.example.json").read_text())
    config["extensions"]["cdn"] = "1.0.0b4"
    return config


class TestLab(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.root = Path(self.tmp.name)
        self.config = example_config()
        self.azure = FakeAzure(self.config)
        self.lab = validation.Lab(self.root, self.config, self.azure)

    def bootstrap_identity_fixture(self, transient_required=False, denied=False):
        self.lab.config["mode"] = "caj"
        group = self.lab.rg(self.lab.sub_b, self.config["control_plane_group"])
        cid = "abcdef123456"
        names = ("resources-task-", "scaling-task-", "diag-settings-task-", "deployer-task-")
        jobs = [
            {
                "id": group + "/providers/Microsoft.App/jobs/" + name + cid,
                "name": name + cid,
                "type": "Microsoft.App/jobs",
                "identity": {"type": "SystemAssigned"},
            }
            for name in names
        ]
        identity = {
            "id": group + "/providers/Microsoft.ManagedIdentity/userAssignedIdentities/initialRunIdentity" + cid,
            "name": "initialRunIdentity" + cid,
            "type": "Microsoft.ManagedIdentity/userAssignedIdentities",
        }
        cache = {
            "id": group + "/providers/Microsoft.Storage/storageAccounts/lfostorage" + cid,
            "name": "lfostorage" + cid,
            "type": "Microsoft.Storage/storageAccounts",
        }
        temporary = [
            {
                "id": group + "/providers/" + kind + "/" + name,
                "name": name,
                "type": kind,
                "identity": {"type": "UserAssigned", "userAssignedIdentities": {identity["id"]: {}}},
            }
            for kind, name in (
                ("Microsoft.ContainerInstance/containerGroups", "azscripts-worker"),
                ("Microsoft.Resources/deploymentScripts", "initialRun"),
            )
        ]
        rows = [*jobs, identity, cache, *temporary]
        reads = []
        missing_once = transient_required

        def azure(args):
            nonlocal missing_once
            if args[:2] == ["resource", "list"]:
                return copy.deepcopy(rows)
            if args[:2] == ["resource", "show"]:
                target = args[args.index("--ids") + 1]
                reads.append(target)
                if target in {row["id"] for row in temporary}:
                    raise validation.CLIError("not-found")
                if target == jobs[1]["id"] and denied:
                    raise validation.CLIError("forbidden")
                if target == jobs[0]["id"] and missing_once:
                    missing_once = False
                    raise validation.CLIError("not-found")
                return {"id": target, "identity": {"principalId": "principal-" + target.rsplit("/", 1)[1]}}
            self.fail(str(args))

        def wait(probe, seconds):
            self.assertEqual(seconds, self.lab.config["deadlines"]["command"])
            for _ in range(3):
                if probe():
                    return
            self.fail("Required runtime identity did not become observable")

        self.lab.az = azure
        self.lab.wait = wait
        return jobs, identity, temporary, reads

    def test_bootstrap_discovery_uses_stable_runtime_identities_after_script_workers_disappear(self):
        jobs, identity, temporary, reads = self.bootstrap_identity_fixture()
        self.lab.discover_tasks()
        self.assertEqual(set(self.lab.state["runtime_principals"]), {row["id"] for row in [*jobs, identity]})
        self.assertFalse({row["id"] for row in temporary}.intersection(reads))
        self.assertEqual(set(self.lab.state["tasks"]), {*validation.TASKS, "deployer_task"})
        self.assertEqual(self.lab.state["control_plane_id"], "abcdef123456")
        self.assertEqual(self.lab.state["cache_account"], "lfostorageabcdef123456")

    def test_bootstrap_discovery_retries_a_required_identity_without_omitting_it(self):
        jobs, _, _, reads = self.bootstrap_identity_fixture(transient_required=True)
        self.lab.discover_tasks()
        self.assertEqual(reads.count(jobs[0]["id"]), 2)
        self.assertIn(jobs[0]["id"], self.lab.state["runtime_principals"])

    def test_bootstrap_discovery_keeps_authorization_errors_and_prior_inventory(self):
        self.bootstrap_identity_fixture(denied=True)
        prior = {"/previous/identity": "previous-principal"}
        self.lab.state["runtime_principals"] = copy.deepcopy(prior)
        with self.assertRaisesRegex(validation.CLIError, "forbidden"):
            self.lab.discover_tasks()
        self.assertEqual(self.lab.state["runtime_principals"], prior)
        self.assertNotIn("tasks", self.lab.state)

    def test_bootstrap_discovery_waits_for_each_required_resource_to_appear(self):
        for missing_index in range(5):
            with self.subTest(missing_index=missing_index):
                jobs, identity, _, _ = self.bootstrap_identity_fixture()
                missing_id = [*jobs, identity][missing_index]["id"]
                azure = self.lab.az
                lists = []

                def eventually_listed(args, azure=azure, lists=lists, missing_id=missing_id):
                    result = azure(args)
                    if args[:2] == ["resource", "list"]:
                        lists.append(True)
                        if len(lists) == 1:
                            return [row for row in result if row["id"] != missing_id]
                    return result

                self.lab.az = eventually_listed
                self.lab.discover_tasks()
                self.assertEqual(len(lists), 2)
                self.assertIn(missing_id, self.lab.state["runtime_principals"])

    def test_bootstrap_discovery_retains_prior_inventory_when_readiness_expires(self):
        jobs, _, _, reads = self.bootstrap_identity_fixture()
        azure = self.lab.az
        prior = {"/previous/identity": "previous-principal"}
        self.lab.state["runtime_principals"] = copy.deepcopy(prior)

        def unavailable(args):
            if args[:2] == ["resource", "show"] and args[-1] == jobs[0]["id"]:
                reads.append(jobs[0]["id"])
                raise validation.CLIError("not-found")
            return azure(args)

        def expired(probe, seconds):
            self.assertEqual(seconds, self.lab.config["deadlines"]["command"])
            for _ in range(3):
                self.assertFalse(probe())
            raise validation.ValidationError("Observation deadline expired")

        self.lab.az = unavailable
        self.lab.wait = expired
        with self.assertRaisesRegex(validation.ValidationError, "deadline expired"):
            self.lab.discover_tasks()
        self.assertEqual(len(reads), 3)
        self.assertEqual(self.lab.state["runtime_principals"], prior)
        self.assertNotIn("tasks", self.lab.state)

    def test_bootstrap_discovery_rejects_ambiguous_task_inventory(self):
        jobs, _, _, reads = self.bootstrap_identity_fixture()
        azure = self.lab.az

        def ambiguous(args):
            result = azure(args)
            if args[:2] == ["resource", "list"]:
                result.append(copy.deepcopy(jobs[0]))
            return result

        self.lab.az = ambiguous
        with self.assertRaisesRegex(validation.ValidationError, "Expected one installed resources_task"):
            self.lab.discover_tasks()
        self.assertEqual(reads, [])
        self.assertNotIn("tasks", self.lab.state)

    def test_origin_deployment_uses_package_completion_and_fixture_health(self):
        class HealthObserved(Exception):
            pass

        self.lab.config["mode"] = "caj"
        groups = [
            self.lab.rg(sub, group)
            for sub, group in zip((self.lab.sub_a, self.lab.sub_b), self.lab.config["fixture_groups"], strict=True)
        ]
        name = "lfoval" + self.lab.run_id
        app = groups[0] + "/providers/Microsoft.Web/sites/" + name
        for healthy in (True, False):
            with self.subTest(healthy=healthy):
                self.lab.create_group = Mock(side_effect=groups)
                self.lab.create = Mock(side_effect=[{}, {"defaultHostName": "fixture.azurewebsites.net"}])
                self.lab.tag = Mock()
                self.lab.mutate = Mock()
                self.lab.http = Mock(return_value=healthy)

                def observe_health(predicate, deadline):
                    if not predicate():
                        raise validation.ValidationError("Fixture health not ready")
                    raise HealthObserved

                self.lab.wait = Mock(side_effect=observe_health)
                with self.assertRaises(HealthObserved if healthy else validation.ValidationError):
                    self.lab.fixtures()
                deployment = next(call for call in self.lab.mutate.call_args_list if call.args[0] == "deploy origin")
                self.assertEqual(deployment.args[1], app)
                argv = deployment.args[2]
                self.assertEqual(argv[argv.index("--track-status") + 1], "false")
                self.assertEqual(argv[argv.index("--src-path") + 1], str(self.root / "origin.zip"))
                with zipfile.ZipFile(self.root / "origin.zip") as archive:
                    self.assertEqual(
                        archive.read("server.js"),
                        (Path(validation.__file__).parent / "global_resource_fixtures/server.js").read_bytes(),
                    )
                self.lab.http.assert_called_once_with("fixture.azurewebsites.net", "/health")
                self.assertEqual(self.lab.create.call_count, 2)

    def qa_fixture(self):
        self.lab.context = Mock()
        phase = self.lab.config["candidate"]
        script = self.root / "initial_run.sh"
        script.write_text("#!/bin/sh\nexit 0\n")
        phase["initial_run"] = {"path": str(script), "sha256": validation.file_digest(script)}
        phase["zips"] = {}
        prefix = "global-resource-support/" + phase["revision"][:12] + "-candidate"
        payloads = {prefix + "/initial_run.sh": script.read_bytes()}
        for task in validation.TASKS:
            path = self.root / (task + ".zip")
            with zipfile.ZipFile(path, "w") as archive:
                archive.writestr(task + "/task.py", "VERSION = 'sealed-test-version'\n")
            phase["zips"][task] = {"path": str(path), "sha256": validation.file_digest(path)}
            payloads[prefix + "/" + task + ".zip"] = path.read_bytes()
            repository = prefix + "/" + task.removesuffix("_task").replace("_", "-") + "-task"
            phase["images"][task] = "lfoqa.azurecr.io/" + repository + "@sha256:" + "a" * 64
        mode = {"failure": None, "etag": "qa-etag"}
        calls = []

        def az(args):
            calls.append(args)
            if args[:3] == ["storage", "account", "show"]:
                return {
                    "id": args[args.index("--ids") + 1] if mode["failure"] != "account" else "/foreign/account",
                    "primaryEndpoints": {"blob": "https://lfoqa.blob.core.windows.net/"},
                }
            if args[:4] == ["storage", "account", "keys", "list"]:
                return [{"value": "QA_KEY_CANARY"}]
            if args[:3] == ["storage", "blob", "show"]:
                if mode["failure"] in {"forbidden", "not-found"}:
                    raise validation.CLIError(mode["failure"])
                return {"properties": {"etag": mode["etag"]}}
            if args[:3] == ["storage", "blob", "download"]:
                self.assertEqual(os.environ.get("AZURE_STORAGE_KEY"), "QA_KEY_CANARY")
                self.assertEqual(args[args.index("--if-match") + 1], mode["etag"])
                path = Path(args[args.index("--file") + 1])
                self.assertEqual(path.stat().st_mode & 0o777, 0o600)
                if mode["failure"] == "changed-etag":
                    raise validation.CLIError("command-error")
                if mode["failure"] == "local-drift":
                    Path(phase["initial_run"]["path"]).write_bytes(b"changed bytes")
                path.write_bytes(
                    b"changed bytes"
                    if mode["failure"] in {"bytes", "local-drift"}
                    else payloads[args[args.index("--name") + 1]]
                )
                return {}
            if args[:2] == ["acr", "show"]:
                return {
                    "id": self.lab.rg(self.lab.sub_b, "lfo-qa")
                    + "/providers/Microsoft.ContainerRegistry/registries/lfoqa",
                    "loginServer": "lfoqa.azurecr.io",
                }
            if args[:3] == ["acr", "repository", "show"]:
                return {"digest": "sha256:" + ("b" if mode["failure"] == "image" else "a") * 64}
            self.fail(str(args))

        self.lab.az = az
        return phase, payloads, mode, calls

    def test_qa_downloads_bind_etags_bytes_and_runtime_image_digests_without_publishing(self):
        phase, payloads, mode, calls = self.qa_fixture()
        self.lab.config["recovery"] = copy.deepcopy(phase)
        recovery = self.lab.config["recovery"]
        recovery["images"] = {
            task: image.replace("-candidate/", "-recovery/") for task, image in recovery["images"].items()
        }
        payloads.update({name.replace("-candidate/", "-recovery/"): value for name, value in list(payloads.items())})
        previous = dict(os.environ)
        self.lab.qa()
        self.assertEqual(dict(os.environ), previous)
        for name in ("candidate", "recovery"):
            proof = self.lab.state["evidence"]["qa-" + name]
            self.assertTrue(proof["complete"])
            self.assertEqual(len(proof["blobs"]), 4)
            self.assertEqual(len(proof["images"]), 3)
            self.assertTrue(all(blob["etag"] == mode["etag"] for blob in proof["blobs"]))
            self.assertTrue(all("@sha256:" in image["image"] for image in proof["images"]))
        self.assertEqual(len([args for args in calls if args[:3] == ["storage", "blob", "download"]]), 8)
        self.assertFalse(list(self.root.glob(".parameters-qa-*")))
        self.assertEqual(self.lab.state.get("operations", []), [])
        self.assertNotIn("QA_KEY_CANARY", self.lab.path.read_text())
        self.assertNotIn("QA_KEY_CANARY", json.dumps(calls))

    def test_qa_read_failures_changed_bytes_and_mismatched_images_never_retain_a_passing_receipt(self):
        _, _, mode, _ = self.qa_fixture()
        self.lab.qa()
        for failure in ("account", "forbidden", "not-found", "changed-etag", "bytes", "image"):
            with self.subTest(failure=failure):
                mode["failure"] = failure
                previous = dict(os.environ)
                with self.assertRaises(validation.ValidationError):
                    self.lab.qa()
                self.assertEqual(dict(os.environ), previous)
                self.assertFalse(self.lab.state["evidence"]["qa-candidate"]["complete"])
                self.assertFalse(list(self.root.glob(".parameters-qa-*")))
                self.assertEqual(self.lab.state.get("operations", []), [])

    def test_qa_scope_and_versioned_repository_guards_prevent_wrong_artifact_claims(self):
        phase, _, mode, calls = self.qa_fixture()
        mode["failure"] = "account"
        with self.assertRaisesRegex(validation.ValidationError, "QA storage differs"):
            self.lab.qa()
        self.assertEqual(len(calls), 1)
        mode["failure"] = None
        phase["images"]["resources_task"] = "lfoqa.azurecr.io/resources-task@sha256:" + "a" * 64
        with self.assertRaisesRegex(validation.ValidationError, "versioned candidate/recovery"):
            self.lab.qa()
        self.assertFalse(self.lab.state["evidence"]["qa-candidate"]["complete"])
        self.assertFalse(any(args[:3] == ["acr", "repository", "show"] for args in calls))

    def test_qa_download_cannot_follow_a_concurrent_local_artifact_change(self):
        _, _, mode, _ = self.qa_fixture()
        mode["failure"] = "local-drift"
        with self.assertRaisesRegex(validation.ValidationError, "differs from the sealed"):
            self.lab.qa()
        self.assertFalse(self.lab.state["evidence"]["qa-candidate"]["complete"])
        self.assertFalse(list(self.root.glob(".parameters-qa-*")))

    def test_qa_requires_an_exact_etag_instead_of_a_wildcard(self):
        _, _, mode, calls = self.qa_fixture()
        for etag in (None, "", "*"):
            with self.subTest(etag=etag):
                mode["etag"] = etag
                with self.assertRaisesRegex(validation.ValidationError, "exact ETag"):
                    self.lab.qa()
                self.assertFalse(any(args[:3] == ["storage", "blob", "download"] for args in calls))

    def test_bootstrap_registry_uses_the_existing_installer_parameter_without_secret_argv(self):
        self.lab.stage_script = Mock(return_value=("https://private.blob.core.windows.net", "SAS_CANARY"))
        self.lab.installer = Mock(return_value=self.root)
        self.lab.deployment_succeeded = Mock(return_value=True)
        self.lab.deployment_tree = Mock()
        self.lab.discover_tasks = Mock()
        self.lab.capture_initial_script = Mock()
        self.lab.capture_bootstrap_artifacts = Mock()
        self.lab.job_executions = Mock(return_value=[{"properties": {"status": "Succeeded"}}])
        self.lab.pause = Mock()
        self.lab.capture_grants = Mock()
        self.lab.stage_tasks = Mock()
        self.lab.resume_periodic = Mock()
        self.lab.wait = lambda probe, seconds: self.assertTrue(probe())
        self.lab.state["tasks"] = {"deployer_task": "/owned/deployer"}
        observed = []

        def az(args):
            self.assertEqual(args[:3], ["deployment", "mg", "create"])
            path = Path(args[args.index("--parameters") + 1][1:])
            self.assertEqual(path.stat().st_mode & 0o777, 0o600)
            values = json.loads(path.read_text())["parameters"]
            observed.append(values.get("imageRegistry"))
            self.assertNotIn("SAS_CANARY", str(args))
            self.assertNotIn("DD_KEY_CANARY", str(args))
            return {}

        self.lab.az = az
        with patch.dict(os.environ, {self.config["datadog_api_key_env"]: "DD_KEY_CANARY"}):
            self.lab.config["bootstrap_registry"] = "lfoqa.azurecr.io"
            self.lab.install_baseline()
            self.lab.config.pop("bootstrap_registry")
            self.lab.install_baseline()
        self.assertEqual(observed, [{"value": "lfoqa.azurecr.io"}, None])
        self.assertNotIn("SAS_CANARY", self.lab.path.read_text())
        self.assertNotIn("DD_KEY_CANARY", self.lab.path.read_text())

    def test_bootstrap_registry_rejects_credentials_urls_and_ambiguous_prefixes(self):
        for prefix in (
            "https://lfoqa.azurecr.io",
            "user:SECRET@lfoqa.azurecr.io",
            "lfoqa.azurecr.io/?token=SECRET",
            "lfoqa.azurecr.io/",
            "lfoqa.azurecr.io//namespace",
            True,
            "",
        ):
            with self.subTest(prefix=prefix):
                config = example_config()
                config["bootstrap_registry"] = prefix
                with self.assertRaisesRegex(validation.ValidationError, "Bootstrap registry"):
                    validation.validate_config(config)

    def bootstrap_observation_fixture(self, *, console_stub=True):
        self.lab.az = self.azure
        self.lab.context()
        self.lab.wait_for_quiescence = Mock()
        if console_stub:
            self.lab.capture_bootstrap_console = Mock()
        group = self.lab.rg(self.lab.sub_b, self.config["control_plane_group"])
        updater = group + "/providers/Microsoft.App/jobs/deployer-task-123456abcdef"
        initial_identity = (
            group + "/providers/Microsoft.ManagedIdentity/userAssignedIdentities/initialRunIdentity123456abcdef"
        )
        self.lab.state.update(
            paused=True,
            control_plane_id="123456abcdef",
            tasks={"deployer_task": updater},
            runtime_principals={updater: "updater-principal", initial_identity: "initial-principal"},
            staging_account=self.lab.rg(self.lab.sub_a, self.config["fixture_groups"][0])
            + "/providers/Microsoft.Storage/storageAccounts/lfostgowned",
        )
        self.lab.state["evidence"]["initial-script-baseline"] = {
            "id": group + "/providers/Microsoft.Resources/deploymentScripts/initialRun",
            "identity": initial_identity,
            "status": "Succeeded",
            "executed_sha256": "a" * 64,
        }
        details = {
            updater: {
                "id": updater,
                "identity": {"principalId": "updater-principal"},
                "properties": {
                    "configuration": {"secrets": [{"name": "dd-api-key", "value": "BOOTSTRAP_KEY_CANARY"}]},
                    "template": {
                        "containers": [
                            {
                                "image": "lfoqa.azurecr.io/deployer-caj:latest",
                                "env": [
                                    {
                                        "name": "STORAGE_ACCOUNT_URL",
                                        "value": "https://lfostgowned.blob.core.windows.net",
                                    },
                                    {"name": "DD_API_KEY", "value": "BOOTSTRAP_KEY_CANARY"},
                                ],
                            }
                        ]
                    },
                },
            },
            initial_identity: {"id": initial_identity, "properties": {"principalId": "initial-principal"}},
        }
        executions = [
            {
                "name": "deployer-task-123456abcdef-first",
                "properties": {"status": "Failed", "startTime": "2026-12-04T00:00:00+00:00"},
            }
        ]
        calls = []

        def az(args):
            calls.append(args)
            self.assertEqual(args[:2], ["resource", "show"])
            return details[args[args.index("--ids") + 1]]

        self.lab.az = az
        self.lab.job_executions = Mock(return_value=executions)
        return updater, initial_identity, details, executions, calls

    def test_bootstrap_observation_records_actual_identities_but_never_guesses_failure_or_pull_digest(self):
        for mode, registry in (("caj", "lfoqa.azurecr.io"), ("fa", None)):
            with self.subTest(mode=mode):
                updater, initial, details, _, calls = self.bootstrap_observation_fixture()
                self.lab.config["mode"] = mode
                if registry is None:
                    self.lab.config.pop("bootstrap_registry", None)
                else:
                    self.lab.config["bootstrap_registry"] = registry
                image = (registry or "datadoghq.azurecr.io") + (
                    "/deployer:latest" if mode == "fa" else "/deployer-caj:latest"
                )
                details[updater]["properties"]["template"]["containers"][0]["image"] = image
                self.lab.capture_bootstrap_artifacts("baseline")
                proof = self.lab.state["evidence"]["bootstrap-artifacts-baseline"]
                self.assertTrue(proof["observation_complete"])
                self.assertEqual(proof["requested_image"], image)
                self.assertEqual(proof["updater_principal_id"], "updater-principal")
                self.assertEqual(proof["initial_principal_id"], "initial-principal")
                self.assertEqual(proof["executions"][0]["status"], "Failed")
                self.assertIn("unproved", proof["updater_failure_cause"])
                self.assertFalse(proof["runtime_pull_digest_proven"])
                self.assertEqual({args[-1] for args in calls}, {updater, initial})
                self.assertNotIn("BOOTSTRAP_KEY_CANARY", self.lab.path.read_text())
                self.assertEqual(self.lab.state.get("operations", []), [])

    def test_bootstrap_observation_rejects_drift_and_incomplete_execution_evidence(self):
        for fault in (
            "updater-principal",
            "initial-principal",
            "image",
            "store",
            "duplicate-store",
            "initial-failed",
            "empty",
            "running",
            "foreign-execution",
            "duplicate-execution",
        ):
            with self.subTest(fault=fault):
                self.lab.config.update(mode="caj", bootstrap_registry="lfoqa.azurecr.io")
                updater, initial, details, executions, _ = self.bootstrap_observation_fixture()
                self.lab.capture_bootstrap_artifacts("baseline")
                container = details[updater]["properties"]["template"]["containers"][0]
                if fault == "updater-principal":
                    details[updater]["identity"]["principalId"] = "replacement"
                elif fault == "initial-principal":
                    details[initial]["properties"]["principalId"] = "replacement"
                elif fault == "image":
                    container["image"] = "foreign/image:latest"
                elif fault == "store":
                    container["env"][0]["value"] += "?sig=STORE_CANARY"
                elif fault == "duplicate-store":
                    container["env"].append(copy.deepcopy(container["env"][0]))
                elif fault == "initial-failed":
                    self.lab.state["evidence"]["initial-script-baseline"]["status"] = "Failed"
                elif fault == "empty":
                    executions.clear()
                elif fault == "running":
                    executions[0]["properties"]["status"] = "Running"
                elif fault == "foreign-execution":
                    executions[0]["name"] = "another-job-execution"
                else:
                    executions.append(copy.deepcopy(executions[0]))
                with self.assertRaises(validation.ValidationError):
                    self.lab.capture_bootstrap_artifacts("baseline")
                self.assertFalse(self.lab.state["evidence"]["bootstrap-artifacts-baseline"]["observation_complete"])
                self.assertNotIn("BOOTSTRAP_KEY_CANARY", self.lab.path.read_text())
                self.assertNotIn("STORE_CANARY", self.lab.path.read_text())
                self.assertEqual(self.lab.state.get("operations", []), [])

    def bootstrap_console_fixture(self):
        updater, _, details, executions, _ = self.bootstrap_observation_fixture()
        self.lab.config["mode"] = "caj"
        self.lab.capture_bootstrap_artifacts("baseline")
        del self.lab.capture_bootstrap_console
        job = details[updater]
        job["properties"]["eventStreamEndpoint"] = (
            "https://eastus.azurecontainerapps.dev/subscriptions/owned/eventstream"
        )
        job["properties"]["template"]["containers"][0]["name"] = updater.rsplit("/", 1)[1]
        mode: dict[str, str | None] = {"fault": None}
        calls = []

        def az(args):
            calls.append(args)
            url = args[args.index("--url") + 1]
            self.assertTrue(url.startswith("https://management.azure.com" + updater + "/"))
            self.assertIn("api-version=2023-11-02-preview", url)
            if "/getAuthToken?" in url:
                self.assertEqual(args[args.index("--method") + 1], "post")
                return {"properties": {"token": "BOOTSTRAP_LOG_TOKEN_CANARY"}}
            self.assertEqual(args[args.index("--method") + 1], "get")
            return {
                "value": [] if mode["fault"] == "replicas" else [{"name": "deployer-task-123456abcdef-first-replica"}]
            }

        self.lab.az = az
        return job, executions, mode, calls

    def test_bootstrap_console_captures_scoped_permission_denial_without_saving_credentials_or_messages(self):
        job, executions, _, calls = self.bootstrap_console_fixture()
        payload = (
            json.dumps(
                {"Log": 'File "/app/tasks/container_app_jobs_deployer_task.py", line 1, in get_public_manifests'}
            )
            + "\n"
            + json.dumps({"Log": "AuthorizationPermissionMismatch CONSOLE_SECRET_CANARY"})
        ).encode()

        def open_request(request, *, timeout):
            parsed = validation.urllib.parse.urlsplit(request.full_url)
            self.assertEqual(parsed.hostname, "eastus.azurecontainerapps.dev")
            self.assertIn(
                "/jobs/deployer-task-123456abcdef/executions/" + executions[0]["name"] + "/replicas/", parsed.path
            )
            self.assertEqual(
                validation.urllib.parse.parse_qs(parsed.query),
                {"follow": ["false"], "output": ["json"], "tailLines": ["300"]},
            )
            self.assertEqual(request.get_header("Authorization"), "Bearer BOOTSTRAP_LOG_TOKEN_CANARY")
            self.assertIn("Authorization", request.unredirected_hdrs)
            self.assertEqual(timeout, 30)
            return contextlib.nullcontext(io.BytesIO(payload))

        with patch.object(validation.urllib.request, "urlopen", side_effect=open_request):
            self.lab.capture_bootstrap_console("baseline", job, executions)
        proof = self.lab.state["evidence"]["bootstrap-console-baseline"]
        self.assertTrue(proof["available"])
        self.assertTrue(proof["artifact_permission_denial_observed"])
        self.assertEqual(proof["samples"][0]["sha256"], validation.hashlib.sha256(payload).hexdigest())
        self.assertNotIn("BOOTSTRAP_LOG_TOKEN_CANARY", str(calls))
        self.assertNotIn("BOOTSTRAP_LOG_TOKEN_CANARY", self.lab.path.read_text())
        self.assertNotIn("CONSOLE_SECRET_CANARY", self.lab.path.read_text())
        self.assertEqual(self.lab.state.get("operations", []), [])

    def test_bootstrap_console_never_confuses_operator_403_missing_logs_or_other_scopes_with_artifact_denial(self):
        job, executions, mode, calls = self.bootstrap_console_fixture()
        with patch.object(
            validation.urllib.request,
            "urlopen",
            side_effect=urllib.error.HTTPError(
                "https://eastus.azurecontainerapps.dev", 403, "withheld", Message(), None
            ),
        ):
            self.lab.capture_bootstrap_console("baseline", job, executions)
        proof = self.lab.state["evidence"]["bootstrap-console-baseline"]
        self.assertFalse(proof["available"])
        self.assertFalse(proof["artifact_permission_denial_observed"])
        self.assertEqual(proof["reason"], "operator_log_http_403")
        original = self.lab.az
        self.lab.az = Mock(side_effect=validation.CLIError("forbidden"))
        self.lab.capture_bootstrap_console("baseline", job, executions)
        proof = self.lab.state["evidence"]["bootstrap-console-baseline"]
        self.assertEqual(proof["reason"], "operator_cli_forbidden")
        self.assertFalse(proof["artifact_permission_denial_observed"])
        self.lab.az = original
        mode["fault"] = "replicas"
        self.lab.capture_bootstrap_console("baseline", job, executions)
        self.assertFalse(self.lab.state["evidence"]["bootstrap-console-baseline"]["available"])
        calls.clear()
        job["properties"]["eventStreamEndpoint"] = "https://foreign.example.test/eventstream"
        self.lab.capture_bootstrap_console("baseline", job, executions)
        self.assertEqual(calls, [])

    def test_bootstrap_console_requires_matching_manifest_frame_and_failed_execution_for_every_sample(self):
        job, executions, _, _ = self.bootstrap_console_fixture()
        for text, status in (
            ("AuthorizationPermissionMismatch in get_current_function_apps", "Failed"),
            ("/app/tasks/deployer_task.py in get_public_manifests AuthorizationPermissionMismatch", "Failed"),
            ("/app/tasks/container_app_jobs_deployer_task.py in get_public_manifests AuthorizationFailed", "Failed"),
            (
                "/app/tasks/container_app_jobs_deployer_task.py in get_public_manifests AuthorizationPermissionMismatch",
                "Succeeded",
            ),
        ):
            with self.subTest(text=text, status=status):
                executions[0]["properties"]["status"] = status
                payload = json.dumps({"Log": text}).encode()
                with patch.object(
                    validation.urllib.request, "urlopen", return_value=contextlib.nullcontext(io.BytesIO(payload))
                ):
                    self.lab.capture_bootstrap_console("baseline", job, executions)
                proof = self.lab.state["evidence"]["bootstrap-console-baseline"]
                self.assertTrue(proof["available"])
                self.assertFalse(proof["artifact_permission_denial_observed"])

    def test_bootstrap_console_uses_recorded_completed_replicas_without_treating_missing_logs_as_denial(self):
        job, executions, mode, _ = self.bootstrap_console_fixture()
        mode["fault"] = "replicas"
        replica = executions[0]["name"] + "-retained"
        executions[0]["properties"]["detailedStatus"] = {"replicas": [{"name": replica}]}
        payload = json.dumps(
            {
                "Log": "/app/tasks/container_app_jobs_deployer_task.py in get_public_manifests AuthorizationPermissionMismatch"
            }
        ).encode()

        def open_request(request, *, timeout):
            self.assertIn("/replicas/" + replica + "/containers/", request.full_url)
            return contextlib.nullcontext(io.BytesIO(payload))

        with patch.object(validation.urllib.request, "urlopen", side_effect=open_request):
            self.lab.capture_bootstrap_console("baseline", job, executions)
        self.assertTrue(self.lab.state["evidence"]["bootstrap-console-baseline"]["artifact_permission_denial_observed"])
        with patch.object(
            validation.urllib.request,
            "urlopen",
            side_effect=urllib.error.HTTPError(
                "https://eastus.azurecontainerapps.dev", 404, "withheld", Message(), None
            ),
        ):
            self.lab.capture_bootstrap_console("baseline", job, executions)
        proof = self.lab.state["evidence"]["bootstrap-console-baseline"]
        self.assertFalse(proof["available"])
        self.assertFalse(proof["artifact_permission_denial_observed"])
        self.assertEqual(proof["reason"], "operator_log_http_404")

    def test_bootstrap_console_rejects_application_domains_and_lookalike_log_endpoints_before_authorization(self):
        job, executions, _, calls = self.bootstrap_console_fixture()
        for endpoint in (
            "https://eastus.azurecontainerapps.io/eventstream",
            "https://eastus.azurecontainerapps.dev.foreign.test/eventstream",
            "http://eastus.azurecontainerapps.dev/eventstream",
            "https://user:SECRET_CANARY@eastus.azurecontainerapps.dev/eventstream",
            "https://eastus.azurecontainerapps.dev/eventstream?token=SECRET_CANARY",
        ):
            with self.subTest(endpoint=endpoint):
                calls.clear()
                job["properties"]["eventStreamEndpoint"] = endpoint
                self.lab.capture_bootstrap_console("baseline", job, executions)
                self.assertEqual(calls, [])
                self.assertFalse(self.lab.state["evidence"]["bootstrap-console-baseline"]["available"])
                self.assertNotIn("SECRET_CANARY", self.lab.path.read_text())

    def test_bootstrap_console_handles_absent_or_incomplete_completed_replica_details(self):
        job, executions, mode, _ = self.bootstrap_console_fixture()
        mode["fault"] = "replicas"
        for details in (None, "invalid", {"replicas": None}, {"replicas": []}):
            with self.subTest(details=details):
                executions[0]["properties"]["detailedStatus"] = details
                self.lab.capture_bootstrap_console("baseline", job, executions)
                self.assertFalse(self.lab.state["evidence"]["bootstrap-console-baseline"]["available"])

    def live_bootstrap_fixture(self):
        job, executions, mode, calls = self.bootstrap_console_fixture()
        group = self.lab.rg(self.lab.sub_b, self.config["control_plane_group"])
        self.lab.state["groups"][group] = {"absent_before": True, "installer": True}
        self.lab.state.update(root_deployment="/owned/root", paused=False)
        executions[0]["properties"]["status"] = "Running"
        executions[0]["properties"]["detailedStatus"] = {"replicas": [{"name": executions[0]["name"] + "-replica"}]}
        original = self.lab.az

        def az(args):
            if args[:2] == ["resource", "show"]:
                self.assertEqual(args[-1], job["id"])
                return job
            return original(args)

        self.lab.az = az
        return job, executions, mode, calls

    def test_live_bootstrap_stream_is_bound_to_final_identity_and_execution_after_replica_retirement(self):
        job, executions, _, _ = self.live_bootstrap_fixture()
        payload = (
            json.dumps({"Log": "/app/tasks/container_app_jobs_deployer_task.py in get_public_manifests"})
            + "\n"
            + json.dumps({"Log": "AuthorizationPermissionMismatch RAW_LOG_CANARY"})
            + "\n"
        ).encode()
        body = io.BytesIO(payload + b'{"Log":"UNREAD_TAIL_CANARY"}\n')

        def open_request(request, *, timeout):
            self.assertEqual(
                validation.urllib.parse.parse_qs(validation.urllib.parse.urlsplit(request.full_url).query)["follow"],
                ["true"],
            )
            self.assertEqual(timeout, 30)
            return contextlib.nullcontext(body)

        self.lab.deployment_succeeded = Mock(return_value=False)
        with patch.object(validation.urllib.request, "urlopen", side_effect=open_request):
            self.assertFalse(self.lab.bootstrap_deployment_succeeded("/owned/root", "baseline"))
        live = self.lab.state["evidence"]["bootstrap-live-console-baseline"]
        self.assertFalse(live["available"])
        self.assertFalse(live["artifact_permission_denial_observed"])
        self.assertEqual(body.tell(), len(payload))
        self.assertEqual(live["samples"][0]["sha256"], validation.hashlib.sha256(payload).hexdigest())
        executions[0]["properties"]["status"] = "Failed"
        self.lab.state["paused"] = True
        with patch.object(
            validation.urllib.request, "urlopen", side_effect=AssertionError("Completed pod no longer exists")
        ):
            self.lab.capture_bootstrap_console("baseline", job, executions)
        proof = self.lab.state["evidence"]["bootstrap-console-baseline"]
        self.assertTrue(proof["available"])
        self.assertTrue(proof["artifact_permission_denial_observed"])
        self.assertEqual(proof["samples"][0]["captured_execution_status"], "Running")
        self.assertEqual(proof["samples"][0]["execution_status"], "Failed")
        self.assertNotIn("RAW_LOG_CANARY", self.lab.path.read_text())
        self.assertNotIn("UNREAD_TAIL_CANARY", self.lab.path.read_text())
        self.assertNotIn("BOOTSTRAP_LOG_TOKEN_CANARY", self.lab.path.read_text())
        self.assertEqual(self.lab.state["operations"], [])

    def test_final_bootstrap_combines_a_retired_captured_execution_with_a_later_console_read(self):
        for outcome in ("complete", "unavailable", "conflicting-code", "incomplete"):
            with self.subTest(outcome=outcome):
                job, executions, _, _ = self.live_bootstrap_fixture()
                payload = (
                    json.dumps({"Log": "/app/tasks/container_app_jobs_deployer_task.py in get_public_manifests"})
                    + "\n"
                    + json.dumps({"Log": "AuthorizationPermissionMismatch"})
                    + "\n"
                ).encode()
                with patch.object(
                    validation.urllib.request, "urlopen", return_value=contextlib.nullcontext(io.BytesIO(payload))
                ):
                    self.lab.observe_bootstrap_progress("baseline")
                live = self.lab.state["evidence"]["bootstrap-live-console-baseline"]
                executions[0]["properties"]["status"] = "Failed"
                later = copy.deepcopy(executions[0])
                later["name"] += "-later"
                later["properties"]["detailedStatus"] = {"replicas": [{"name": later["name"] + "-replica"}]}
                executions.append(later)
                sample = copy.deepcopy(live["samples"][0])
                sample.update(execution=later["name"], replica=later["name"] + "-replica", execution_status="Failed")
                if outcome == "conflicting-code":
                    sample["error_codes"] = ["AuthorizationFailed"]
                    sample["manifest_permission_denial_witness"] = False
                additional = {
                    "available": outcome != "unavailable",
                    "artifact_permission_denial_observed": False,
                    "samples": [] if outcome in {"unavailable", "incomplete"} else [sample],
                }
                self.lab.state["paused"] = True

                def read_missing(
                    observed_job, selected, store, expected_job=job, expected_later=later, response=additional
                ):
                    self.assertEqual(observed_job, expected_job)
                    self.assertEqual(
                        selected, [expected_later], "Already captured retired pods must not be fetched again"
                    )
                    return response

                with patch.object(self.lab, "read_bootstrap_console", side_effect=read_missing) as read:
                    self.lab.capture_bootstrap_console("baseline", job, executions)
                read.assert_called_once()
                proof = self.lab.state["evidence"]["bootstrap-console-baseline"]
                self.assertEqual(proof["available"], outcome in {"complete", "conflicting-code"})
                self.assertEqual(proof["artifact_permission_denial_observed"], outcome == "complete")
                if outcome in {"complete", "conflicting-code"}:
                    self.assertEqual(
                        {item["execution"] for item in proof["samples"]}, {item["name"] for item in executions}
                    )

    def test_live_bootstrap_samples_cannot_be_reused_after_scope_source_or_execution_drift(self):
        job, executions, _, _ = self.live_bootstrap_fixture()
        payload = json.dumps(
            {
                "Log": "/app/tasks/container_app_jobs_deployer_task.py in get_public_manifests AuthorizationPermissionMismatch"
            }
        ).encode()
        with patch.object(
            validation.urllib.request, "urlopen", return_value=contextlib.nullcontext(io.BytesIO(payload))
        ):
            self.lab.observe_bootstrap_progress("baseline")
        live = copy.deepcopy(self.lab.state["evidence"]["bootstrap-live-console-baseline"])
        executions[0]["properties"]["status"] = "Failed"
        for key, value in (
            ("job_id", "/foreign/job"),
            ("requested_image", "foreign.azurecr.io/deployer:latest"),
            ("artifact_store", "https://foreign.blob.core.windows.net"),
            ("updater_principal_id", "foreign-principal"),
            ("config_digest", "foreign-config"),
            ("run_id", "foreign-run"),
            ("collector_sha256", "foreign-source"),
            ("replica", executions[0]["name"] + "-unrecorded"),
            ("execution", "old-execution"),
        ):
            with self.subTest(key=key):
                changed = copy.deepcopy(live)
                if key in {"replica", "execution"}:
                    changed["samples"][0][key] = value
                else:
                    changed[key] = value
                self.lab.state["evidence"]["bootstrap-live-console-baseline"] = changed
                with patch.object(
                    validation.urllib.request,
                    "urlopen",
                    side_effect=urllib.error.HTTPError(
                        "https://eastus.azurecontainerapps.dev", 404, "withheld", Message(), None
                    ),
                ):
                    self.lab.capture_bootstrap_console("baseline", job, executions)
                self.assertFalse(
                    self.lab.state["evidence"]["bootstrap-console-baseline"]["artifact_permission_denial_observed"]
                )
        self.lab.state["evidence"]["bootstrap-live-console-baseline"] = live
        executions[0]["properties"]["status"] = "Succeeded"
        self.lab.capture_bootstrap_console("baseline", job, executions)
        self.assertFalse(
            self.lab.state["evidence"]["bootstrap-console-baseline"]["artifact_permission_denial_observed"]
        )

    def test_live_bootstrap_observation_keeps_conflicting_error_codes_across_reads(self):
        job, executions, _, _ = self.live_bootstrap_fixture()
        for code in ("AuthorizationPermissionMismatch", "AuthorizationFailed", "AuthorizationPermissionMismatch"):
            payload = json.dumps(
                {"Log": "/app/tasks/container_app_jobs_deployer_task.py in get_public_manifests " + code}
            ).encode()
            with patch.object(
                validation.urllib.request, "urlopen", return_value=contextlib.nullcontext(io.BytesIO(payload))
            ):
                self.lab.observe_bootstrap_progress("baseline")
        executions[0]["properties"]["status"] = "Failed"
        self.lab.capture_bootstrap_console("baseline", job, executions)
        proof = self.lab.state["evidence"]["bootstrap-console-baseline"]
        self.assertEqual(proof["samples"][0]["error_codes"], ["AuthorizationFailed", "AuthorizationPermissionMismatch"])
        self.assertFalse(proof["artifact_permission_denial_observed"])

    def test_live_bootstrap_reads_cannot_combine_separate_frames_and_codes_into_a_denial_witness(self):
        job, executions, _, _ = self.live_bootstrap_fixture()
        for text in (
            "/app/tasks/container_app_jobs_deployer_task.py in get_public_manifests",
            "AuthorizationPermissionMismatch from a different read",
        ):
            payload = json.dumps({"Log": text}).encode()
            with patch.object(
                validation.urllib.request, "urlopen", return_value=contextlib.nullcontext(io.BytesIO(payload))
            ):
                self.lab.observe_bootstrap_progress("baseline")
        executions[0]["properties"]["status"] = "Failed"
        self.lab.capture_bootstrap_console("baseline", job, executions)
        self.assertFalse(
            self.lab.state["evidence"]["bootstrap-console-baseline"]["artifact_permission_denial_observed"]
        )

    def test_live_fresh_bootstrap_observation_excludes_prior_executions(self):
        job, executions, _, _ = self.live_bootstrap_fixture()
        old = copy.deepcopy(executions[0])
        self.lab.state["fresh_reset"] = {"prior_deployer_executions": [old["name"]]}
        executions[0]["name"] = job["id"].rsplit("/", 1)[1] + "-replay"
        replica = executions[0]["name"] + "-replica"
        self.lab.job_executions = Mock(return_value=[old, executions[0]])
        original = self.lab.az

        def az(args):
            if "/replicas?" in " ".join(args):
                self.assertIn(executions[0]["name"], args[args.index("--url") + 1])
                return {"value": [{"name": replica}]}
            return original(args)

        self.lab.az = az
        payload = json.dumps(
            {
                "Log": "/app/tasks/container_app_jobs_deployer_task.py in get_public_manifests AuthorizationPermissionMismatch"
            }
        ).encode()
        with patch.object(
            validation.urllib.request, "urlopen", return_value=contextlib.nullcontext(io.BytesIO(payload))
        ):
            self.lab.observe_bootstrap_progress("candidate")
        samples = self.lab.state["evidence"]["bootstrap-live-console-candidate"]["samples"]
        self.assertEqual({sample["execution"] for sample in samples}, {executions[0]["name"]})
        self.assertEqual(self.lab.state["operations"], [])

    def test_fresh_bootstrap_observation_selects_the_new_execution_and_rejects_missing_replay_history(self):
        _, _, _, executions, _ = self.bootstrap_observation_fixture()
        self.lab.state["evidence"]["initial-script-candidate"] = copy.deepcopy(
            self.lab.state["evidence"]["initial-script-baseline"]
        )
        replay = copy.deepcopy(executions[0])
        replay["name"] = "deployer-task-123456abcdef-replay"
        executions.append(replay)
        self.lab.state["evidence"]["fresh-deployer-execution"] = [replay]
        self.lab.capture_bootstrap_artifacts("candidate")
        observed = self.lab.state["evidence"]["bootstrap-artifacts-candidate"]["executions"]
        self.assertEqual([item["name"] for item in observed], [replay["name"]])
        executions.pop()
        with self.assertRaisesRegex(validation.ValidationError, "no longer matches"):
            self.lab.capture_bootstrap_artifacts("candidate")

    def test_changed_role_definition_fails_unchanged_grants_gate(self):
        resource_id = "/owned/resources-task"
        self.lab.state["runtime_principals"] = {resource_id: "runtime-principal"}
        assignments = [
            {
                "id": "/assignments/b",
                "principalId": "runtime-principal",
                "roleDefinitionId": "/roles/a",
                "scope": "/subscriptions/owned",
            },
            {
                "id": "/assignments/a",
                "principalId": "runtime-principal",
                "roleDefinitionId": "/roles/a",
                "scope": "/subscriptions/owned",
            },
        ]
        definitions = [
            {
                "id": "/roles/a",
                "permissions": [{"actions": ["read"]}],
                "assignableScopes": ["/"],
            }
        ]

        def inventory(args):
            if args[:2] == ["resource", "show"]:
                return {"identity": {"principalId": "runtime-principal"}}
            if args[:3] == ["role", "assignment", "list"]:
                return assignments
            if args[:3] == ["role", "definition", "list"]:
                return definitions
            self.fail(f"Unexpected command: {args}")

        self.lab.az = inventory
        self.lab.capture_grants("baseline")
        assignments.reverse()
        self.lab.capture_grants("candidate")
        assignments.append(
            {
                "id": "/assignments/unrelated",
                "principalId": "someone-else",
                "roleDefinitionId": "/roles/unrelated",
                "scope": "/subscriptions/elsewhere",
            }
        )
        definitions.append(
            {
                "id": "/roles/unrelated",
                "permissions": [{"actions": ["write"]}],
                "assignableScopes": ["/"],
            }
        )
        self.lab.capture_grants("unrelated-change")
        definitions[0]["permissions"][0]["actions"].append("write")
        with self.assertRaisesRegex(validation.ValidationError, "role definitions changed"):
            self.lab.capture_grants("changed")

    def test_recreated_group_after_disposal_is_never_mutated(self):
        target = self.lab.create_group(self.lab.sub_a, self.config["fixture_groups"][0])
        self.lab.down()
        self.azure.resources[target] = {"id": target, "tags": {"owner": "replacement"}}
        self.azure.calls.clear()
        with (
            patch.object(self.lab, "pause") as pause,
            self.assertRaisesRegex(validation.ValidationError, "replacement resources were not changed"),
        ):
            self.lab.down()
        self.assertIn(target, self.azure.resources)
        self.assertFalse(any(call[:2] == ["group", "delete"] for call in self.azure.calls))
        pause.assert_not_called()

    def test_changed_current_group_owner_prevents_pause_and_deletion(self):
        target = self.lab.create_group(self.lab.sub_b, self.config["control_plane_group"])
        self.lab.state["tasks"] = {"resources_task": target + "/providers/Microsoft.App/jobs/resources"}
        self.azure.resources[target]["tags"] = {"owner": "replacement"}
        with self.assertRaises(validation.ValidationError):
            self.lab.down()
        self.assertIn(target, self.azure.resources)
        self.assertFalse(any(call[:2] in (["group", "delete"], ["containerapp", "job"]) for call in self.azure.calls))

    def test_invisible_uncertain_group_create_remains_pending(self):
        self.azure.timeout_create = True
        with self.assertRaises(validation.CLIError):
            target = self.lab.create_group(self.lab.sub_a, self.config["fixture_groups"][0])
        target = self.lab.rg(self.lab.sub_a, self.config["fixture_groups"][0])
        pending = self.azure.resources.pop(target)
        with self.assertRaises(validation.ValidationError):
            self.lab.down()
        self.assertEqual(self.lab.state["operations"][0]["status"], "uncertain")
        self.assertTrue(
            any(item["status"] == "pending" for item in json.loads((self.root / "residuals.json").read_text()))
        )
        self.azure.resources[target] = pending
        self.azure.activity = [
            {
                "resourceId": target,
                "operationName": {"value": "Microsoft.Resources/subscriptions/resourceGroups/write"},
                "status": {"value": "Succeeded"},
                "caller": self.config["operator"]["name"],
                "eventDataId": "late-create",
            }
        ]
        self.lab.down()
        self.assertNotIn(target, self.azure.resources)

    def test_nested_secret_configuration_is_rejected_before_state_creation(self):
        for phase in ("baseline", "recovery"):
            with self.subTest(phase=phase), tempfile.TemporaryDirectory() as tmp:
                config = copy.deepcopy(self.config)
                config.setdefault("recovery", copy.deepcopy(config["baseline"]))
                config[phase]["initial_run"]["password"] = "SYNTHETIC_CANARY"
                with self.assertRaises(validation.ValidationError):
                    validation.Lab(Path(tmp), config, self.azure)
                self.assertFalse((Path(tmp) / "state.json").exists())

    def test_freeform_metadata_cannot_hide_nested_credential_fields(self):
        for section in ("revision_basis", "extensions"):
            with self.subTest(section=section), tempfile.TemporaryDirectory() as tmp:
                config = copy.deepcopy(self.config)
                if section == "revision_basis":
                    config["baseline"][section] = {"password": "SYNTHETIC_CANARY"}
                else:
                    config[section]["password"] = "1234567890abcdef"
                with self.assertRaises(validation.ValidationError):
                    validation.Lab(Path(tmp), config, self.azure)
                self.assertFalse((Path(tmp) / "state.json").exists())

    def test_traffic_manager_cli_envelope_preserves_returned_id_proof(self):
        target = self.lab.rg(self.lab.sub_a, "owned") + "/providers/Microsoft.Network/trafficManagerProfiles/profile"
        process = Mock(returncode=0, pid=12345)
        process.communicate.return_value = (
            json.dumps({"TrafficManagerProfile": {"id": target}}),
            "",
        )
        self.lab.az = validation.Azure(10)
        with patch.object(subprocess, "Popen", return_value=process):
            result = self.lab.create(
                "Traffic Manager",
                target,
                ["network", "traffic-manager", "profile", "create"],
                self.lab.sub_a,
            )
        self.assertEqual(result["id"], target)
        self.assertEqual(self.lab.state["operations"][-1]["returned_id"], target)

    def test_rest_absence_requires_a_known_structured_error_code(self):
        for code, expected in (
            ("RoleAssignmentNotFound", "not-found"),
            ("ResourceGroupNotFound", "not-found"),
            ("ParentResourceNotFound", "not-found"),
            ("UnknownError", "command-error"),
            ("AuthorizationFailed", "forbidden"),
        ):
            with self.subTest(code=code):
                process = Mock(returncode=1)
                process.communicate.return_value = (
                    "",
                    "ERROR: Not Found(" + json.dumps({"error": {"code": code, "message": "withheld"}}) + ")\n",
                )
                with (
                    patch.object(subprocess, "Popen", return_value=process),
                    self.assertRaises(validation.CLIError) as failure,
                ):
                    validation.Azure(10)(["rest", "--method", "get"])
                self.assertEqual(failure.exception.category, expected)

    def test_deleted_container_job_service_code_proves_absence_on_its_resource_read(self):
        target = self.lab.rg(self.lab.sub_a, "owned") + "/providers/Microsoft.App/jobs/forwarder"
        self.lab.az = validation.Azure(10)
        for stderr in (
            "ERROR: (ContainerAppsJobNotFound) The job does not exist.\nCode: ContainerAppsJobNotFound\n",
            'ERROR: Not Found({"error":{"code":"ContainerAppsJobNotFound","message":"withheld"}})\n',
        ):
            with self.subTest(stderr=stderr):
                process = Mock(returncode=3)
                process.communicate.return_value = ("", stderr)
                with patch.object(subprocess, "Popen", return_value=process):
                    self.assertFalse(self.lab.exists(target))

    def test_container_job_absence_does_not_hide_wrong_scope_writes_or_authorization(self):
        target = self.lab.rg(self.lab.sub_a, "owned") + "/providers/Microsoft.App/jobs/forwarder"
        service_error = "ERROR: (ContainerAppsJobNotFound) Missing.\nCode: ContainerAppsJobNotFound\n"
        for command, stderr, expected in (
            (["resource", "delete", "--ids", target], service_error, "command-error"),
            (["resource", "show", "--ids", target + "/executions/run"], service_error, "command-error"),
            (
                ["resource", "show", "--ids", target.replace("Microsoft.App/jobs", "Microsoft.Web/sites")],
                service_error,
                "command-error",
            ),
            (["resource", "show", "--ids", target, "--ids", target], service_error, "command-error"),
            (
                ["resource", "show", "--ids", target],
                "ERROR: Unknown failure mentioning ContainerAppsJobNotFound\n",
                "command-error",
            ),
            (["resource", "show", "--ids", target], service_error + "AuthorizationFailed (403)\n", "forbidden"),
        ):
            with self.subTest(command=command, stderr=stderr):
                process = Mock(returncode=3)
                process.communicate.return_value = ("", stderr)
                with (
                    patch.object(subprocess, "Popen", return_value=process),
                    self.assertRaises(validation.CLIError) as failure,
                ):
                    validation.Azure(10)(command)
                self.assertEqual(failure.exception.category, expected)

    def test_residual_scan_accepts_known_absent_parent_and_preserves_other_settings(self):
        self.lab.state.update(root_deployment="root", control_plane_id="abc123", setting_name="owned-setting")
        self.lab.state["evidence"]["preflight"] = {
            "inventories": {sub: {"grants": [], "roles": []} for sub in self.config["subscriptions"]}
        }
        storage = self.lab.rg(self.lab.sub_a, "unrelated") + "/providers/Microsoft.Storage/storageAccounts/gone"
        child = storage + "/tableServices/default"
        sentinel = self.lab.rg(self.lab.sub_a, "unrelated") + "/providers/Microsoft.Web/sites/sentinel"
        self.lab.source_inventory = Mock(
            side_effect=lambda sub: {child: {"id": child}, sentinel: {"id": sentinel}} if sub == self.lab.sub_a else {}
        )

        def az(args):
            if args[:2] == ["role", "assignment"] or args[:2] == ["role", "definition"]:
                return []
            if args[:3] == ["monitor", "diagnostic-settings", "list"]:
                if args[-1] == child:
                    process = Mock(returncode=3)
                    process.communicate.return_value = (
                        "",
                        "ERROR: (ParentResourceNotFound) Failed to perform 'read' because the parent was not found.\n",
                    )
                    with patch.object(subprocess, "Popen", return_value=process):
                        return validation.Azure(10)(args)
                return [{"name": "other-setting"}]
            self.fail(str(args))

        self.lab.az = Mock(side_effect=az)
        self.assertEqual(self.lab.audit_residuals(), [])
        scan = self.lab.state["evidence"]["independent-residual-scan"]
        self.assertTrue(scan["complete"])
        self.assertEqual(scan["sources_scanned"], 1)
        self.assertEqual(scan["owned_residual_count"], 0)
        self.assertEqual(self.lab.state["operations"], [])

    def test_removing_final_filter_tag_accepts_null_tags(self):
        target = self.lab.rg(self.lab.sub_a, "owned") + "/providers/Microsoft.Network/trafficManagerProfiles/profile"
        self.lab.az = Mock(side_effect=[None, {"id": target, "tags": None}])
        self.lab.tag(target, False)
        self.assertEqual(self.lab.state["operations"][-1]["status"], "complete")

    def test_function_host_key_is_private_and_drain_waits_for_zero_invocations(self):
        self.lab.config["mode"] = "fa"
        target = (
            self.lab.rg(self.lab.sub_b, self.config["control_plane_group"])
            + "/providers/Microsoft.Web/sites/resources-task-abc"
        )
        self.lab.state["tasks"] = {"resources_task": target}
        states = iter(
            [
                {
                    "state": "InProgress",
                    "outstandingInvocations": 1,
                    "outstandingRetries": 0,
                },
                {
                    "state": "Completed",
                    "outstandingInvocations": 0,
                    "outstandingRetries": 0,
                },
            ]
        )

        def az(args):
            if args[:2] == ["functionapp", "show"]:
                return {"defaultHostName": "resources-task-abc.azurewebsites.net"}
            if args[:3] == ["functionapp", "keys", "list"]:
                return {"masterKey": "HOST_KEY_CANARY"}
            if args[:2] == ["rest", "--method"]:
                headers = Path(args[args.index("--headers") + 1].removeprefix("@"))
                self.assertEqual(headers.stat().st_mode & 0o777, 0o600)
                self.assertEqual(
                    json.loads(headers.read_text()),
                    {"x-functions-key": "HOST_KEY_CANARY"},
                )
                self.assertNotIn("HOST_KEY_CANARY", str(args))
                return next(states) if args[2] == "get" else None
            self.fail(f"Unexpected command: {args}")

        outcomes = []

        def wait(probe, seconds):
            outcomes.extend([probe(), probe()])
            self.assertTrue(outcomes[-1])

        self.lab.az = az
        with patch.object(self.lab, "wait", side_effect=wait):
            self.lab.drain_function("resources_task")
        self.assertEqual(outcomes, [False, True])
        self.assertFalse(list(self.root.glob(".parameters-host-*")))
        self.assertNotIn("HOST_KEY_CANARY", self.lab.path.read_text())
        self.assertEqual(self.lab.state["operations"][-1]["status"], "complete")

    def test_task_telemetry_excludes_late_old_records_and_blocks_authorization_errors(
        self,
    ):
        self.lab.state["control_plane_id"] = "abc123"

        def event(event_id, emitted_at, level, message):
            return {
                "id": event_id,
                "attributes": {
                    "status": level,
                    "message": message,
                    "attributes": {"execution_id": event_id, "time": emitted_at},
                },
            }

        old = event("old-execution", "2026-12-04T00:00:00+00:00", "info", "old")
        fresh = event(
            "new-execution",
            "2026-12-04T00:02:00+00:00",
            "info",
            "Collected 403 resources; AccountKey=CANARY",
        )
        forbidden = event(
            "failed-execution",
            "2026-12-04T00:02:00+00:00",
            "warning",
            "AuthorizationFailed 403",
        )
        with patch.object(self.lab, "datadog_search", return_value={"data": [old, fresh]}):
            records = self.lab.task_telemetry("resources_task", "2026-12-04T00:01:00+00:00")
        self.assertEqual([record["execution_id"] for record in records], ["new-execution"])
        self.assertNotIn("CANARY", json.dumps(records))
        with (
            patch.object(self.lab, "datadog_search", return_value={"data": [forbidden]}),
            self.assertRaisesRegex(validation.ValidationError, "Runtime task reported an error"),
        ):
            self.lab.task_telemetry("resources_task", "2026-12-04T00:01:00+00:00")
        unremapped = event("unremapped-error", "2026-12-04T00:02:00+00:00", "info", "A task operation failed")
        unremapped["attributes"]["attributes"]["level"] = "ERROR"
        with (
            patch.object(self.lab, "datadog_search", return_value={"data": [unremapped]}),
            self.assertRaisesRegex(validation.ValidationError, "Runtime task reported an error"),
        ):
            self.lab.task_telemetry("resources_task", "2026-12-04T00:01:00+00:00")

    def test_diagnostic_telemetry_retains_independently_proven_environment_issues(self):
        self.lab.state["control_plane_id"] = "abc123"
        source = (self.lab.rg(self.lab.sub_a, "unrelated-deleted") + "/providers/microsoft.web/sites/stale").lower()
        emitted = "2026-12-04T00:02:00+00:00"
        event = {
            "id": "event",
            "attributes": {
                "status": "info",
                "message": "Failed to get diagnostic settings for resource " + source,
                "attributes": {
                    "execution_id": "execution",
                    "time": emitted,
                    "level": "ERROR",
                    "exc_info": "(ResourceGroupNotFound) unrelated group is absent",
                },
            },
        }
        with (
            patch.object(self.lab, "datadog_search", return_value={"data": [event]}),
            patch.object(self.lab, "cache", return_value={self.lab.sub_a: {"eastus": {source: {"include": False}}}}),
            patch.object(self.lab, "exists", return_value=False) as absence,
        ):
            records = self.lab.task_telemetry("diagnostic_settings_task", "2026-12-04T00:01:00+00:00")
        absence.assert_called_once_with(source)
        self.assertEqual(records[0]["environment_issue"], "independently_absent_excluded_source")
        proof = next(
            value for key, value in self.lab.state["evidence"].items() if key.startswith("runtime-environment")
        )
        issue = proof["issues"][0]
        self.assertEqual(issue["resource_id"], source)
        self.assertEqual(issue["emitted_level"], "ERROR")
        self.assertEqual(issue["ingestion_status"], "info")
        self.assertIn("absence_observed_at", issue)
        self.assertEqual(self.lab.state.get("operations", []), [])

    def test_absent_source_classification_requires_exclusion_independent_absence_and_unowned_scope(self):
        outside = (self.lab.rg(self.lab.sub_a, "unrelated-deleted") + "/providers/microsoft.web/sites/stale").lower()
        owned = self.lab.group_ids()[0] + "/providers/microsoft.web/sites/stale"
        cases = [
            (owned, {"include": False}, False, False, "(ResourceNotFound)"),
            (outside, {"include": True}, False, False, "(ResourceNotFound)"),
            (outside, None, False, False, "(ResourceNotFound)"),
            (outside, {"include": False}, True, False, "(ResourceNotFound)"),
            (outside, {"include": False}, False, True, "(ResourceNotFound)"),
            (outside, {"include": False}, False, False, "(Forbidden) ResourceNotFound"),
            (outside, {"include": False}, False, False, "AuthorizationFailed ResourceNotFound"),
            (
                outside.replace(self.lab.sub_a, "unconfigured-sub"),
                {"include": False},
                False,
                False,
                "(ResourceNotFound)",
            ),
        ]
        for source, metadata, exists, known, details in cases:
            with self.subTest(source=source, metadata=metadata, exists=exists, known=known, details=details):
                self.lab.state["sources"] = {source: {"kind": "global"}} if known else {}
                resources = {self.lab.sub_a: {"eastus": {source: metadata} if metadata is not None else {}}}
                with (
                    patch.object(self.lab, "cache", return_value=resources),
                    patch.object(self.lab, "exists", return_value=exists),
                ):
                    self.assertIsNone(
                        self.lab.known_environment_issue(
                            "diagnostic_settings_task",
                            "Failed to get diagnostic settings for resource " + source,
                            details,
                        )
                    )
        self.lab.state["sources"] = {}
        with (
            patch.object(self.lab, "cache", return_value={self.lab.sub_a: {"eastus": {outside: {"include": False}}}}),
            patch.object(self.lab, "exists", side_effect=validation.CLIError("forbidden")),
            self.assertRaises(validation.CLIError),
        ):
            self.lab.known_environment_issue(
                "diagnostic_settings_task",
                "Failed to get diagnostic settings for resource " + outside,
                "(ResourceNotFound)",
            )

    def test_notification_issue_classification_never_accepts_azure_permission_errors(self):
        message = "Error while sending event to Datadog: HTTP 403 This organization is not enabled for the v1 events API. Submit events with POST /api/v2/events instead."
        result = self.lab.known_environment_issue("diagnostic_settings_task", message, "None")
        assert result is not None
        self.assertEqual(result["kind"], "datadog_notification_v1_api_disabled")
        for task, text, details in [
            ("resources_task", message, "None"),
            ("diagnostic_settings_task", "HTTP 403", "None"),
            ("diagnostic_settings_task", message, "AuthorizationFailed"),
            ("diagnostic_settings_task", message + " AuthorizationFailed", "None"),
            ("diagnostic_settings_task", message, "(Forbidden)"),
            ("diagnostic_settings_task", message, "status_code: 403"),
        ]:
            with self.subTest(task=task, text=text, details=details):
                self.assertIsNone(self.lab.known_environment_issue(task, text, details))

    def controlled_job_fixture(self):
        target = (
            self.lab.rg(self.lab.sub_b, self.config["control_plane_group"])
            + "/providers/Microsoft.App/jobs/resources-task-123456abcdef"
        )
        self.lab.state.update(
            tasks={"resources_task": target},
            paused=True,
            control_plane_id="123456abcdef",
            runtime_principals={target: "recorded-principal"},
        )
        self.lab.state["evidence"]["staged-candidate"] = {"artifacts": copy.deepcopy(self.lab.config["candidate"])}
        resource = {
            "id": target,
            "identity": {"type": "SystemAssigned", "principalId": "recorded-principal"},
            "properties": {
                "configuration": {"triggerType": "Manual"},
                "provisioningState": "Succeeded",
                "template": {
                    "containers": [
                        {
                            "name": "resources-task",
                            "image": self.lab.config["candidate"]["images"]["resources_task"],
                            "env": [{"name": "DD_API_KEY", "value": "RUNTIME_SECRET_CANARY"}],
                        }
                    ]
                },
            },
        }
        name = target.rsplit("/", 1)[1] + "-owned"
        execution = {
            "id": target + "/executions/" + name,
            "name": name,
            "properties": {"status": "Succeeded", "template": copy.deepcopy(resource["properties"]["template"])},
        }
        calls = []

        def az(args):
            calls.append(args)
            if args[:2] == ["resource", "show"]:
                self.assertEqual(args[-1], target)
                return copy.deepcopy(resource)
            self.assertEqual(args[:3], ["containerapp", "job", "start"])
            return {"id": execution["id"], "name": execution["name"]}

        self.lab.az = az
        self.lab.wait_for_quiescence = Mock()
        self.lab.task_telemetry = Mock(return_value=[{"execution_id": "runtime-id", "event_id": "event"}])
        return resource, execution, calls

    def test_controlled_job_waits_for_the_exact_execution_to_succeed(self):
        _, execution, _ = self.controlled_job_fixture()
        running = copy.deepcopy(execution)
        running["properties"]["status"] = "Running"
        executions = [
            [
                {"name": "other-execution", "properties": {"status": "Succeeded"}},
                running,
            ],
            [execution],
        ]
        outcomes = []

        def wait(probe, seconds):
            outcomes.extend([probe(), probe()])
            self.assertTrue(outcomes[-1])

        with (
            patch.object(self.lab, "wait_for_quiescence"),
            patch.object(self.lab, "job_executions", side_effect=executions),
            patch.object(
                self.lab,
                "task_telemetry",
                return_value=[{"execution_id": "runtime-id", "event_id": "event"}],
            ),
            patch.object(self.lab, "wait", side_effect=wait),
        ):
            self.lab.run_task_once("resources_task", "candidate-discovery", phase="candidate")
        self.assertEqual(outcomes, [False, True])
        self.assertTrue(self.lab.state["paused"])
        self.assertTrue(any(key.startswith("task-barrier-") for key in self.lab.state["evidence"]))
        receipt = next(value for key, value in self.lab.state["evidence"].items() if key.startswith("task-barrier-"))
        self.assertEqual(receipt["runtime_artifact"]["phase"], "candidate")
        self.assertEqual(receipt["runtime_artifact"]["principal_id"], "recorded-principal")
        self.assertEqual(
            receipt["execution_artifact"]["image"], self.lab.config["candidate"]["images"]["resources_task"]
        )
        self.assertEqual(receipt["execution_artifact"]["id"], execution["id"])
        self.assertNotIn("RUNTIME_SECRET_CANARY", self.lab.path.read_text())

    def test_controlled_job_requires_the_intended_phase_staging_before_start(self):
        _, _, calls = self.controlled_job_fixture()
        self.lab.state["evidence"].pop("staged-candidate")
        with self.assertRaisesRegex(validation.ValidationError, "phase's complete staging"):
            self.lab.run_task_once("resources_task", "candidate-discovery", phase="candidate")
        self.assertEqual(calls, [])
        self.assertEqual(self.lab.state["operations"], [])

    def test_controlled_job_rejects_definition_drift_before_any_start(self):
        for fault in ("image", "principal", "identity-type", "command", "init-container", "schedule", "scope"):
            with self.subTest(fault=fault):
                resource, _, calls = self.controlled_job_fixture()
                self.lab.state["operations"] = []
                if fault == "image":
                    resource["properties"]["template"]["containers"][0]["image"] = (
                        "foreign.azurecr.io/task@sha256:" + "f" * 64
                    )
                elif fault == "principal":
                    resource["identity"]["principalId"] = "foreign-principal"
                elif fault == "identity-type":
                    resource["identity"]["type"] = "SystemAssigned,UserAssigned"
                elif fault == "command":
                    resource["properties"]["template"]["containers"][0]["command"] = [
                        "sh",
                        "-c",
                        "COMMAND_SECRET_CANARY",
                    ]
                elif fault == "init-container":
                    resource["properties"]["template"]["initContainers"] = [{"name": "foreign"}]
                elif fault == "schedule":
                    resource["properties"]["configuration"]["triggerType"] = "Schedule"
                else:
                    resource["id"] = "/foreign/task"
                with self.assertRaises(validation.ValidationError):
                    self.lab.run_task_once("resources_task", "candidate-discovery", phase="candidate")
                self.assertFalse(any(args[:3] == ["containerapp", "job", "start"] for args in calls))
                self.assertEqual(self.lab.state["operations"], [])
                self.assertNotIn("COMMAND_SECRET_CANARY", self.lab.path.read_text())

    def test_successful_controlled_execution_must_match_the_staged_image_and_scope(self):
        for fault in ("image", "template", "scope", "container", "entrypoint", "mount", "working-dir", "duplicate"):
            with self.subTest(fault=fault):
                _, execution, _ = self.controlled_job_fixture()
                if fault == "image":
                    execution["properties"]["template"]["containers"][0]["image"] = (
                        "foreign.azurecr.io/task@sha256:" + "e" * 64
                    )
                elif fault == "template":
                    execution["properties"].pop("template")
                elif fault == "scope":
                    execution["id"] = "/foreign/executions/" + execution["name"]
                elif fault == "container":
                    execution["properties"]["template"]["containers"][0]["name"] = "foreign-container"
                elif fault == "entrypoint":
                    execution["properties"]["template"]["containers"][0]["args"] = ["UNEXPECTED_SECRET_CANARY"]
                elif fault == "mount":
                    execution["properties"]["template"]["containers"][0]["volumeMounts"] = [
                        {"name": "override", "mountPath": "/app/tasks"}
                    ]
                elif fault == "working-dir":
                    execution["properties"]["template"]["containers"][0]["workingDir"] = "/foreign/code"
                observed = [execution, copy.deepcopy(execution)] if fault == "duplicate" else [execution]
                self.lab.job_executions = Mock(return_value=observed)
                with self.assertRaises(validation.ValidationError):
                    self.lab.run_task_once("resources_task", "candidate-discovery", phase="candidate")
                self.assertFalse(any(key.startswith("task-barrier-") for key in self.lab.state["evidence"]))
                self.assertNotIn("UNEXPECTED_SECRET_CANARY", self.lab.path.read_text())

    def test_controlled_job_rechecks_its_definition_after_completion(self):
        resource, execution, _ = self.controlled_job_fixture()
        self.lab.job_executions = Mock(return_value=[execution])

        def wait(probe, seconds):
            self.assertTrue(probe())
            resource["identity"]["principalId"] = "changed-after-execution"

        self.lab.wait = wait
        with self.assertRaisesRegex(validation.ValidationError, "managed identity changed"):
            self.lab.run_task_once("resources_task", "candidate-discovery", phase="candidate")
        self.assertFalse(any(key.startswith("task-barrier-") for key in self.lab.state["evidence"]))

    def controlled_function_fixture(self):
        self.lab.config["mode"] = "fa"
        self.lab.config["candidate"]["zips"] = {"resources_task": {"sha256": "a" * 64}}
        target = (
            self.lab.rg(self.lab.sub_b, self.config["control_plane_group"])
            + "/providers/Microsoft.Web/sites/resources-task-123456abcdef"
        )
        self.lab.state.update(
            control_plane_id="123456abcdef",
            tasks={"resources_task": target},
            runtime_principals={target: "fa-principal"},
            paused=True,
        )
        self.lab.state["evidence"]["staged-candidate"] = {"artifacts": copy.deepcopy(self.lab.config["candidate"])}
        resource = {
            "id": target,
            "identity": {"type": "SystemAssigned", "principalId": "fa-principal"},
            "properties": {"state": "Stopped"},
        }
        events = []

        def az(args):
            if args[:2] == ["resource", "show"]:
                return copy.deepcopy(resource)
            self.assertEqual(args[0], "functionapp")
            self.assertIn(args[1], ("start", "stop"))
            resource["properties"]["state"] = "Running" if args[1] == "start" else "Stopped"
            events.append(args[1])
            return {}

        self.lab.az = az
        self.lab.wait_for_quiescence = Mock()
        self.lab.task_telemetry = Mock(return_value=[{"execution_id": "actual-fa-runtime", "event_id": "fa-event"}])
        self.lab.drain_function = Mock(side_effect=lambda task: events.append("drain"))
        self.lab.artifact = Mock(return_value=self.root / "observed.zip")

        def observe(task_id, task, package):
            self.assertEqual(task_id, target)
            self.assertEqual(task, "resources_task")
            self.assertEqual(resource["properties"]["state"], "Stopped")
            self.assertTrue(self.lab.state["paused"])
            events.append("bytes")
            return {
                "id": task_id,
                "package_sha256": self.lab.config["candidate"]["zips"][task]["sha256"],
                "task_py_sha256": "a" * 64,
                "paused": True,
            }

        self.lab.verify_function_bytes = Mock(side_effect=observe)
        self.lab.wait = lambda probe, seconds: self.assertTrue(probe())
        return events

    def test_controlled_function_binds_bytes_and_identity_before_start_and_after_drain(self):
        events = self.controlled_function_fixture()
        self.lab.run_task_once("resources_task", "candidate-discovery", phase="candidate")
        self.assertEqual(events, ["bytes", "start", "drain", "stop", "bytes"])
        receipt = next(value for key, value in self.lab.state["evidence"].items() if key.startswith("task-barrier-"))
        self.assertEqual(receipt["runtime_artifact"]["principal_id"], "fa-principal")
        self.assertEqual(receipt["installed_before"]["package_sha256"], receipt["installed_after"]["package_sha256"])
        self.assertTrue(self.lab.state["paused"])

    def test_controlled_function_cannot_accept_package_drift_before_or_after_execution(self):
        for fail_on in (1, 2):
            with self.subTest(fail_on=fail_on):
                events = self.controlled_function_fixture()
                original = self.lab.verify_function_bytes
                observed = 0

                def changed(task_id, task, package, reader=original, failure_at=fail_on):
                    nonlocal observed
                    observed += 1
                    proof = reader(task_id, task, package)
                    if observed == failure_at:
                        proof["package_sha256"] = "f" * 64
                    return proof

                self.lab.verify_function_bytes = Mock(side_effect=changed)
                with self.assertRaisesRegex(validation.ValidationError, "package"):
                    self.lab.run_task_once("resources_task", "candidate-discovery", phase="candidate")
                self.assertFalse(any(key.startswith("task-barrier-") for key in self.lab.state["evidence"]))
                if fail_on == 1:
                    self.assertNotIn("start", events)

    def test_constraint_preflight_checks_relevant_capacity_not_unrelated_zero_skus(
        self,
    ):
        self.lab.context()

        def az(args):
            if args[:2] == ["rest", "--method"]:
                namespace = "Microsoft.Web" if "Microsoft.Web" in args[args.index("--url") + 1] else "Microsoft.App"
                rows = (
                    [
                        {"name": {"value": "B1"}, "currentValue": 5, "limit": 6},
                        {"name": {"value": "Y1"}, "currentValue": 0, "limit": 0},
                    ]
                    if namespace == "Microsoft.Web"
                    else [
                        {
                            "name": {"value": "ManagedEnvironmentCount"},
                            "currentValue": 15,
                            "limit": 50,
                        }
                    ]
                )
                return {"value": rows}
            if args[:3] == ["policy", "assignment", "list"]:
                return [
                    {
                        "id": "/policy",
                        "parameters": {"secret": "CANARY"},
                        "policyDefinitionId": "/definition",
                    }
                ]
            self.fail(f"Unexpected command: {args}")

        self.lab.az = az
        observations = self.lab.observe_constraints()
        self.assertEqual(observations[self.lab.sub_a]["quotas"]["Microsoft.Web"][1]["limit"], 0)
        self.assertNotIn("CANARY", self.lab.path.read_text())
        self.assertEqual(self.lab.state["operations"], [])

    def test_exhausted_basic_quota_fails_before_any_creation(self):
        self.lab.context()
        self.lab.az = Mock(
            side_effect=[
                {"value": [{"name": {"value": "B1"}, "currentValue": 6, "limit": 6}]},
                {
                    "value": [
                        {
                            "name": {"value": "ManagedEnvironmentCount"},
                            "currentValue": 15,
                            "limit": 50,
                        }
                    ]
                },
            ]
        )
        with self.assertRaisesRegex(validation.ValidationError, "No existing quota headroom for B1"):
            self.lab.observe_constraints()
        self.assertEqual(self.lab.state["operations"], [])

    def test_subscription_and_group_case_aliases_are_rejected(self):
        config = copy.deepcopy(self.config)
        subscription = "abcdefab-cdef-abcd-efab-cdefabcdefab"
        config["subscriptions"] = [subscription, subscription.upper()]
        with self.assertRaisesRegex(validation.ValidationError, "distinct"):
            validation.validate_config(config)
        config["subscriptions"] = [subscription.upper()]
        validation.validate_config(config)
        self.assertEqual(config["subscriptions"], [subscription])
        config["fixture_groups"] = ["same-group", "SAME-GROUP"]
        with self.assertRaisesRegex(validation.ValidationError, "distinct"):
            validation.validate_config(config)

    def scenario_observation_fixture(self, scenario="upgrade"):
        self.lab.config["scenario"] = scenario
        if scenario == "recovery":
            self.lab.config["recovery"] = copy.deepcopy(self.lab.config["candidate"])
        self.lab.state.update(paused=True, phase="recovery-observed" if scenario == "recovery" else "delivery-observed")
        self.lab.state["evidence"] = {
            "bootstrap-artifacts-baseline": {"observation_complete": True},
            "bootstrap-console-baseline": {"artifact_permission_denial_observed": True, "available": True},
            "bootstrap-registry-resolution": {"complete": True},
            "periodic-candidate-artifacts": {"complete": True},
            "mixed-case-environment": {"state": "Succeeded"},
            "grants-baseline": {
                "schema": 2,
                "identities": [{"resource_id": "/owned/task", "principal_id": "existing"}],
            },
        }
        evidence = self.lab.state["evidence"]
        evidence["staged-baseline"] = {"artifacts": copy.deepcopy(self.lab.config["baseline"])}
        evidence["grants-acceptance"] = copy.deepcopy(evidence["grants-baseline"])
        for label in ("provider-excluded", "provider-reincluded", "mixed-case-tag-excluded", "mixed-case-reincluded"):
            evidence["filter-result-" + label] = {"completed": True}
        phases = ["baseline", "candidate", "late", "filters-reincluded"]
        if scenario == "fresh":
            evidence.update(
                {
                    "fresh-initial-run": {"observed_before_periodic_writers": True},
                    "bootstrap-artifacts-candidate": {"observation_complete": True},
                    "bootstrap-console-candidate": {"artifact_permission_denial_observed": True, "available": True},
                }
            )
        if scenario == "recovery":
            phases.append("recovery")
            evidence.update(
                {
                    "recovery-observed": {"discovery_then_scaling_then_diagnostics": True},
                    "exports-stopped": {"stopped_at": "observed-cutoff"},
                    "drain-accepted": {"observation": "actual-cursor-proof"},
                    "delayed-buffer-rehearsal": {"datadog_event_ids": ["delayed-event"]},
                }
            )
        for phase in phases:
            evidence["delivery-" + phase] = {
                "complete": True,
                "run_id": self.lab.run_id,
                "config_digest": self.lab.state["config_digest"],
            }
        for phase in ["baseline", "filters-reincluded", *(["recovery"] if scenario == "recovery" else [])]:
            evidence["forwarder-artifacts-" + phase] = {"complete": True}
        for phase in ["candidate", *(["recovery"] if scenario == "recovery" else [])]:
            evidence["staged-" + phase] = {"artifacts": copy.deepcopy(self.lab.config[phase])}
            evidence["qa-" + phase] = {"complete": True, "source_revision": self.lab.config[phase]["revision"]}
        return evidence

    def test_completed_scenario_freezes_its_observations_without_claiming_release_or_teardown(self):
        for scenario in ("upgrade", "fresh", "recovery"):
            with self.subTest(scenario=scenario):
                evidence = self.scenario_observation_fixture(scenario)
                self.lab.complete_scenario_observations()
                proof = self.lab.state["evidence"]["scenario-observations"]
                self.assertTrue(proof["complete"])
                self.assertEqual(proof["scenario"], scenario)
                self.assertFalse(proof["release_ready"])
                self.assertFalse(proof["teardown_verified"])
                self.assertFalse(proof["native_first_bootstrap_candidate_distribution_proven"])
                self.assertFalse(proof["mutable_image_runtime_pull_digest_proven"])
                self.assertNotIn("scenario-observations", proof["receipts"])
                evidence["delivery-candidate"]["complete"] = False
                self.assertTrue(proof["receipts"]["delivery-candidate"]["complete"])

    def test_incomplete_scenario_observations_invalidate_an_earlier_success(self):
        for missing in (
            "bootstrap-artifacts-baseline",
            "bootstrap-console-baseline",
            "bootstrap-registry-resolution",
            "periodic-candidate-artifacts",
            "mixed-case-environment",
            "filter-result-provider-excluded",
            "filter-result-mixed-case-reincluded",
            "delivery-baseline",
            "delivery-late",
            "forwarder-artifacts-filters-reincluded",
            "qa-candidate",
        ):
            with self.subTest(missing=missing):
                evidence = self.scenario_observation_fixture()
                self.lab.complete_scenario_observations()
                evidence.pop(missing)
                with self.assertRaisesRegex(validation.ValidationError, "observation is incomplete"):
                    self.lab.complete_scenario_observations()
                self.assertFalse(evidence["scenario-observations"]["complete"])

    def test_scenario_rejects_foreign_delivery_changed_grants_and_wrong_artifact_provenance(self):
        for fault in ("run", "config", "grant", "staged", "qa"):
            with self.subTest(fault=fault):
                evidence = self.scenario_observation_fixture()
                if fault in {"run", "config"}:
                    evidence["delivery-late"]["run_id" if fault == "run" else "config_digest"] = "foreign"
                elif fault == "grant":
                    evidence["grants-acceptance"]["identities"][0]["principal_id"] = "changed"
                elif fault == "staged":
                    evidence["staged-candidate"]["artifacts"]["revision"] = "different"
                else:
                    evidence["qa-candidate"]["source_revision"] = "different"
                with self.assertRaises(validation.ValidationError):
                    self.lab.complete_scenario_observations()
                self.assertFalse(evidence["scenario-observations"]["complete"])

    def test_fresh_and_recovery_require_their_own_initialization_and_drain_observations(self):
        for scenario, missing in (
            ("fresh", "fresh-initial-run"),
            ("fresh", "bootstrap-console-candidate"),
            ("recovery", "drain-accepted"),
            ("recovery", "delayed-buffer-rehearsal"),
            ("recovery", "qa-recovery"),
            ("recovery", "forwarder-artifacts-recovery"),
        ):
            with self.subTest(scenario=scenario, missing=missing):
                evidence = self.scenario_observation_fixture(scenario)
                evidence.pop(missing)
                with self.assertRaises(validation.ValidationError):
                    self.lab.complete_scenario_observations()
                self.assertFalse(evidence["scenario-observations"]["complete"])

    def test_scenario_completion_requires_the_final_paused_boundary(self):
        for fault in ("running", "phase"):
            with self.subTest(fault=fault):
                evidence = self.scenario_observation_fixture()
                if fault == "running":
                    self.lab.state["paused"] = False
                else:
                    self.lab.state["phase"] = "candidate-transition"
                with self.assertRaisesRegex(validation.ValidationError, "final paused"):
                    self.lab.complete_scenario_observations()
                self.assertFalse(evidence["scenario-observations"]["complete"])

    def bootstrap_registry_fixture(self):
        self.lab.state["paused"] = True
        self.lab.state["evidence"]["bootstrap-artifacts-baseline"] = {"observation_complete": True}
        registry = self.lab.config.get("bootstrap_registry", validation.DEFAULT_BOOTSTRAP_REGISTRY)
        host, _, prefix = registry.partition("/")
        manifests = {}
        mode: dict[str, str | None] = {"fault": None}
        for component in (
            "deployer-caj",
            "deployer",
            "forwarder",
            "resources-task",
            "scaling-task",
            "diagnostic-settings-task",
        ):
            payload = json.dumps(
                {
                    "schemaVersion": 2,
                    "mediaType": "application/vnd.oci.image.index.v1+json",
                    "annotations": {"component": component},
                    "manifests": [],
                }
            ).encode()
            observed = "sha256:" + hashlib.sha256(payload).hexdigest()
            url = "https://" + host + "/v2/" + (prefix + "/" if prefix else "") + component + "/manifests/latest"
            manifests[url] = payload
            task = component.replace("-", "_")
            if task in validation.TASKS:
                self.lab.config["baseline"]["images"][task] = registry + "/" + component + "@" + observed

        def read(request, *, timeout):
            self.assertEqual(timeout, 30)
            self.assertEqual(set(key.lower() for key in request.headers), {"accept"})
            if mode["fault"] == "transport":
                raise urllib.error.URLError("RAW_RESPONSE_SECRET_CANARY")
            payload = manifests[request.full_url]
            if mode["fault"] == "shape":
                payload = b"[]"
            if mode["fault"] == "schema":
                payload = b'{"schemaVersion":1}'
            observed = "sha256:" + hashlib.sha256(payload).hexdigest()
            response = Mock()
            response.__enter__ = Mock(return_value=response)
            response.__exit__ = Mock(return_value=None)
            response.read.return_value = payload
            response.headers = {
                "Docker-Content-Digest": observed if mode["fault"] != "digest" else "sha256:" + "0" * 64
            }
            return response

        return read, mode

    def test_bootstrap_registry_resolves_five_anonymous_manifests_without_claiming_a_runtime_pull(self):
        read, _ = self.bootstrap_registry_fixture()
        with patch("urllib.request.urlopen", side_effect=read) as fetch:
            self.lab.capture_bootstrap_registry()
        proof = self.lab.state["evidence"]["bootstrap-registry-resolution"]
        self.assertTrue(proof["complete"])
        self.assertEqual(fetch.call_count, 5)
        self.assertEqual(len(proof["images"]), 5)
        self.assertFalse(proof["runtime_pull_digest_proven"])
        self.assertEqual(proof["run_id"], self.lab.run_id)
        self.assertEqual(self.lab.state["operations"], [])

    def test_bootstrap_registry_invalidates_success_when_a_task_tag_differs_from_the_sealed_baseline(self):
        read, _ = self.bootstrap_registry_fixture()
        with patch("urllib.request.urlopen", side_effect=read):
            self.lab.capture_bootstrap_registry()
            self.lab.config["baseline"]["images"]["resources_task"] += "changed"
            with self.assertRaisesRegex(validation.ValidationError, "differs from the sealed"):
                self.lab.capture_bootstrap_registry()
        self.assertFalse(self.lab.state["evidence"]["bootstrap-registry-resolution"]["complete"])

    def test_bootstrap_registry_rejects_corrupt_manifests_and_redacts_transport_errors(self):
        read, mode = self.bootstrap_registry_fixture()
        for fault in ("digest", "shape", "schema", "transport"):
            with self.subTest(fault=fault), patch("urllib.request.urlopen", side_effect=read):
                mode["fault"] = fault
                with self.assertRaises(validation.ValidationError) as raised:
                    self.lab.capture_bootstrap_registry()
                self.assertNotIn("RAW_RESPONSE_SECRET_CANARY", str(raised.exception))
                self.assertFalse(self.lab.state["evidence"]["bootstrap-registry-resolution"]["complete"])

    def test_bootstrap_registry_requires_paused_writers_and_completed_bootstrap_metadata(self):
        for fault in ("running", "missing", "incomplete"):
            with self.subTest(fault=fault), patch("urllib.request.urlopen") as fetch:
                self.bootstrap_registry_fixture()
                if fault == "running":
                    self.lab.state["paused"] = False
                elif fault == "missing":
                    self.lab.state["evidence"].pop("bootstrap-artifacts-baseline")
                else:
                    self.lab.state["evidence"]["bootstrap-artifacts-baseline"]["observation_complete"] = False
                with self.assertRaisesRegex(validation.ValidationError, "completed bootstrap metadata"):
                    self.lab.capture_bootstrap_registry()
                fetch.assert_not_called()

    def test_bootstrap_registry_uses_the_fa_installer_deployer_reference(self):
        read, _ = self.bootstrap_registry_fixture()
        self.lab.config["mode"] = "fa"
        with patch("urllib.request.urlopen", side_effect=read):
            self.lab.capture_bootstrap_registry()
        references = [row["reference"] for row in self.lab.state["evidence"]["bootstrap-registry-resolution"]["images"]]
        self.assertTrue(any(reference.endswith("/deployer:latest") for reference in references))
        self.assertFalse(any(reference.endswith("/deployer-caj:latest") for reference in references))

    def test_bootstrap_registry_handles_anonymous_bearer_challenges_without_persisting_or_redirecting_tokens(self):
        read, _ = self.bootstrap_registry_fixture()
        registry = self.lab.config.get("bootstrap_registry", validation.DEFAULT_BOOTSTRAP_REGISTRY)
        host = registry.split("/", 1)[0]
        tokens = []

        def fetch(request, *, timeout):
            if "/oauth2/token?" in request.full_url:
                self.assertIsNone(request.get_header("Authorization"))
                query = urllib.parse.parse_qs(urllib.parse.urlsplit(request.full_url).query)
                self.assertEqual(query["service"], [host])
                self.assertTrue(query["scope"][0].startswith("repository:"))
                self.assertTrue(query["scope"][0].endswith(":pull"))
                response = Mock()
                response.__enter__ = Mock(return_value=response)
                response.__exit__ = Mock(return_value=None)
                response.read.return_value = b'{"access_token":"ANONYMOUS_BEARER_CANARY"}'
                return response
            if request.get_header("Authorization") is None:
                repository = request.full_url.split("/v2/", 1)[1].rsplit("/manifests/", 1)[0]
                headers = Message()
                headers["WWW-Authenticate"] = (
                    f'Bearer realm="https://{host}/oauth2/token",service="{host}",scope="repository:{repository}:pull"'
                )
                raise urllib.error.HTTPError(request.full_url, 401, "challenge", headers, None)
            tokens.append(request.get_header("Authorization"))
            self.assertNotIn("Authorization", request.headers)
            self.assertEqual(request.unredirected_hdrs["Authorization"], "Bearer ANONYMOUS_BEARER_CANARY")
            return read(request, timeout=timeout)

        with patch("urllib.request.urlopen", side_effect=fetch) as fetched:
            self.lab.capture_bootstrap_registry()
        self.assertEqual(fetched.call_count, 15)
        self.assertEqual(len(tokens), 5)
        self.assertTrue(self.lab.state["evidence"]["bootstrap-registry-resolution"]["complete"])
        self.assertNotIn("ANONYMOUS_BEARER_CANARY", self.lab.path.read_text())

    def test_bootstrap_registry_rejects_untrusted_realms_services_and_scopes_before_requesting_a_token(self):
        registry = self.lab.config.get("bootstrap_registry", validation.DEFAULT_BOOTSTRAP_REGISTRY)
        host, _, prefix = registry.partition("/")
        scope = "repository:" + (prefix + "/" if prefix else "") + "deployer-caj:pull"
        for fault in ("realm", "service", "scope", "basic"):
            with self.subTest(fault=fault):
                self.bootstrap_registry_fixture()
                realm = (
                    "https://foreign.example/oauth2/token" if fault == "realm" else "https://" + host + "/oauth2/token"
                )
                service = "foreign.example" if fault == "service" else host
                requested = "repository:foreign:push,pull" if fault == "scope" else scope
                kind = "Basic" if fault == "basic" else "Bearer"
                headers = Message()
                headers["WWW-Authenticate"] = f'{kind} realm="{realm}",service="{service}",scope="{requested}"'
                error = urllib.error.HTTPError("https://" + host, 401, "challenge", headers, None)
                with (
                    patch("urllib.request.urlopen", side_effect=error) as fetched,
                    self.assertRaisesRegex(validation.ValidationError, "Untrusted anonymous registry challenge"),
                ):
                    self.lab.capture_bootstrap_registry()
                fetched.assert_called_once()
                self.assertFalse(self.lab.state["evidence"]["bootstrap-registry-resolution"]["complete"])

    def test_bootstrap_registry_rejects_missing_malformed_and_oversized_anonymous_tokens(self):
        registry = self.lab.config.get("bootstrap_registry", validation.DEFAULT_BOOTSTRAP_REGISTRY)
        host = registry.split("/", 1)[0]
        headers = Message()
        headers["WWW-Authenticate"] = f'Bearer realm="https://{host}/oauth2/token",service="{host}"'
        for payload in (b"{}", b"[]", b'{"token":"bad\\r\\nvalue"}', b"x" * 65537):
            with self.subTest(size=len(payload)):
                self.bootstrap_registry_fixture()
                response = Mock()
                response.__enter__ = Mock(return_value=response)
                response.__exit__ = Mock(return_value=None)
                response.read.return_value = payload
                with (
                    patch(
                        "urllib.request.urlopen",
                        side_effect=[
                            urllib.error.HTTPError("https://" + host, 401, "challenge", headers, None),
                            response,
                        ],
                    ) as fetched,
                    self.assertRaises(validation.ValidationError),
                ):
                    self.lab.capture_bootstrap_registry()
                self.assertEqual(fetched.call_count, 2)
                self.assertFalse(self.lab.state["evidence"]["bootstrap-registry-resolution"]["complete"])

    def periodic_artifact_fixture(self):
        resource, execution, _ = self.controlled_job_fixture()
        resources = {}
        executions = {}
        for task in validation.TASKS:
            name = "diag-settings-task" if task == "diagnostic_settings_task" else task.replace("_", "-")
            target = resource["id"].rsplit("/", 1)[0] + "/" + name + "-123456abcdef"
            job = copy.deepcopy(resource)
            job["id"] = target
            job["properties"]["template"]["containers"][0].update(
                name=name, image=self.lab.config["candidate"]["images"][task]
            )
            completed = copy.deepcopy(execution)
            completed.update(name=target.rsplit("/", 1)[1] + "-scheduled")
            completed["id"] = target + "/executions/" + completed["name"]
            completed["properties"].update(
                startTime="2026-12-04T01:00:00Z", template=copy.deepcopy(job["properties"]["template"])
            )
            self.lab.state["tasks"][task] = target
            self.lab.state["runtime_principals"][target] = "recorded-principal"
            resources[target.lower()] = job
            executions[target.lower()] = [completed]
        self.lab.state["evidence"]["periodic-candidate-window"] = {
            "started_at": "2026-12-04T00:00:00+00:00",
            "run_id": self.lab.run_id,
            "config_digest": self.lab.state["config_digest"],
        }
        self.lab.az = lambda args: copy.deepcopy(resources[args[-1].lower()])
        self.lab.job_executions = Mock(side_effect=lambda target: copy.deepcopy(executions[target.lower()]))
        return resources, executions

    def test_periodic_pause_finishes_running_executions_without_stopping_them(self):
        self.lab.context()
        resources, executions = self.periodic_artifact_fixture()
        group = self.lab.rg(self.lab.sub_b, self.config["control_plane_group"])
        self.lab.state["groups"][group] = {}
        for job in resources.values():
            job["properties"]["configuration"]["triggerType"] = "Schedule"
        for rows in executions.values():
            rows[0]["properties"]["status"] = "Running"
        commands = []

        def mutate(label, target, args):
            commands.append(args)
            self.assertEqual(args[:3], ["rest", "--method", "patch"])
            body = json.loads(Path(args[-1][1:]).read_text())
            resources[target.lower()]["properties"]["configuration"] = body["properties"]["configuration"]

        def wait(probe, seconds):
            self.assertEqual(seconds, self.lab.config["deadlines"]["provision"])
            self.assertFalse(probe())
            for target, rows in executions.items():
                if resources[target]["properties"]["configuration"]["triggerType"] == "Manual":
                    rows[0]["properties"]["status"] = "Succeeded"
            self.assertTrue(probe())

        with (
            patch.object(
                self.lab,
                "az",
                side_effect=lambda args: copy.deepcopy(resources[urllib.parse.urlsplit(args[-1]).path.lower()]),
            ),
            patch.object(self.lab, "group_owned", return_value=True),
            patch.object(self.lab, "mutate", side_effect=mutate),
            patch.object(self.lab, "wait", side_effect=wait),
        ):
            self.lab.pause(finish_running=True)
        self.assertTrue(self.lab.state["paused"])
        self.assertEqual(len(commands), len(validation.TASKS))
        self.lab.capture_periodic_artifacts()
        self.assertTrue(self.lab.state["evidence"]["periodic-candidate-artifacts"]["complete"])
        assert isinstance(self.lab.wait_for_quiescence, Mock)
        self.lab.wait_for_quiescence.assert_called()

    def test_default_pause_still_stops_running_executions(self):
        self.lab.context()
        resources, executions = self.periodic_artifact_fixture()
        group = self.lab.rg(self.lab.sub_b, self.config["control_plane_group"])
        self.lab.state["groups"][group] = {}
        for rows in executions.values():
            rows[0]["properties"]["status"] = "Running"
        stops = []

        def mutate(label, target, args):
            if args[:3] == ["containerapp", "job", "stop"]:
                stops.append(target)
                executions[target.lower()][0]["properties"]["status"] = "Stopped"

        with (
            patch.object(
                self.lab,
                "az",
                side_effect=lambda args: copy.deepcopy(resources[urllib.parse.urlsplit(args[-1]).path.lower()]),
            ),
            patch.object(self.lab, "group_owned", return_value=True),
            patch.object(self.lab, "mutate", side_effect=mutate),
            patch.object(
                self.lab,
                "wait",
                side_effect=lambda probe, seconds: self.assertTrue(probe()),
            ),
        ):
            self.lab.pause()
        self.assertEqual(set(stops), set(self.lab.state["tasks"].values()))
        self.assertTrue(self.lab.state["paused"])
        with self.assertRaisesRegex(validation.ValidationError, "successful terminal evidence"):
            self.lab.capture_periodic_artifacts()
        self.assertFalse(self.lab.state["evidence"]["periodic-candidate-artifacts"]["complete"])

    def test_periodic_pause_timeout_keeps_writers_unqualified(self):
        self.lab.context()
        resources, executions = self.periodic_artifact_fixture()
        group = self.lab.rg(self.lab.sub_b, self.config["control_plane_group"])
        self.lab.state["groups"][group] = {}
        for rows in executions.values():
            rows[0]["properties"]["status"] = "Running"

        def timeout(probe, seconds):
            self.assertEqual(seconds, self.lab.config["deadlines"]["provision"])
            self.assertFalse(probe())
            raise validation.ValidationError("Bounded wait expired")

        with (
            patch.object(
                self.lab,
                "az",
                side_effect=lambda args: copy.deepcopy(resources[urllib.parse.urlsplit(args[-1]).path.lower()]),
            ),
            patch.object(self.lab, "group_owned", return_value=True),
            patch.object(self.lab, "mutate") as mutate,
            patch.object(self.lab, "wait", side_effect=timeout),
            self.assertRaisesRegex(validation.ValidationError, "Bounded wait expired"),
        ):
            self.lab.pause(finish_running=True)
        self.assertFalse(self.lab.state["paused"])
        self.assertEqual(mutate.call_count, 1)
        self.assertEqual(mutate.call_args.args[2][:3], ["rest", "--method", "patch"])
        with self.assertRaises(validation.ValidationError):
            self.lab.capture_periodic_artifacts()

    def test_verify_finishes_scheduled_executions_before_collecting_periodic_evidence(
        self,
    ):
        self.lab.config["scenario"] = "upgrade"
        self.lab.state["phase"] = "baseline"
        source = self.lab.rg(self.lab.sub_a, "owned") + "/providers/Microsoft.Web/sites/regional"
        self.lab.state["sources"] = {
            source: {
                "subscription": self.lab.sub_a,
                "kind": "regional",
                "host": "origin.example",
            }
        }
        resources = {self.lab.sub_a: {self.config["region"]: {source.lower(): {"include": True}}}}
        assignments = {self.lab.sub_a: {self.config["region"]: {"resources": {source.lower(): "config-id"}}}}
        self.lab.state["evidence"]["assignments-baseline"] = copy.deepcopy(assignments)
        with contextlib.ExitStack() as stack:
            for name in (
                "delivery",
                "stage_tasks",
                "capture_exports",
                "capture_grants",
                "capture_forwarder_artifacts",
                "capture_bootstrap_registry",
                "run_task_once",
                "resume_periodic",
                "traffic_manager",
                "observe_buffers",
            ):
                stack.enter_context(patch.object(self.lab, name))
            pause = stack.enter_context(patch.object(self.lab, "pause"))
            stack.enter_context(patch.object(self.lab, "routes_ready", return_value=True))
            stack.enter_context(
                patch.object(
                    self.lab,
                    "wait",
                    side_effect=lambda probe, seconds: self.assertTrue(probe()),
                )
            )
            stack.enter_context(
                patch.object(
                    self.lab,
                    "cache",
                    side_effect=lambda name: resources if name == "resources.json" else assignments,
                )
            )

            def collect():
                self.assertEqual(pause.call_args.kwargs, {"finish_running": True})
                raise validation.ValidationError("Evidence boundary reached")

            stack.enter_context(patch.object(self.lab, "capture_periodic_artifacts", side_effect=collect))
            with self.assertRaisesRegex(validation.ValidationError, "Evidence boundary reached"):
                self.lab.verify()
            self.assertEqual(pause.call_count, 2)
            self.assertEqual(pause.call_args_list[0].kwargs, {})

    def test_periodic_observation_binds_all_task_artifacts_and_runtime_records_without_values(self):
        _, executions = self.periodic_artifact_fixture()
        for rows in executions.values():
            old = copy.deepcopy(rows[0])
            old["properties"].update(startTime="2026-12-03T23:00:00Z", status="Failed")
            rows.append(old)
        self.lab.capture_periodic_artifacts()
        proof = self.lab.state["evidence"]["periodic-candidate-artifacts"]
        self.assertTrue(proof["complete"])
        self.assertEqual({row["task"] for row in proof["observations"]}, set(validation.TASKS))
        for row in proof["observations"]:
            self.assertEqual(row["runtime_artifact"]["image"], self.lab.config["candidate"]["images"][row["task"]])
            self.assertEqual(len(row["executions"]), 1)
            self.assertTrue(row["runtime_records"])
        self.assertNotIn("RUNTIME_SECRET_CANARY", json.dumps(proof))
        self.assertEqual(self.lab.state["operations"], [])

    def test_periodic_observation_rejects_old_only_failed_foreign_and_wrong_image_executions(self):
        for fault in ("old", "absent", "failed", "stopped", "foreign", "image", "failed-after-success"):
            with self.subTest(fault=fault):
                _, executions = self.periodic_artifact_fixture()
                rows = next(iter(executions.values()))
                if fault == "old":
                    rows[0]["properties"]["startTime"] = "2026-12-03T23:00:00Z"
                elif fault == "absent":
                    rows.clear()
                elif fault in {"failed", "stopped"}:
                    rows[0]["properties"]["status"] = "Failed" if fault == "failed" else "Stopped"
                elif fault == "foreign":
                    rows[0]["id"] = "/foreign/executions/" + rows[0]["name"]
                elif fault == "image":
                    rows[0]["properties"]["template"]["containers"][0]["image"] = "foreign/image:latest"
                else:
                    failed = copy.deepcopy(rows[0])
                    failed["properties"]["status"] = "Failed"
                    rows.append(failed)
                with self.assertRaises(validation.ValidationError):
                    self.lab.capture_periodic_artifacts()
                self.assertFalse(self.lab.state["evidence"]["periodic-candidate-artifacts"]["complete"])

    def test_periodic_observation_invalidates_success_on_runtime_error_or_identity_drift(self):
        resources, _ = self.periodic_artifact_fixture()
        self.lab.capture_periodic_artifacts()
        telemetry = self.lab.task_telemetry
        assert isinstance(telemetry, Mock)
        telemetry.side_effect = validation.ValidationError("Runtime task reported an error")
        with self.assertRaisesRegex(validation.ValidationError, "Runtime task reported"):
            self.lab.capture_periodic_artifacts()
        self.assertFalse(self.lab.state["evidence"]["periodic-candidate-artifacts"]["complete"])
        telemetry.side_effect = None
        next(iter(resources.values()))["identity"]["principalId"] = "changed"
        with self.assertRaisesRegex(validation.ValidationError, "identity changed"):
            self.lab.capture_periodic_artifacts()

    def test_periodic_observation_requires_the_current_run_schedule_window_and_paused_writers(self):
        for fault in ("running", "run", "config", "stage", "missing"):
            with self.subTest(fault=fault):
                self.periodic_artifact_fixture()
                window = self.lab.state["evidence"]["periodic-candidate-window"]
                if fault == "running":
                    self.lab.state["paused"] = False
                elif fault in {"run", "config"}:
                    window["run_id" if fault == "run" else "config_digest"] = "foreign"
                else:
                    self.lab.state["evidence"].pop(
                        "staged-candidate" if fault == "stage" else "periodic-candidate-window"
                    )
                with self.assertRaisesRegex(validation.ValidationError, "candidate schedule window"):
                    self.lab.capture_periodic_artifacts()
                jobs = self.lab.job_executions
                assert isinstance(jobs, Mock)
                jobs.assert_not_called()

    def test_periodic_function_observation_requires_installed_candidate_bytes_and_runtime_telemetry(self):
        self.periodic_artifact_fixture()
        self.lab.config["mode"] = "fa"
        self.lab.config["candidate"]["zips"] = {task: {"sha256": "a" * 64} for task in validation.TASKS}
        self.lab.state["evidence"]["staged-candidate"] = {"artifacts": copy.deepcopy(self.lab.config["candidate"])}
        self.lab.controlled_task_artifact = Mock(side_effect=lambda task, phase: {"id": task, "phase": phase})
        self.lab.artifact = Mock(return_value=self.root / "sealed.zip")
        self.lab.verify_function_bytes = Mock(
            side_effect=lambda target, task, path: {
                "package_sha256": self.lab.config["candidate"]["zips"][task]["sha256"]
            }
        )
        self.lab.capture_periodic_artifacts()
        self.assertTrue(self.lab.state["evidence"]["periodic-candidate-artifacts"]["complete"])
        jobs = self.lab.job_executions
        installed = self.lab.verify_function_bytes
        assert isinstance(jobs, Mock) and isinstance(installed, Mock)
        jobs.assert_not_called()
        installed.side_effect = lambda *args: {"package_sha256": "wrong"}
        with self.assertRaisesRegex(validation.ValidationError, "differs from the candidate"):
            self.lab.capture_periodic_artifacts()
        self.assertFalse(self.lab.state["evidence"]["periodic-candidate-artifacts"]["complete"])

    def test_periodic_resume_cannot_hide_failed_controlled_discovery(self):
        source = self.lab.rg(self.lab.sub_a, "owned") + "/providers/Microsoft.Network/trafficManagerProfiles/global"
        self.lab.state.update(
            phase="baseline",
            sources={source: {"subscription": self.lab.sub_a, "kind": "tm"}},
        )
        with (
            patch.object(self.lab, "delivery"),
            patch.object(self.lab, "pause"),
            patch.object(self.lab, "stage_tasks"),
            patch.object(self.lab, "capture_exports"),
            patch.object(self.lab, "capture_grants"),
            patch.object(self.lab, "capture_forwarder_artifacts"),
            patch.object(self.lab, "capture_bootstrap_registry"),
            patch.object(self.lab, "run_task_once") as run_task,
            patch.object(self.lab, "cache", return_value={}),
            patch.object(self.lab, "resume_periodic") as resume,
            self.assertRaisesRegex(validation.ValidationError, "Controlled discovery did not publish"),
        ):
            self.lab.verify()
        run_task.assert_called_once_with("resources_task", "candidate-discovery", phase="candidate")
        resume.assert_not_called()
        self.assertEqual(self.lab.state["phase"], "candidate-transition")

    def test_interrupted_candidate_switch_cannot_be_retried_as_baseline(self):
        self.lab.state["phase"] = "baseline"
        with (
            patch.object(self.lab, "delivery") as delivery,
            patch.object(self.lab, "pause"),
            patch.object(self.lab, "capture_exports"),
            patch.object(self.lab, "capture_forwarder_artifacts"),
            patch.object(self.lab, "capture_bootstrap_registry"),
            patch.object(
                self.lab,
                "stage_tasks",
                side_effect=validation.ValidationError("interrupted"),
            ),
        ):
            with self.assertRaisesRegex(validation.ValidationError, "interrupted"):
                self.lab.verify()
            self.assertEqual(self.lab.state["phase"], "candidate-transition")
            reloaded = validation.Lab(self.root, az=self.azure)
            with self.assertRaisesRegex(validation.ValidationError, "installed baseline"):
                reloaded.verify()
            delivery.assert_called_once_with("baseline", globals_expected=False)

    def test_failed_partial_resume_invalidates_paused_state(self):
        self.lab.state["paused"] = True
        self.lab.state["tasks"] = {task: "/owned/" + task for task in validation.TASKS}
        self.lab.config["mode"] = "fa"
        self.lab.az = Mock(side_effect=[None, validation.CLIError("timeout")])
        with self.assertRaises(validation.CLIError):
            self.lab.resume_periodic()
        self.assertFalse(json.loads(self.lab.path.read_text())["paused"])

    def test_reused_run_does_not_arm_automatic_cleanup(self):
        self.lab.state["phase"] = "baseline"
        config_path = self.root / "config.json"
        config_path.write_text(json.dumps(self.config))
        with (
            patch.object(validation, "Lab", return_value=self.lab),
            patch.object(self.lab, "up") as up,
            patch.object(self.lab, "down") as down,
            patch("sys.stderr"),
        ):
            self.assertEqual(
                validation.main(["run", "--config", str(config_path), "--run-dir", str(self.root)]),
                1,
            )
        up.assert_not_called()
        down.assert_not_called()

    def test_quiescence_requires_manual_and_two_stable_full_writer_reads(self):
        self.lab.context()
        task_id = "/subscriptions/sub/resourceGroups/group/providers/Microsoft.App/jobs/writer"
        self.lab.state["tasks"] = {"resources_task": task_id}
        configurations = iter(["Schedule", "Manual", "Manual", "Manual", "Manual"])
        self.lab.az = Mock(
            side_effect=lambda args: {
                "properties": {
                    "configuration": {"triggerType": next(configurations)},
                    "provisioningState": "Succeeded",
                }
            }
        )
        executions = [
            [],
            [{"name": "late", "properties": {"status": "Running"}}],
            [{"name": "late", "properties": {"status": "Succeeded"}}],
            [{"name": "late", "properties": {"status": "Succeeded"}}],
        ]
        results = []

        def wait(probe, seconds):
            for _ in range(5):
                results.append(probe())
            self.assertTrue(results[-1])

        with (
            patch.object(self.lab, "job_executions", side_effect=executions),
            patch.object(self.lab, "wait", side_effect=wait),
        ):
            self.lab.wait_for_quiescence()
        self.assertEqual(results, [False, False, False, False, True])
        self.assertEqual(self.lab.state["operations"], [])

    def test_preflight_datadog_denial_prevents_all_mutations(self):
        self.lab.config["release_owner"] = "Test owner"
        self.lab.az = Mock(
            side_effect=[
                {"azure-cli": self.config["cli_version"]},
                [{"name": name, "version": version} for name, version in self.config["extensions"].items()],
                [self.config["node_runtime"]],
            ]
        )
        env = {
            self.config["datadog_api_key_env"]: "API_CANARY",
            self.config["datadog_app_key_env"]: "APP_CANARY",
        }
        denied = urllib.error.HTTPError("https://api.example/", 403, "forbidden", Message(), None)
        with (
            patch.object(self.lab, "context"),
            patch.object(self.lab, "installer"),
            patch.object(self.lab, "artifact"),
            patch.dict(os.environ, env),
            patch.object(validation.urllib.request, "urlopen", side_effect=denied),
            self.assertRaisesRegex(validation.ValidationError, "authorization/read failed"),
        ):
            self.lab.preflight()
        self.assertEqual(self.lab.state["operations"], [])
        self.assertNotIn("CANARY", self.lab.path.read_text())

    def datadog_delivery_fixture(self):
        self.lab.observe_buffers = Mock()
        self.lab.state["control_plane_id"] = "123456abcdef"
        self.lab.state["sources"] = {"source": {"kind": "regional", "host": "owned.example"}}
        self.lab.http = Mock(return_value=True)
        container = "insights-logs-http"
        blob = "observed.json"

        def az(args):
            if args[:3] == ["storage", "container", "list"]:
                return [{"name": container}]
            if args[:3] == ["storage", "blob", "list"]:
                return [{"name": blob}]
            Path(args[args.index("--file") + 1]).write_text("marker")

        self.lab.az = az
        return {
            "id": "correlated-event",
            "attributes": {
                "message": "HTTP request received AccountKey=CANARY sig=CANARY",
                "tags": ["forwarder:lfo", "control_plane_id:123456abcdef", "config_id:123456abcdef"],
                "attributes": {"originContainer": container, "originBlob": blob, "properties": "/marker/marker"},
            },
        }

    def test_datadog_evidence_never_persists_raw_log_messages(self):
        event = self.datadog_delivery_fixture()
        with (
            patch.object(self.lab, "wait", side_effect=lambda probe, seconds: self.assertTrue(probe())),
            patch.object(self.lab, "storage_auth", return_value=contextlib.nullcontext()),
            patch.object(self.lab, "datadog_search", return_value={"data": [event]}) as search,
        ):
            self.lab.observe_blob_and_datadog(
                "source",
                "ddlogstorage123456abcdef",
                self.lab.sub_a,
                "marker",
                "2026-12-04T00:00:00+00:00",
                False,
            )
        self.assertNotIn("CANARY", self.lab.path.read_text())
        self.assertIn("correlated-event", self.lab.path.read_text())
        query = search.call_args.args[0]["filter"]["query"]
        self.assertTrue(query.startswith('*:"marker" '))
        for tag in event["attributes"]["tags"]:
            self.assertIn(tag, query)

    def test_long_delivery_wait_retains_acknowledgement_before_cursor_expiry(self):
        event = self.datadog_delivery_fixture()
        export_az = self.lab.az
        config_id = "123456abcdef"
        catalog = {self.lab.sub_a: {self.config["region"]: {"configurations": {config_id: "container_app"}}}}
        elapsed = 0
        created = "2026-12-04T00:00:00+00:00"
        base_time = validation.datetime.fromisoformat(created).timestamp() + 1800
        observations = []

        def buffers_az(args):
            if args[:2] == ["resource", "show"]:
                return {"id": args[-1], "location": self.config["region"]}
            if args[:3] == ["storage", "container", "list"]:
                return [{"name": "output"}]
            if args[:3] == ["storage", "blob", "list"]:
                return [
                    {
                        "name": "data.json",
                        "properties": {
                            "contentLength": 12,
                            "etag": "same-input",
                            "lastModified": created,
                            "creationTime": created,
                        },
                    }
                ]
            if args[:3] == ["storage", "blob", "exists"]:
                return {"exists": True}
            if args[:3] == ["storage", "blob", "download"]:
                name = args[args.index("--name") + 1]
                cursors = {"output/data.json": 12} if elapsed < 7200 else {}
                Path(args[args.index("--file") + 1]).write_text(json.dumps(cursors if name == "cursors.json" else []))
                return None
            self.fail(str(args))

        def snapshot(label: str, *, catalog: dict[str, Any] | None = catalog) -> dict[str, Any]:
            original = self.lab.az
            try:
                self.lab.az = buffers_az
                result = validation.Lab.observe_buffers(self.lab, label, catalog=catalog)
            finally:
                self.lab.az = original
            observations.append(result)
            return result

        def az(args):
            result = export_az(args)
            if args[:3] == ["storage", "blob", "download"] and elapsed < 7300:
                Path(args[args.index("--file") + 1]).write_text("not-yet-exported")
            return result

        def wait(probe, seconds):
            nonlocal elapsed
            self.assertEqual(seconds, 10800)
            for observed_elapsed in (elapsed, 3600, 7300):
                elapsed = observed_elapsed
                clock.now.return_value = validation.datetime.fromtimestamp(base_time + elapsed, validation.UTC)
                if probe():
                    return
            self.fail("Expected delivery after the modeled cursor expiry")

        clock = Mock(wraps=validation.datetime)
        self.lab.config["deadlines"]["export"] = 10800
        self.lab.az = az
        self.lab.observe_buffers = snapshot
        self.lab.job_executions = Mock(return_value=[])
        self.lab.storage_auth = Mock(side_effect=lambda *args: contextlib.nullcontext())
        self.lab.wait = wait
        with (
            patch.object(validation, "datetime", clock),
            patch.object(validation.time, "monotonic", side_effect=lambda: elapsed),
            patch.object(self.lab, "datadog_search", return_value={"data": [event]}),
        ):
            self.lab.observe_blob_and_datadog(
                "source",
                "ddlogstorage" + config_id,
                self.lab.sub_a,
                "marker",
                created,
                False,
            )
        self.assertTrue(observations)
        final = observations[-1]["accounts"][0]
        self.assertEqual(final["pending_bytes"], 0)
        row = final["blobs"][0]
        self.assertFalse(row["cursor_present"])
        self.assertEqual((row["cursor"], row["acknowledged_bytes"]), (0, 12))
        self.assertEqual(len(self.lab.state["buffer_acknowledgements"]), 1)
        self.assertEqual(self.lab.state["operations"], [])

    def test_delivery_rejects_marker_events_from_another_forwarder(self):
        event = self.datadog_delivery_fixture()
        event["attributes"]["tags"][1] = "control_plane_id:000000000000"
        calls = 0

        def wait(probe, seconds):
            nonlocal calls
            calls += 1
            if calls == 1:
                self.assertTrue(probe())
            else:
                self.assertFalse(probe(), "A different LFO installation cannot prove this route")

        with (
            patch.object(self.lab, "wait", side_effect=wait),
            patch.object(self.lab, "storage_auth", return_value=contextlib.nullcontext()),
            patch.object(self.lab, "datadog_search", return_value={"data": [event]}),
        ):
            self.lab.observe_blob_and_datadog(
                "source",
                "ddlogstorage123456abcdef",
                self.lab.sub_a,
                "marker",
                "2026-12-04T00:00:00+00:00",
                False,
            )
        self.assertFalse(any(key.startswith("datadog-") for key in self.lab.state["evidence"]))

    def test_fresh_scaling_preserves_replayed_assignments_after_reset(self):
        sources, _, assignments = self.delivery_fixture()
        source = next(key for key, info in sources.items() if info["kind"] == "regional")
        sub = sources[source]["subscription"]
        region = self.lab.config["region"]
        baseline = copy.deepcopy(assignments)
        baseline[sub][region]["resources"][source] = "000000000000"
        fresh = copy.deepcopy(assignments)
        self.lab.config["scenario"] = "fresh"
        self.lab.state.update(phase="fresh-transition")
        self.lab.state["evidence"].update(
            {"assignments-baseline": baseline, "fresh-initial-run": {"assignments": fresh}}
        )
        self.lab.context = Mock()
        self.lab.fresh_replay = Mock()
        self.lab.capture_grants = Mock()

        def run(task, label, *, phase):
            if label == "candidate-diagnostics":
                raise RuntimeError("reached diagnostics after assignment preservation")

        self.lab.run_task_once = Mock(side_effect=run)
        with self.assertRaisesRegex(RuntimeError, "reached diagnostics"):
            self.lab.verify()
        assignments[sub][region]["resources"][source] = "ffffffffffff"
        with self.assertRaisesRegex(validation.ValidationError, "changed an established regional assignment"):
            self.lab.verify()
        self.assertEqual(baseline[sub][region]["resources"][source], "000000000000")
        self.assertEqual(fresh[sub][region]["resources"][source], "123456abcdef")

    def test_fixture_marker_is_recorded_and_repeated_until_export_exists(self):
        event = self.datadog_delivery_fixture()
        self.lab.state["sources"] = {"source": {"kind": "regional", "host": "owned.example"}}
        original_az = self.lab.az
        reads = 0

        def az(args):
            nonlocal reads
            if args[:3] == ["storage", "container", "list"]:
                reads += 1
                if reads == 1:
                    return []
            return original_az(args)

        def http(host, path):
            stimulus = next(value for key, value in self.lab.state["evidence"].items() if key.startswith("stimulus-"))
            self.assertEqual((stimulus["source"], stimulus["marker"]), ("source", "marker"))
            self.assertIsNone(stimulus["attempts"][-1]["succeeded"])
            self.assertIn("marker", self.lab.path.read_text())
            self.assertEqual((host, path), ("owned.example", "/marker/marker"))
            return True

        waits = 0

        def wait(probe, seconds):
            nonlocal waits
            waits += 1
            if waits == 1:
                self.assertFalse(probe())
            self.assertTrue(probe())

        self.lab.az = az
        self.lab.http = Mock(side_effect=http)
        with (
            patch.object(self.lab, "wait", side_effect=wait),
            patch.object(self.lab, "storage_auth", return_value=contextlib.nullcontext()),
            patch.object(self.lab, "datadog_search", return_value={"data": [event]}),
        ):
            self.lab.observe_blob_and_datadog(
                "source",
                "ddlogstorage123456abcdef",
                self.lab.sub_a,
                "marker",
                "2026-12-04T00:00:00+00:00",
                False,
            )
        self.assertEqual(self.lab.http.call_count, 2)
        blob = next(value for key, value in self.lab.state["evidence"].items() if key.startswith("blob-"))
        self.assertEqual(len(blob["stimulus"]["attempts"]), 2)
        self.assertTrue(all(attempt["succeeded"] for attempt in blob["stimulus"]["attempts"]))

    def test_delivery_event_requires_owned_tags_and_observed_export_origin(self):
        original = self.datadog_delivery_fixture()
        tags = set(original["attributes"]["tags"])
        origins = {("insights-logs-http", "observed.json")}
        self.assertTrue(validation.delivery_event_matches(original, "marker", tags, origins))
        for fault in ("control_plane", "configuration", "forwarder", "tags", "container", "blob", "marker"):
            with self.subTest(fault=fault):
                event = copy.deepcopy(original)
                if fault in {"control_plane", "configuration", "forwarder"}:
                    index = {"forwarder": 0, "control_plane": 1, "configuration": 2}[fault]
                    event["attributes"]["tags"][index] += "-foreign"
                elif fault == "tags":
                    event["attributes"]["tags"] = ",".join(tags)
                elif fault in {"container", "blob"}:
                    key = "originContainer" if fault == "container" else "originBlob"
                    event["attributes"]["attributes"][key] += "-foreign"
                else:
                    event["attributes"]["message"] = "different stimulus"
                    event["attributes"]["attributes"]["properties"] = "different stimulus"
                self.assertFalse(validation.delivery_event_matches(event, "marker", tags, origins))

    def test_baseline_rejects_stale_global_assignments_and_exports(self):
        source = "/subscriptions/sub/resourceGroups/group/providers/Microsoft.Network/trafficManagerProfiles/profile"
        sub = self.lab.sub_a
        self.lab.state.update(
            sources={source: {"kind": "tm", "subscription": sub}},
            setting_name="owned-setting",
            cache_account="cacheaccount",
        )
        self.lab.storage_auth = Mock(return_value=contextlib.nullcontext())
        self.lab.az = Mock(return_value={"exists": True})
        stale = {sub: {"westus": {"resources": {source.lower(): "configuration"}}}}
        with (
            patch.object(self.lab, "cache", side_effect=[{}, stale]),
            self.assertRaisesRegex(validation.ValidationError, "global assignment"),
        ):
            self.lab.routes_ready(False)
        self.lab.az = Mock(
            side_effect=lambda args: {"exists": True}
            if args[:3] == ["storage", "blob", "exists"]
            else [{"name": "owned-setting"}]
        )
        with (
            patch.object(self.lab, "cache", return_value={}),
            self.assertRaisesRegex(validation.ValidationError, "global export"),
        ):
            self.lab.routes_ready(False)

    def test_configuration_changes_and_corruption_are_rejected(self):
        changed = copy.deepcopy(self.config)
        changed["region"] = "westus"
        with self.assertRaisesRegex(validation.ValidationError, "different configuration"):
            validation.Lab(self.root, changed, self.azure)
        self.lab.state["config"]["region"] = "westus"
        self.lab.save()
        with self.assertRaisesRegex(validation.ValidationError, "changed run state"):
            validation.Lab(self.root, az=self.azure)

    def test_every_resumed_phase_rejects_context_drift_before_mutation(self):
        for attribute, wrong in (
            ("cloud", "AzureUSGovernment"),
            ("tenant", "other-tenant"),
            ("operator", {"type": "servicePrincipal", "name": "other"}),
        ):
            for phase in ("verify", "down", "preflight"):
                with self.subTest(attribute=attribute, phase=phase):
                    original = getattr(self.azure, attribute)
                    setattr(self.azure, attribute, wrong)
                    before = len(self.lab.state["operations"])
                    with self.assertRaises(validation.ValidationError):
                        getattr(self.lab, phase)()
                    self.assertEqual(len(self.lab.state["operations"]), before)
                    setattr(self.azure, attribute, original)

    def test_single_subscription_deduplicates_installer_scope_and_keeps_both_fixture_groups(
        self,
    ):
        config = copy.deepcopy(self.config)
        config["subscriptions"] = config["subscriptions"][:1]
        with tempfile.TemporaryDirectory() as tmp:
            lab = validation.Lab(Path(tmp), config, FakeAzure(config))
            self.assertEqual(lab.sub_a, lab.sub_b)
            self.assertEqual(len(lab.installer_group_ids()), 1)
            self.assertEqual(len(lab.group_ids()), 3)
            self.assertEqual(lab.group_ids()[0], lab.rg(lab.sub_a, config["control_plane_group"]))
            for group in config["fixture_groups"]:
                self.assertIn(lab.rg(lab.sub_a, group), lab.group_ids())

    def test_no_adoption_of_existing_group(self):
        target = self.lab.rg(self.lab.sub_a, self.config["fixture_groups"][0])
        self.azure.resources[target] = {"id": target}
        with self.assertRaisesRegex(validation.ValidationError, "existing resource group"):
            self.lab.create_group(self.lab.sub_a, self.config["fixture_groups"][0])
        self.assertEqual(self.lab.state["operations"], [])

    def test_intent_is_durable_before_mutation_and_survives_interruption(self):
        def interrupted(args):
            state = json.loads(self.lab.path.read_text())
            self.assertEqual(state["operations"][-1]["status"], "intent")
            raise KeyboardInterrupt()

        self.lab.az = interrupted
        with self.assertRaises(KeyboardInterrupt):
            self.lab.mutate("create", "/owned", ["group", "create"])
        reloaded = validation.Lab(self.root, az=self.azure)
        self.assertEqual(reloaded.state["operations"][-1]["status"], "uncertain")

    def test_lost_create_response_requires_provenance_for_cleanup(self):
        self.azure.timeout_create = True
        group = self.config["fixture_groups"][0]
        target = self.lab.rg(self.lab.sub_a, group)
        with self.assertRaises(validation.CLIError):
            self.lab.create_group(self.lab.sub_a, group)
        with self.assertRaisesRegex(validation.ValidationError, "retained or unknown"):
            self.lab.down()
        self.assertIn(target, self.azure.resources)
        self.azure.activity = [
            {
                "resourceId": target,
                "operationName": {"value": "Microsoft.Resources/subscriptions/resourceGroups/write"},
                "status": {"value": "Succeeded"},
                "caller": self.config["operator"]["name"],
                "eventDataId": "actual-creation-event",
            }
        ]
        self.lab.down()
        self.assertNotIn(target, self.azure.resources)
        self.assertEqual(json.loads((self.root / "residuals.json").read_text()), [])
        self.assertEqual(self.lab.state["groups"][target]["create_event_id"], "actual-creation-event")

    def test_successful_cleanup_retries_are_noops_and_preserve_sentinel(self):
        owned = self.lab.create_group(self.lab.sub_a, self.config["fixture_groups"][0])
        sentinel = self.lab.rg(self.lab.sub_a, "unrelated-sentinel")
        self.azure.resources[sentinel] = {
            "id": sentinel,
            "tags": {"owner": "someone-else"},
        }
        self.lab.down()
        self.lab.down()
        self.assertNotIn(owned, self.azure.resources)
        self.assertEqual(self.azure.resources[sentinel]["tags"], {"owner": "someone-else"})
        deletions = [c for c in self.azure.calls if c[:2] == ["group", "delete"]]
        self.assertEqual(len(deletions), 1)

    def runtime_teardown_fixture(self, name, *, scenario=None):
        config = copy.deepcopy(self.config)
        config["scenario"] = scenario or (name if name in {"fresh", "upgrade", "recovery"} else "upgrade")
        if config["scenario"] == "recovery":
            config["recovery"] = copy.deepcopy(config["candidate"])
        root = self.root / ("teardown-" + name)
        root.mkdir(mode=0o700)
        azure = FakeAzure(config)
        lab = validation.Lab(root, config, azure)
        for target in lab.group_ids():
            lab.create_group(target.split("/")[2], target.split("/")[-1])
        lab.state["root_deployment"] = "/owned-deployment"
        lab.state["tasks"] = {}
        lab.cancel_deployments = Mock()
        lab.pause = Mock()
        lab.audit_residuals = Mock(return_value=[])
        events = []
        shutdown = {"drain": {"destination_cleanup_scope": "all"}, "completed_at": "2026-12-07T00:00:00+00:00"}

        def shut_down():
            events.append("shutdown")
            lab.state["paused"] = True
            lab.evidence("lab-shutdown", shutdown)
            return shutdown

        lab.shutdown_lab = Mock(side_effect=shut_down)
        lab.require_retained_drain = Mock(side_effect=lambda proof: events.append("fence"))
        lab.require_exports_stopped = Mock(side_effect=lambda: events.append("exports"))

        def delete_grants():
            receipt = json.loads(lab.path.read_text())["evidence"]["teardown-shutdown"]
            self.assertEqual(receipt["run_id"], lab.run_id)
            self.assertEqual(receipt["config_digest"], lab.state["config_digest"])
            events.append("delete-grants")

        lab.delete_grants = Mock(side_effect=delete_grants)
        original_az = lab.az

        def observe_delete(args):
            if args[:2] == ["group", "delete"]:
                events.append("delete-group")
            return original_az(args)

        lab.az = observe_delete
        return lab, azure, events

    def test_every_installed_scenario_drains_before_deleting_grants_or_groups(self):
        for scenario in ("fresh", "upgrade", "recovery"):
            with self.subTest(scenario=scenario):
                lab, azure, events = self.runtime_teardown_fixture(scenario)
                lab.down()
                self.assertEqual(events[:4], ["shutdown", "fence", "exports", "delete-grants"])
                self.assertEqual(events[4:], ["delete-group"] * len(lab.group_ids()))
                receipt = json.loads(lab.path.read_text())["evidence"]["teardown-shutdown"]
                self.assertEqual(receipt["run_id"], lab.run_id)
                self.assertEqual(receipt["config_digest"], lab.state["config_digest"])
                self.assertEqual(receipt["shutdown_sha256"], validation.digest(lab.state["evidence"]["lab-shutdown"]))
                self.assertEqual(azure.resources, {})
                before = copy.deepcopy(lab.state["operations"])
                lab.down()
                self.assertEqual(lab.state["operations"], before)
                self.assertEqual(events.count("shutdown"), 1)

    def failed_lab_disposal_fixture(self, name, *, scenario=None):
        lab, azure, events = self.runtime_teardown_fixture(name, scenario=scenario)
        failure = {"phase": "candidate-transition", "type": "ValidationError", "reason": "missing exported marker"}
        lab.state["evidence"]["run-failure"] = failure
        lab.state["cleanup_holds"] = {
            key: {"reason": "missing native latency"} for key in ("teardown", "lab-shutdown", "export-drain")
        }
        lab.wait_for_quiescence = Mock(side_effect=lambda: events.append("quiescent"))
        lab.shutdown_lab = Mock(side_effect=validation.ValidationError("Functional drain is unproved"))

        def stop(*, all_lab):
            self.assertTrue(all_lab)
            events.append("stop-exports")
            lab.state["export_stop"] = {"complete": True, "scope": "owned-lab", "changes": []}
            return lab.state["export_stop"]

        def audit():
            lab.evidence(
                "independent-residual-scan", {"complete": True, "sources_scanned": 2, "owned_residual_count": 0}
            )
            events.append("independent-scan")
            return []

        def grants():
            receipt = json.loads(lab.path.read_text())["evidence"]["failed-lab-disposal"]
            self.assertEqual(receipt["original_failure_sha256"], validation.digest(failure))
            self.assertTrue(receipt["discard_generated_lab_data"])
            self.assertFalse(receipt["drain_proven"])
            self.assertFalse(receipt["functional_acceptance_credit"])
            events.append("delete-grants")

        lab.stop_exports = Mock(side_effect=stop)
        lab.audit_residuals = Mock(side_effect=audit)
        lab.delete_grants = Mock(side_effect=grants)
        return lab, azure, events, failure

    def test_explicit_failed_lab_disposal_preserves_failure_and_normal_cleanup_guards(self):
        lab, azure, events, failure = self.failed_lab_disposal_fixture("failed-disposable")
        lab.down(discard_failed_lab_data=True)
        self.assertEqual(lab.state["phase"], "disposed")
        self.assertEqual(lab.state["evidence"]["run-failure"], failure)
        self.assertEqual(azure.resources, {})
        self.assertEqual(events[:5], ["quiescent", "stop-exports", "exports", "independent-scan", "delete-grants"])
        self.assertEqual(events[5 : 5 + len(lab.group_ids())], ["delete-group"] * len(lab.group_ids()))
        assert isinstance(lab.shutdown_lab, Mock)
        lab.shutdown_lab.assert_not_called()
        assert isinstance(lab.require_retained_drain, Mock)
        lab.require_retained_drain.assert_not_called()
        operations = copy.deepcopy(lab.state["operations"])
        lab.down()
        self.assertEqual(lab.state["operations"], operations)
        self.assertNotIn("teardown-shutdown", lab.state["evidence"])

    def test_explicit_failed_recovery_disposal_preserves_failure_and_requires_export_inventory(self):
        lab, azure, events, failure = self.failed_lab_disposal_fixture("recovery")
        failure["phase"] = "recovery-transition"
        failure["reason"] = "Controlled job did not succeed: scaling_task/Failed"
        lab.state["cleanup_holds"] = {
            key: {"reason": "recovery incomplete"} for key in ("recovery", "preserved-regional-routes")
        }
        lab.down(discard_failed_lab_data=True)
        self.assertEqual(lab.state["phase"], "disposed")
        self.assertEqual(lab.state["evidence"]["run-failure"], failure)
        self.assertFalse(lab.state["evidence"]["failed-lab-disposal"]["drain_proven"])
        self.assertFalse(lab.state["evidence"]["failed-lab-disposal"]["functional_acceptance_credit"])
        self.assertEqual(azure.resources, {})
        self.assertLess(events.index("stop-exports"), events.index("independent-scan"))
        self.assertLess(events.index("independent-scan"), events.index("delete-grants"))
        assert isinstance(lab.shutdown_lab, Mock)
        lab.shutdown_lab.assert_not_called()
        self.assertNotIn("teardown-shutdown", lab.state["evidence"])
        before = copy.deepcopy(lab.state["operations"])
        lab.down()
        self.assertEqual(lab.state["operations"], before)

    def test_failed_recovery_hold_still_requires_explicit_disposal_and_matching_failure(self):
        for fault in ("no-discard", "wrong-phase", "wrong-scenario", "unknown-hold", "export-still-active"):
            with self.subTest(fault=fault):
                lab, azure, events, failure = self.failed_lab_disposal_fixture(
                    "failed-recovery-" + fault, scenario="upgrade" if fault == "wrong-scenario" else "recovery"
                )
                failure["phase"] = "recovery-transition"
                lab.state["cleanup_holds"] = {"recovery": {"reason": "recovery incomplete"}}
                if fault == "wrong-phase":
                    failure["phase"] = "candidate-transition"
                elif fault == "unknown-hold":
                    lab.state["cleanup_holds"]["unknown-export"] = {"reason": "unknown destination"}
                elif fault == "export-still-active":
                    lab.require_exports_stopped = Mock(side_effect=validation.ValidationError("export remains"))
                before = copy.deepcopy(azure.resources)
                with self.assertRaises(validation.ValidationError):
                    lab.down(discard_failed_lab_data=fault != "no-discard")
                self.assertEqual(azure.resources, before)
                assert isinstance(lab.delete_grants, Mock)
                lab.delete_grants.assert_not_called()
                self.assertNotIn("delete-group", events)

    def test_explicit_cleanup_only_disposal_preserves_successful_observations(self):
        lab, azure, events, _ = self.failed_lab_disposal_fixture("cleanup-only")
        lab.state["evidence"].pop("run-failure")
        lab.state["phase"] = "cleanup-failed"
        observations = {
            "complete": True,
            "run_id": lab.run_id,
            "config_digest": lab.state["config_digest"],
            "collector_sha256": validation.HARNESS_SHA256,
        }
        lab.state["evidence"]["scenario-observations"] = copy.deepcopy(observations)

        def grants():
            receipt = lab.state["evidence"]["failed-lab-disposal"]
            failure = lab.state["evidence"]["cleanup-failure"]
            self.assertEqual(receipt["original_failure_sha256"], validation.digest(failure))
            self.assertFalse(receipt["drain_proven"])
            self.assertFalse(receipt["functional_acceptance_credit"])
            events.append("delete-grants")

        lab.delete_grants = Mock(side_effect=grants)
        lab.down(discard_failed_lab_data=True)
        self.assertEqual(lab.state["phase"], "disposed")
        self.assertEqual(azure.resources, {})
        self.assertNotIn("run-failure", lab.state["evidence"])
        self.assertEqual(lab.state["evidence"]["scenario-observations"], observations)
        self.assertEqual(
            lab.state["evidence"]["cleanup-failure"]["scenario_observations_sha256"],
            validation.digest(observations),
        )
        self.assertLess(events.index("independent-scan"), events.index("delete-grants"))
        before = copy.deepcopy(lab.state["operations"])
        lab.down()
        self.assertEqual(lab.state["operations"], before)

    def test_cleanup_only_disposal_resume_rejects_changed_observations(self):
        for changed in (False, True):
            with self.subTest(changed=changed):
                lab, azure, events, _ = self.failed_lab_disposal_fixture("cleanup-only-resume-" + str(changed))
                lab.state["evidence"].pop("run-failure")
                lab.state["phase"] = "cleanup-failed"
                observations = {
                    "complete": True,
                    "run_id": lab.run_id,
                    "config_digest": lab.state["config_digest"],
                    "collector_sha256": validation.HARNESS_SHA256,
                }
                lab.state["evidence"]["scenario-observations"] = observations
                lab.delete_grants = Mock(side_effect=validation.ValidationError("temporary grant delete failure"))
                before = copy.deepcopy(azure.resources)
                with self.assertRaises(validation.ValidationError):
                    lab.down(discard_failed_lab_data=True)
                failure = copy.deepcopy(lab.state["evidence"]["cleanup-failure"])
                self.assertEqual(azure.resources, before)
                lab.delete_grants = Mock()
                if changed:
                    observations["another-observation"] = True
                    with self.assertRaises(validation.ValidationError):
                        lab.down()
                    self.assertEqual(azure.resources, before)
                    lab.delete_grants.assert_not_called()
                else:
                    lab.down()
                    self.assertEqual(azure.resources, {})
                    self.assertEqual(lab.state["phase"], "disposed")
                    self.assertEqual(events.count("stop-exports"), 1)
                self.assertNotIn("run-failure", lab.state["evidence"])
                self.assertEqual(lab.state["evidence"]["cleanup-failure"], failure)

    def test_cleanup_only_disposal_requires_a_bound_failed_cleanup_journal(self):
        for fault in ("phase", "holds", "incomplete", "run", "config", "collector"):
            with self.subTest(fault=fault):
                lab, azure, events, _ = self.failed_lab_disposal_fixture("cleanup-only-" + fault)
                lab.state["evidence"].pop("run-failure")
                lab.state["phase"] = "cleanup-failed"
                observations = {
                    "complete": True,
                    "run_id": lab.run_id,
                    "config_digest": lab.state["config_digest"],
                    "collector_sha256": validation.HARNESS_SHA256,
                }
                lab.state["evidence"]["scenario-observations"] = observations
                if fault == "phase":
                    lab.state["phase"] = "delivery-observed"
                elif fault == "holds":
                    lab.state.pop("cleanup_holds")
                elif fault == "incomplete":
                    observations["complete"] = False
                elif fault == "run":
                    observations["run_id"] = "another-run"
                elif fault == "config":
                    observations["config_digest"] = "another-config"
                else:
                    observations["collector_sha256"] = "unobserved-collector"
                before = copy.deepcopy(azure.resources)
                with self.assertRaises(validation.ValidationError):
                    lab.down(discard_failed_lab_data=True)
                self.assertEqual(azure.resources, before)
                self.assertNotIn("delete-grants", events)
                self.assertNotIn("delete-group", events)
                self.assertNotIn("cleanup-failure", lab.state["evidence"])

    def test_explicit_failed_fresh_reset_disposal_preserves_failure_and_is_repeatable(self):
        lab, azure, events, failure = self.failed_lab_disposal_fixture("fresh")
        failure["phase"] = "fresh-transition"
        lab.state["cleanup_holds"] = {key: {"reason": "reset failed"} for key in ("fresh-reset", "fresh-replay")}
        lab.down(discard_failed_lab_data=True)
        self.assertEqual(lab.state["phase"], "disposed")
        self.assertEqual(lab.state["evidence"]["run-failure"], failure)
        self.assertEqual(azure.resources, {})
        self.assertLess(events.index("independent-scan"), events.index("delete-grants"))
        assert isinstance(lab.shutdown_lab, Mock)
        lab.shutdown_lab.assert_not_called()
        before = copy.deepcopy(lab.state["operations"])
        lab.down()
        self.assertEqual(lab.state["operations"], before)

    def test_failed_fresh_reset_holds_require_explicit_disposal(self):
        lab, azure, events, failure = self.failed_lab_disposal_fixture("fresh")
        failure["phase"] = "fresh-transition"
        lab.state["cleanup_holds"] = {key: {"reason": "reset failed"} for key in ("fresh-reset", "fresh-replay")}
        before = copy.deepcopy(azure.resources)
        with self.assertRaises(validation.ValidationError):
            lab.down()
        self.assertEqual(azure.resources, before)
        assert isinstance(lab.delete_grants, Mock)
        lab.delete_grants.assert_not_called()
        self.assertNotIn("delete-group", events)

    def test_failed_fresh_reset_disposal_retains_unknown_phase_and_holds(self):
        lab, azure, events, failure = self.failed_lab_disposal_fixture("fresh")
        lab.state["cleanup_holds"] = {"fresh-reset": {"reason": "reset failed"}}
        before = copy.deepcopy(azure.resources)
        with self.assertRaises(validation.ValidationError):
            lab.down(discard_failed_lab_data=True)
        failure["phase"] = "fresh-transition"
        lab.state["cleanup_holds"]["export-inventory"] = {"reason": "unknown source"}
        with self.assertRaises(validation.ValidationError):
            lab.down(discard_failed_lab_data=True)
        self.assertEqual(azure.resources, before)
        assert isinstance(lab.delete_grants, Mock)
        lab.delete_grants.assert_not_called()
        self.assertNotIn("delete-group", events)

    def test_failed_lab_disposal_refuses_unproved_context_before_grant_or_scope_deletion(self):
        for fault in (
            "missing-failure",
            "owner",
            "absent-before",
            "unconfirmed",
            "quiescence",
            "exports",
            "independent-scan",
            "outside-setting",
            "unknown-hold",
            "fresh-hold-in-upgrade",
        ):
            with self.subTest(fault=fault):
                lab, azure, events, _ = self.failed_lab_disposal_fixture("disposable-" + fault)
                if fault == "missing-failure":
                    lab.state["evidence"].pop("run-failure")
                elif fault == "owner":
                    azure.resources[lab.group_ids()[0]]["tags"]["lfo_validation_run"] = "another-owner"
                elif fault == "absent-before":
                    lab.state["groups"][lab.group_ids()[0]]["absent_before"] = False
                elif fault == "unconfirmed":
                    lab.state["groups"][lab.group_ids()[0]]["confirmed"] = False
                elif fault == "quiescence":
                    lab.wait_for_quiescence = Mock(side_effect=validation.ValidationError("quiescence unknown"))
                elif fault == "exports":
                    lab.require_exports_stopped = Mock(side_effect=validation.ValidationError("export remains"))
                elif fault == "independent-scan":
                    lab.audit_residuals = Mock(side_effect=validation.CLIError("forbidden"))
                elif fault == "outside-setting":
                    lab.audit_residuals = Mock(
                        return_value=[
                            {
                                "id": "/subscriptions/sub/resourceGroups/outside/providers/Microsoft.Web/sites/foreign",
                                "status": "retained",
                            }
                        ]
                    )
                elif fault == "fresh-hold-in-upgrade":
                    lab.state["evidence"]["run-failure"]["phase"] = "fresh-transition"
                    lab.state["cleanup_holds"]["fresh-reset"] = {"reason": "wrong scenario"}
                else:
                    lab.state["cleanup_holds"]["export-inventory"] = {"reason": "unknown source"}
                before = copy.deepcopy(azure.resources)
                with self.assertRaises(validation.ValidationError):
                    lab.down(discard_failed_lab_data=True)
                self.assertEqual(azure.resources, before)
                assert isinstance(lab.delete_grants, Mock)
                lab.delete_grants.assert_not_called()
                self.assertNotIn("delete-group", events)

    def test_failed_disposal_receipt_resumes_partial_deletion_and_rejects_changed_binding(self):
        for changed in (False, True):
            with self.subTest(changed=changed):
                lab, azure, events, failure = self.failed_lab_disposal_fixture("disposable-retry-" + str(changed))
                grants = lab.delete_grants
                lab.delete_grants = Mock(side_effect=validation.ValidationError("temporary grant delete failure"))
                before = copy.deepcopy(azure.resources)
                with self.assertRaises(validation.ValidationError):
                    lab.down(discard_failed_lab_data=True)
                self.assertEqual(azure.resources, before)
                self.assertIn("failed-lab-disposal", lab.state["evidence"])
                lab.delete_grants = grants
                if changed:
                    lab.state["evidence"]["failed-lab-disposal"]["original_failure_sha256"] = "another-run"
                    with self.assertRaises(validation.ValidationError):
                        lab.down()
                    self.assertEqual(azure.resources, before)
                    assert isinstance(grants, Mock)
                    grants.assert_not_called()
                else:
                    lab.down()
                    self.assertEqual(lab.state["phase"], "disposed")
                    self.assertEqual(azure.resources, {})
                    self.assertEqual(events.count("stop-exports"), 1)
                    self.assertEqual(lab.state["evidence"]["run-failure"], failure)

    def test_disposable_failed_data_flag_is_rejected_outside_down(self):
        with (
            patch.object(validation, "Lab") as lab,
            contextlib.redirect_stderr(io.StringIO()),
            self.assertRaises(SystemExit) as result,
        ):
            validation.main(["verify", "--run-dir", str(self.root), "--discard-failed-lab-data"])
        self.assertEqual(result.exception.code, 2)
        lab.assert_not_called()

    def test_unproved_shutdown_fence_or_exports_retain_every_scope_and_grant(self):
        for fault in ("shutdown_lab", "require_retained_drain", "require_exports_stopped", "partial-runtime"):
            with self.subTest(fault=fault):
                lab, azure, events = self.runtime_teardown_fixture(fault)
                before = copy.deepcopy(azure.resources)
                target = "shutdown_lab" if fault == "partial-runtime" else fault
                failure = KeyError("cache_account") if fault == "partial-runtime" else validation.ValidationError(fault)
                setattr(lab, target, Mock(side_effect=failure))
                with self.assertRaisesRegex(validation.ValidationError, "retained destinations"):
                    lab.down()
                self.assertEqual(azure.resources, before)
                self.assertNotIn("delete-grants", events)
                self.assertFalse(any(args[:2] == ["group", "delete"] for args in azure.calls))
                self.assertIn("teardown", lab.state["cleanup_holds"])
                self.assertNotIn("teardown-shutdown", lab.state["evidence"])

    def test_partial_disposal_reuses_its_durable_shutdown_after_control_plane_deletion(self):
        lab, azure, events = self.runtime_teardown_fixture("partial-delete")
        original_az = lab.az
        first_fixture = lab.rg(lab.sub_a, lab.config["fixture_groups"][0])
        fail_once = True

        def lose_fixture_delete(args):
            nonlocal fail_once
            if (
                args[:2] == ["group", "delete"]
                and lab.rg(args[args.index("--subscription") + 1], args[args.index("--name") + 1]) == first_fixture
                and fail_once
            ):
                fail_once = False
                raise validation.CLIError("forbidden")
            return original_az(args)

        lab.az = lose_fixture_delete
        with self.assertRaises(validation.ValidationError):
            lab.down()
        self.assertNotIn(lab.group_ids()[0], azure.resources)
        self.assertIn(first_fixture, azure.resources)
        self.assertIn("teardown-shutdown", lab.state["evidence"])
        lab.down()
        self.assertEqual(lab.state["phase"], "disposed")
        self.assertEqual(azure.resources, {})
        self.assertEqual(events.count("shutdown"), 1)
        self.assertEqual(events.count("fence"), 1)

    def test_teardown_receipt_for_another_run_or_changed_shutdown_cannot_authorize_deletion(self):
        for fault in ("run", "shutdown"):
            with self.subTest(fault=fault):
                lab, azure, events = self.runtime_teardown_fixture("receipt-" + fault)
                shutdown = lab.shutdown_lab()
                receipt = {
                    "run_id": lab.run_id,
                    "config_digest": lab.state["config_digest"],
                    "shutdown_sha256": validation.digest(shutdown),
                }
                if fault == "run":
                    receipt["run_id"] = "another-run"
                else:
                    lab.state["evidence"]["lab-shutdown"]["drain"]["destination_cleanup_scope"] = (
                        "globals-with-preserved-regional"
                    )
                lab.evidence("teardown-shutdown", receipt)
                before = copy.deepcopy(azure.resources)
                with self.assertRaisesRegex(validation.ValidationError, "retained destinations"):
                    lab.down()
                self.assertEqual(azure.resources, before)
                self.assertNotIn("delete-grants", events)

    def test_forbidden_is_uncertainty_never_absence(self):
        self.azure.error = "forbidden"
        with self.assertRaises(validation.CLIError):
            self.lab.exists(self.lab.group_ids()[0])
        with self.assertRaises(validation.ValidationError):
            self.lab.down()
        residuals = json.loads((self.root / "residuals.json").read_text())
        self.assertTrue(residuals)
        self.assertTrue(all(r["status"] == "unknown" for r in residuals))

    def test_control_plane_is_deleted_before_destinations_in_fallback(self):
        for target in self.lab.group_ids():
            self.lab.create_group(target.split("/")[2], target.split("/")[-1])
        with patch.object(
            self.lab,
            "pause",
            side_effect=validation.ValidationError("quiescence failed"),
        ):
            self.lab.down()
        deletions = [c for c in self.azure.calls if c[:2] == ["group", "delete"]]
        self.assertEqual(deletions[0][deletions[0].index("--subscription") + 1], self.lab.sub_b)
        self.assertEqual(
            deletions[0][deletions[0].index("--name") + 1],
            self.config["control_plane_group"],
        )

    def test_grant_failure_retains_scopes_and_deployment_provenance(self):
        target = self.lab.create_group(self.lab.sub_b, self.config["control_plane_group"])
        with (
            patch.object(
                self.lab,
                "delete_grants",
                side_effect=validation.ValidationError("foreign role reference"),
            ),
            self.assertRaises(validation.ValidationError),
        ):
            self.lab.down()
        self.assertIn(target, self.azure.resources)
        self.assertFalse(any(c[:2] == ["group", "delete"] for c in self.azure.calls))

    def test_absence_reconciles_lost_grant_delete_but_never_a_create(self):
        target = f"/subscriptions/{self.lab.sub_a}/providers/Microsoft.Authorization/roleAssignments/owned"
        self.lab.state["deployment_targets"] = [target]
        self.lab.state["operations"] = [
            {
                "target": target,
                "label": "delete owned assignment",
                "status": "uncertain",
            },
            {"target": target, "label": "unresolved create", "status": "uncertain"},
        ]
        self.lab.context()
        self.lab.az = Mock(side_effect=validation.CLIError("not-found"))
        self.lab.delete_grants()
        self.assertEqual(
            [operation["status"] for operation in self.lab.state["operations"]],
            ["resolved-by-absence", "uncertain"],
        )

    def test_preexisting_role_guid_is_protected_across_scope_spellings(self):
        guid = "00000000-0000-0000-0000-000000000123"
        canonical = f"/subscriptions/{self.lab.sub_a}/providers/Microsoft.Authorization/roleDefinitions/{guid}"
        target = self.lab.rg(self.lab.sub_a, "owned") + "/providers/Microsoft.Authorization/roleDefinitions/" + guid
        self.lab.state["deployment_targets"] = [target]
        self.lab.state["evidence"]["preflight"] = {
            "inventories": {self.lab.sub_a: {"grants": [], "roles": [{"id": canonical}]}}
        }
        self.lab.az = Mock()
        with self.assertRaisesRegex(validation.ValidationError, "predates this lab"):
            self.lab.delete_grants()
        self.lab.az.assert_not_called()

    def test_grant_cleanup_waits_for_authoritative_absence(self):
        self.lab.context()
        target = f"/subscriptions/{self.lab.sub_a}/providers/Microsoft.Authorization/roleAssignments/owned"
        self.lab.state.update(
            control_plane_id="abc",
            deployment_targets=[target],
            runtime_principals={"task": "expected-principal"},
        )
        record = {
            "properties": {
                "description": "ddlfoabc",
                "principalId": "expected-principal",
                "scope": "/subscriptions/" + self.lab.sub_a,
            }
        }
        self.lab.az = Mock(side_effect=[record, None, record, validation.CLIError("not-found")])
        outcomes = []

        def wait(probe, seconds):
            outcomes.extend([probe(), probe()])
            self.assertTrue(outcomes[-1])

        self.lab.wait = wait
        self.lab.delete_grants()
        self.assertEqual(outcomes, [False, True])
        self.assertEqual(self.lab.state["operations"][-1]["status"], "complete")

    def test_changed_assignment_principal_blocks_deletion(self):
        self.lab.context()
        target = f"/subscriptions/{self.lab.sub_a}/providers/Microsoft.Authorization/roleAssignments/owned"
        self.lab.state.update(
            {
                "control_plane_id": "abc",
                "deployment_targets": [target],
                "runtime_principals": {"task": "expected-principal"},
            }
        )
        self.lab.az = Mock(
            return_value={
                "properties": {
                    "description": "ddlfoabc",
                    "principalId": "foreign-principal",
                    "scope": "/subscriptions/" + self.lab.sub_a,
                }
            }
        )
        with self.assertRaisesRegex(validation.ValidationError, "principal differs"):
            self.lab.delete_grants()
        self.assertEqual(self.lab.state["operations"], [])

    def test_fresh_preflight_requires_explicit_owner_before_writes(self):
        self.lab.config["scenario"] = "fresh"
        with self.assertRaisesRegex(validation.ValidationError, "Name the executing release owner"):
            self.lab.preflight()
        self.assertEqual(self.lab.state["operations"], [])

    def test_cannot_stage_with_active_writers(self):
        with self.assertRaisesRegex(validation.ValidationError, "Pause all writers"):
            self.lab.stage_tasks("candidate")

    def test_paused_function_upload_uses_code_deployment_without_remote_build_settings(self):
        self.lab.config["mode"] = "fa"
        self.lab.state.update(paused=True, tasks={task: "/owned/" + task for task in validation.TASKS})
        self.lab.wait_for_quiescence = Mock()
        self.lab.quiescent_snapshot = Mock(return_value={"all": "Stopped"})
        self.lab.artifact = Mock(return_value=self.root / "sealed.zip")
        events = []
        mode = {"state": "Stopped"}

        def az(args):
            if args[:4] == ["webapp", "deployment", "source", "config-zip"]:
                self.assertEqual(args[args.index("--track-status") + 1], "false")
                self.assertNotIn("--build-remote", args)
                events.append(("upload", args[args.index("--name") + 1]))
                return {"status": 4}
            self.assertEqual(args[:2], ["resource", "show"])
            return {"properties": {"state": mode["state"]}}

        self.lab.az = az
        self.lab.verify_function_bytes = Mock(side_effect=lambda target, task, path: events.append(("verify", task)))
        self.lab.stage_tasks("candidate")
        expected = [
            entry
            for task in ("scaling_task", "diagnostic_settings_task", "resources_task")
            for entry in (("upload", task), ("verify", task))
        ]
        self.assertEqual(events, expected)
        self.assertTrue(self.lab.state["paused"])
        mode["state"] = "Running"
        events.clear()
        self.lab.verify_function_bytes.reset_mock()
        with self.assertRaisesRegex(validation.ValidationError, "reactivated"):
            self.lab.stage_tasks("candidate")
        self.assertFalse(self.lab.state["paused"])
        self.assertEqual(events, [("upload", "scaling_task")])
        self.lab.verify_function_bytes.assert_not_called()

    def test_function_byte_observer_uses_private_aad_token_and_verifies_actual_bytes(self):
        self.lab.context()
        self.lab.config["mode"] = "fa"
        self.lab.state.update(control_plane_id="123456abcdef", paused=True)
        target = (
            self.lab.rg(self.lab.sub_b, self.config["control_plane_group"])
            + "/providers/Microsoft.Web/sites/scaling-task-123456abcdef"
        )
        package = self.root / "scaling_task.zip"
        contents = b"VERSION = 'candidate'\n"
        with zipfile.ZipFile(package, "w") as archive:
            archive.writestr("scaling_task/task.py", contents)
        self.lab.az = Mock(return_value={"accessToken": "SCM_TOKEN_CANARY"})
        self.lab.wait = lambda probe, seconds: self.assertTrue(probe())

        def open_request(request, *, timeout):
            self.assertEqual(
                request.full_url,
                "https://scaling-task-123456abcdef.scm.azurewebsites.net/api/vfs/site/wwwroot/scaling_task/task.py",
            )
            self.assertEqual(request.get_header("Authorization"), "Bearer SCM_TOKEN_CANARY")
            self.assertEqual(timeout, 30)
            return contextlib.nullcontext(io.BytesIO(contents))

        with patch.object(validation.urllib.request, "urlopen", side_effect=open_request):
            self.lab.verify_function_bytes(target, "scaling_task", package)
        self.lab.az.assert_called_once_with(
            [
                "account",
                "get-access-token",
                "--resource",
                "https://appservice.azure.com",
                "--subscription",
                self.lab.sub_b,
            ]
        )
        self.assertNotIn("SCM_TOKEN_CANARY", self.lab.path.read_text())
        self.assertNotIn("SCM_TOKEN_CANARY", str(self.lab.az.call_args_list))
        proof = next(value for key, value in self.lab.state["evidence"].items() if key.startswith("installed-"))
        self.assertEqual(proof["task_py_sha256"], validation.hashlib.sha256(contents).hexdigest())
        self.assertIn("observed_at", proof)
        self.assertEqual(self.lab.state.get("operations", []), [])

    def test_function_byte_observer_refuses_unowned_targets_and_permission_failure(self):
        self.lab.context()
        self.lab.state.update(control_plane_id="123456abcdef", paused=True)
        self.lab.az = Mock(return_value={"accessToken": "SCM_TOKEN_CANARY"})
        package = self.root / "task.zip"
        with self.assertRaisesRegex(validation.ValidationError, "expected owned"):
            self.lab.verify_function_bytes("/foreign/sites/scaling-task-123456abcdef", "scaling_task", package)
        self.lab.az.assert_not_called()
        target = (
            self.lab.rg(self.lab.sub_b, self.config["control_plane_group"])
            + "/providers/Microsoft.Web/sites/scaling-task-123456abcdef"
        )
        with zipfile.ZipFile(package, "w") as archive:
            archive.writestr("scaling_task/task.py", "candidate")
        for status in (401, 403):
            with (
                self.subTest(status=status),
                patch.object(
                    validation.urllib.request,
                    "urlopen",
                    side_effect=urllib.error.HTTPError(
                        "https://owned.scm.azurewebsites.net", status, "withheld", Message(), None
                    ),
                ),
                self.assertRaisesRegex(validation.ValidationError, "Cannot verify paused"),
            ):
                self.lab.verify_function_bytes(target, "scaling_task", package)
        self.assertNotIn("SCM_TOKEN_CANARY", self.lab.path.read_text())

    def test_fresh_initialization_reads_existing_scaler_inputs_without_allowing_their_mutation(self):
        entries = [
            {"name": "FORWARDER_IMAGE", "value": "existing/forwarder:unchanged"},
            {"name": "PII_SCRUBBER_RULES", "value": ""},
            {"name": "DD_API_KEY", "value": "SECRET_CANARY"},
        ]
        self.lab.state.update(paused=True, tasks={"scaling_task": "/owned/scaling"})
        for mode in ("caj", "fa"):
            with self.subTest(mode=mode):
                self.lab.config["mode"] = mode
                result = entries if mode == "fa" else {"properties": {"template": {"containers": [{"env": entries}]}}}
                calls = Mock(return_value=result)
                self.lab.az = calls
                self.assertEqual(
                    self.lab.task_setting("scaling_task", "FORWARDER_IMAGE"), "existing/forwarder:unchanged"
                )
                self.assertEqual(self.lab.task_setting("scaling_task", "PII_SCRUBBER_RULES"), "")
                calls.reset_mock()
                for task, key in (
                    ("scaling_task", "DD_API_KEY"),
                    ("resources_task", "FORWARDER_IMAGE"),
                    ("diagnostic_settings_task", "PII_SCRUBBER_RULES"),
                ):
                    with self.assertRaisesRegex(validation.ValidationError, "Unsupported lab task setting"):
                        self.lab.task_setting(task, key)
                for key in ("FORWARDER_IMAGE", "PII_SCRUBBER_RULES", "DD_API_KEY"):
                    with self.assertRaisesRegex(validation.ValidationError, "Unsupported lab task setting"):
                        self.lab.set_task_setting("scaling_task", key, "changed")
                calls.assert_not_called()
                self.assertEqual(self.lab.state["operations"], [])
                self.assertNotIn("SECRET_CANARY", self.lab.path.read_text())

    def test_lab_setting_update_and_restore_do_not_persist_unrelated_secrets(self):
        self.lab.config["mode"] = "fa"
        self.lab.state.update(paused=True, tasks={"resources_task": "/owned/task"})
        self.lab.wait_for_quiescence = Mock()
        current = {}

        def az(args):
            if args[:4] == ["functionapp", "config", "appsettings", "list"]:
                return [
                    {"name": "DD_API_KEY", "value": "SECRET_CANARY"},
                    *({"name": key, "value": value} for key, value in current.items()),
                ]
            if args[:4] == ["functionapp", "config", "appsettings", "set"]:
                path = Path(args[args.index("--settings") + 1][1:])
                self.assertEqual(path.stat().st_mode & 0o777, 0o600)
                current.update(json.loads(path.read_text()))
                return None
            if args[:4] == ["functionapp", "config", "appsettings", "delete"]:
                del current[args[args.index("--setting-names") + 1]]
                return None
            self.fail(str(args))

        self.lab.az = Mock(side_effect=az)
        self.lab.set_task_setting("resources_task", "RESOURCE_PROVIDER_CONFIGS", '{"logs_enabled_default":true}')
        self.lab.set_task_setting("resources_task", "RESOURCE_PROVIDER_CONFIGS", None)
        self.assertEqual(current, {})
        self.assertNotIn("SECRET_CANARY", self.lab.path.read_text())
        self.assertEqual(list(self.root.glob(".parameters-setting-*")), [])
        self.lab.az.reset_mock()
        with self.assertRaisesRegex(validation.ValidationError, "Unsupported lab task setting"):
            self.lab.set_task_setting("resources_task", "DD_API_KEY", "bad")
        self.lab.az.assert_not_called()

    def test_filter_proof_requires_metadata_and_actual_export_removal(self):
        source = self.lab.rg(self.lab.sub_a, "owned") + "/providers/Microsoft.Cdn/profiles/fixture"
        self.lab.state.update(setting_name="owned-setting", sources={source: {"subscription": self.lab.sub_a}})
        self.lab.cache = Mock(
            side_effect=lambda name: {self.lab.sub_a: {self.config["region"]: {source.lower(): {"include": False}}}}
            if name == "resources.json"
            else {}
        )
        self.lab.owned_setting = Mock(return_value=None)
        self.lab.check_filter_effects({source}, "removed")
        self.lab.owned_setting.return_value = {"name": "owned-setting"}
        with self.assertRaisesRegex(validation.ValidationError, "retains an owned export"):
            self.lab.check_filter_effects({source}, "stale")
        self.lab.cache = Mock(
            return_value={self.lab.sub_a: {self.config["region"]: {source.lower(): {"include": True}}}}
        )
        with self.assertRaisesRegex(validation.ValidationError, "Filter metadata differs"):
            self.lab.check_filter_effects({source}, "wrong-metadata")

    def test_buffer_observation_counts_unacknowledged_bytes_without_persisting_deadletters(self):
        config_id = "123456abcdef"
        self.lab.cache = Mock(
            return_value={self.lab.sub_a: {self.config["region"]: {"configurations": {config_id: "container_app"}}}}
        )
        self.lab.storage_auth = Mock(return_value=contextlib.nullcontext())
        self.lab.job_executions = Mock(
            return_value=[
                {"name": "run", "properties": {"status": "Succeeded", "startTime": "2026-12-04T00:00:00+00:00"}}
            ]
        )
        cursor = 5
        deadletters = [{"message": "AccountKey=PRIVATE_CANARY"}]
        size = 12
        grow_on_read = False

        def az(args):
            nonlocal size
            if args[:2] == ["resource", "show"]:
                return {"id": args[-1], "location": self.config["region"]}
            if args[:3] == ["storage", "container", "list"]:
                return [{"name": "dd-forwarder"}, {"name": "service-output"}]
            if args[:3] == ["storage", "blob", "list"]:
                self.assertEqual(args[args.index("--container-name") + 1], "service-output")
                self.assertEqual(args[args.index("--num-results") + 1], "*")
                self.assertEqual(args[args.index("--include") + 1], "sv")
                return [
                    {
                        "name": "file.json",
                        "properties": {
                            "contentLength": size,
                            "lastModified": "2026-12-04T00:01:00+00:00",
                            "creationTime": "2026-12-04T00:00:00+00:00",
                            "etag": str(size),
                        },
                    }
                ]
            if args[:3] == ["storage", "blob", "exists"]:
                return {"exists": True}
            if args[:3] == ["storage", "blob", "download"]:
                name = args[args.index("--name") + 1]
                path = Path(args[args.index("--file") + 1])
                self.assertEqual(path.stat().st_mode & 0o777, 0o600)
                path.write_text(
                    json.dumps({"service-output/file.json": cursor} if name == "cursors.json" else deadletters)
                )
                if grow_on_read:
                    size = 16
                return None
            self.fail(str(args))

        self.lab.az = az
        account = self.lab.observe_buffers("pending")["accounts"][0]
        self.assertEqual((account["pending_bytes"], account["deadletter_count"]), (7, 1))
        self.assertTrue(account["stable_blobs"])
        self.assertNotIn("PRIVATE_CANARY", self.lab.path.read_text())
        cursor, deadletters = 12, []
        account = self.lab.observe_buffers("acked")["accounts"][0]
        self.assertEqual((account["pending_bytes"], account["deadletter_count"]), (0, 0))
        grow_on_read = True
        account = self.lab.observe_buffers("late-write")["accounts"][0]
        self.assertEqual(account["pending_bytes"], 4)
        self.assertFalse(account["stable_blobs"])
        cursor = 17
        with self.assertRaisesRegex(validation.ValidationError, "cursor exceeds"):
            self.lab.observe_buffers("invalid-cursor")
        self.assertNotIn("buffers-invalid-cursor", self.lab.state["evidence"])

    def test_completed_input_ack_survives_unrelated_writes_but_requires_own_stability(self):
        config_id = "123456abcdef"
        self.lab.cache = Mock(
            return_value={self.lab.sub_a: {self.config["region"]: {"configurations": {config_id: "container_app"}}}}
        )
        self.lab.storage_auth = Mock(return_value=contextlib.nullcontext())
        self.lab.job_executions = Mock(return_value=[])

        def exercise(change):
            self.lab.state["buffer_acknowledgements"] = {}
            self.lab.state["evidence"] = {}
            phase, active_size, closed_etag = 0, 1, "closed-original"
            inventories = []

            def az(args):
                nonlocal active_size, closed_etag
                if args[:2] == ["resource", "show"]:
                    return {"id": args[-1], "location": self.config["region"]}
                if args[:3] == ["storage", "container", "list"]:
                    return [{"name": "output"}]
                if args[:3] == ["storage", "blob", "list"]:
                    recent = "00:55:00" if phase == 0 else "03:55:00"
                    closed = {
                        "name": "closed.json",
                        "properties": {
                            "contentLength": 12,
                            "etag": closed_etag,
                            "lastModified": "2026-12-04T00:10:00+00:00",
                            "creationTime": "2026-12-04T00:00:00+00:00",
                        },
                    }
                    active = {
                        "name": "active.json",
                        "properties": {
                            "contentLength": active_size,
                            "etag": str(active_size),
                            "lastModified": "2026-12-04T" + recent + "+00:00",
                            "creationTime": "2026-12-04T" + recent + "+00:00",
                        },
                    }
                    rows = [active] if change == "appeared" and not inventories else [closed, active]
                    inventories.append(copy.deepcopy(rows))
                    return rows
                if args[:3] == ["storage", "blob", "exists"]:
                    return {"exists": True}
                if args[:3] == ["storage", "blob", "download"]:
                    name = args[args.index("--name") + 1]
                    cursors = {"output/active.json": active_size}
                    if phase == 0:
                        cursors["output/closed.json"] = 12
                    Path(args[args.index("--file") + 1]).write_text(
                        json.dumps(cursors if name == "cursors.json" else [])
                    )
                    if name == "cursors.json":
                        active_size += 1
                        if change == "rewritten" and phase == 0:
                            closed_etag = "closed-replacement"
                    return None
                self.fail(str(args))

            self.lab.az = az
            clock = Mock(wraps=validation.datetime)
            clock.now.return_value = validation.datetime.fromisoformat("2026-12-04T01:00:00+00:00")
            with patch.object(validation, "datetime", clock):
                first = self.lab.observe_buffers("first-two-inputs")["accounts"][0]
            self.assertFalse(first["stable_blobs"])
            closed = next(row for row in first["blobs"] if row["blob"] == "closed.json")
            self.assertEqual((closed["cursor"], closed["bytes"]), (12, 12))
            original = next((row for row in inventories[0] if row["name"] == "closed.json"), None)
            observed = next(row for row in inventories[1] if row["name"] == "closed.json")
            self.assertEqual(original == observed, change == "unrelated")
            self.assertEqual(len(self.lab.state["buffer_acknowledgements"]), int(change == "unrelated"))
            phase = 1
            clock.now.return_value = validation.datetime.fromisoformat("2026-12-04T04:00:00+00:00")
            with patch.object(validation, "datetime", clock):
                second = self.lab.observe_buffers("after-cursor-expiry")["accounts"][0]
            self.assertFalse(second["stable_blobs"])
            expired = next(row for row in second["blobs"] if row["blob"] == "closed.json")
            self.assertFalse(expired["cursor_present"])
            self.assertEqual(expired["acknowledged_bytes"], 12 if change == "unrelated" else 0)
            self.assertEqual(second["pending_bytes"], 1 if change == "unrelated" else 13)

        for change in ("unrelated", "rewritten", "appeared"):
            with self.subTest(change=change):
                exercise(change)

    def test_legacy_unstable_inventory_does_not_prove_individual_acknowledgements(self):
        row = {
            "container": "output",
            "blob": "closed.json",
            "bytes": 12,
            "cursor": 12,
            "etag": "closed-original",
            "last_modified": "2026-12-04T00:10:00+00:00",
            "created_at": "2026-12-04T00:00:00+00:00",
        }
        for stable in (False, True):
            with self.subTest(legacy_account_stable=stable):
                self.lab.state["buffer_acknowledgements"] = {}
                self.lab.remember_buffer_acknowledgements(
                    {
                        "observed_at": "2026-12-04T01:00:00+00:00",
                        "accounts": [{"storage_id": "owned-storage", "stable_blobs": stable, "blobs": [row]}],
                    },
                    "buffers-legacy-observation",
                )
                self.assertEqual(len(self.lab.state["buffer_acknowledgements"]), int(stable))

    def test_expired_missing_cursor_requires_a_complete_unchanged_native_acknowledgement(self):
        config_id = "123456abcdef"
        storage = (
            self.lab.rg(self.lab.sub_a, self.config["control_plane_group"])
            + "/providers/Microsoft.Storage/storageAccounts/ddlogstorage"
            + config_id
        )
        self.lab.cache = Mock(
            return_value={self.lab.sub_a: {self.config["region"]: {"configurations": {config_id: "container_app"}}}}
        )
        self.lab.storage_auth = Mock(return_value=contextlib.nullcontext())
        self.lab.job_executions = Mock(return_value=[])
        original = {
            "container": "output",
            "blob": "data.json",
            "bytes": 12,
            "cursor": 12,
            "etag": "same-input",
            "last_modified": "2026-12-04T00:01:00+00:00",
            "created_at": "2026-12-04T00:00:00+00:00",
        }
        props = {}
        persisted = {}

        def az(args):
            if args[:2] == ["resource", "show"]:
                return {"id": args[-1], "location": self.config["region"]}
            if args[:3] == ["storage", "container", "list"]:
                return [{"name": "output"}]
            if args[:3] == ["storage", "blob", "list"]:
                return [{"name": "data.json", "properties": props}]
            if args[:3] == ["storage", "blob", "exists"]:
                return {"exists": True}
            if args[:3] == ["storage", "blob", "download"]:
                name = args[args.index("--name") + 1]
                Path(args[args.index("--file") + 1]).write_text(json.dumps(persisted if name == "cursors.json" else []))
                return None
            self.fail(str(args))

        self.lab.az = az
        cases = [
            ({}, {}, {}, 0),
            ({"created_at": None}, {}, {}, 0),
            ({}, {}, {"output/data.json": 0}, 12),
            ({}, {}, {"output/data.json": 4}, 8),
            ({"cursor": 5}, {}, {}, 12),
            ({}, {"etag": "replacement"}, {}, 12),
            ({}, {"contentLength": 13}, {}, 13),
            ({}, {"lastModified": "2026-12-04T00:02:00+00:00"}, {}, 12),
            ({}, {"creationTime": "2026-12-04T00:30:00+00:00"}, {}, 12),
            ({}, {"creationTime": "2026-12-04T02:00:01+00:00"}, {}, 12),
            (
                {"last_modified": "2026-12-04T03:50:00+00:00"},
                {"lastModified": "2026-12-04T03:50:00+00:00"},
                {},
                12,
            ),
            (
                {"last_modified": "2026-12-04T02:00:00+00:00"},
                {"lastModified": "2026-12-04T02:00:00+00:00"},
                {},
                0,
            ),
        ]
        clock = Mock(wraps=validation.datetime)
        clock.now.return_value = validation.datetime.fromisoformat("2026-12-04T04:00:00+00:00")
        for prior_changes, changes, persisted, pending in cases:
            with self.subTest(prior=prior_changes, current=changes, cursor=persisted):
                self.lab.state.pop("buffer_acknowledgements", None)
                prior_row = {**original, **prior_changes}
                if prior_row.get("created_at") is None:
                    prior_row.pop("created_at", None)
                self.lab.state["evidence"] = {
                    "buffers-earlier": {
                        "observed_at": "2026-12-04T03:55:00+00:00",
                        "accounts": [{"storage_id": storage, "stable_blobs": True, "blobs": [prior_row]}],
                    }
                }
                props = {
                    "contentLength": 12,
                    "etag": "same-input",
                    "lastModified": original["last_modified"],
                    "creationTime": original["created_at"],
                    **changes,
                }
                with patch.object(validation, "datetime", clock):
                    row = self.lab.observe_buffers("resumed")["accounts"][0]
                self.assertEqual(row["pending_bytes"], pending)
                self.assertEqual(row["blobs"][0]["cursor_present"], "output/data.json" in persisted)
                if pending == 0:
                    self.assertEqual(row["blobs"][0]["cursor"], 0)
                    proof = next(iter(self.lab.state["buffer_acknowledgements"].values()))
                    self.assertEqual(row["blobs"][0]["acknowledgement_evidence"]["sha256"], validation.digest(proof))
                    self.lab.state = json.loads(self.lab.path.read_text())
                    self.lab.state["evidence"].pop("buffers-earlier")
                    with patch.object(validation, "datetime", clock):
                        self.assertEqual(self.lab.observe_buffers("reloaded")["accounts"][0]["pending_bytes"], 0)

    def test_buffer_observation_refuses_unmonitored_cache_entries_before_reads(self):
        self.lab.cache = Mock(return_value={"unmonitored": {}})
        self.lab.az = Mock()
        with self.assertRaisesRegex(validation.ValidationError, "left the monitored subscriptions"):
            self.lab.observe_buffers("foreign")
        self.lab.az.assert_not_called()

    def test_export_manifest_preserves_prior_payloads_and_rejects_unresolved_sources(self):
        regional = (
            self.lab.rg(self.lab.sub_a, self.config["fixture_groups"][0]) + "/providers/Microsoft.Web/sites/owned"
        )
        global_source = (
            self.lab.rg(self.lab.sub_b, self.config["fixture_groups"][1])
            + "/providers/Microsoft.Network/trafficManagerProfiles/owned"
        )
        self.lab.state.update(
            paused=True,
            setting_name="datadog_log_forwarding_abc",
            sources={
                regional: {"subscription": self.lab.sub_a, "kind": "regional"},
                global_source: {"subscription": self.lab.sub_b, "kind": "tm"},
            },
        )
        for sub, group in zip((self.lab.sub_a, self.lab.sub_b), self.config["fixture_groups"], strict=True):
            self.lab.state["groups"][self.lab.rg(sub, group)] = {"absent_before": True}
        self.lab.group_owned = Mock(return_value=True)
        self.lab.wait_for_quiescence = Mock()
        inventory = {
            source.lower(): {"id": source, "parent_id": source, "location": location}
            for source, location in ((regional, self.config["region"]), (global_source, "Global"))
        }
        self.lab.source_inventory = Mock(
            side_effect=lambda sub: {
                key: value for key, value in inventory.items() if key.startswith("/subscriptions/" + sub + "/")
            }
        )
        self.lab.cache = Mock(
            return_value={
                sub: {self.config["region"]: {"resources": {source.lower(): config_id}}}
                for sub, source, config_id in (
                    (self.lab.sub_a, regional, "111111111111"),
                    (self.lab.sub_b, global_source, "222222222222"),
                )
            }
        )
        regional_setting = {
            "name": self.lab.state["setting_name"],
            "storageAccountId": self.lab.rg(self.lab.sub_a, self.config["control_plane_group"])
            + "/providers/Microsoft.Storage/storageAccounts/ddlogstorage111111111111",
            "logs": [{"category": "AppServiceHTTPLogs", "enabled": True}],
        }
        settings = {regional: regional_setting, global_source: None}
        self.lab.owned_setting = Mock(side_effect=lambda source: copy.deepcopy(settings[source]))
        baseline = self.lab.capture_exports("baseline")
        settings[global_source] = {
            "name": self.lab.state["setting_name"],
            "storageAccountId": self.lab.rg(self.lab.sub_b, self.config["control_plane_group"])
            + "/providers/Microsoft.Storage/storageAccounts/ddlogstorage222222222222",
            "logs": [{"category": "ProbeHealthStatusEvents", "enabled": True}],
        }
        candidate = {item["source_id"]: item for item in self.lab.capture_exports("candidate")["sources"]}
        self.assertEqual(candidate[regional]["before"], regional_setting)
        self.assertIsNone(candidate[global_source]["before"])
        self.assertEqual(self.lab.state["evidence"]["exports-baseline"], baseline)
        with self.assertRaisesRegex(validation.ValidationError, "immutable baseline"):
            self.lab.capture_exports("baseline")
        unmatched = (
            self.lab.rg(self.lab.sub_a, "foreign") + "/providers/Microsoft.Network/trafficManagerProfiles/foreign"
        )
        inventory[unmatched.lower()] = {"id": unmatched, "parent_id": unmatched, "location": "global"}
        settings[unmatched] = regional_setting
        with self.assertRaisesRegex(validation.ValidationError, "unmatched owned export"):
            self.lab.capture_exports("unmatched")
        self.assertIn("export-inventory", self.lab.state["cleanup_holds"])
        del inventory[unmatched.lower()]
        inventory[global_source.lower()]["absent_parent"] = {"resource_id": global_source}
        with self.assertRaisesRegex(validation.ValidationError, "deleted or missing; retain destinations"):
            self.lab.capture_exports("deleted")
        self.assertIn("export-inventory", json.loads(self.lab.path.read_text())["cleanup_holds"])
        self.assertEqual(self.lab.state["operations"], [])

    def export_stop_fixture(self):
        self.lab.state.update(paused=True, setting_name="datadog_log_forwarding_abc")
        self.lab.context()
        sources = [
            self.lab.rg(self.lab.sub_a, self.config["fixture_groups"][0]) + "/providers/Microsoft.Web/sites/control",
            self.lab.rg(self.lab.sub_b, self.config["fixture_groups"][1])
            + "/providers/Microsoft.Network/trafficManagerProfiles/late",
        ]
        settings: dict[str, Any] = {
            source: {
                "name": self.lab.state["setting_name"],
                "storageAccountId": "/owned/destination",
                "logs": [],
            }
            for source in sources
        }
        snapshot = {
            "complete": True,
            "sources": [
                {
                    "source_id": source,
                    "location": location,
                    "controlled": True,
                    "before": copy.deepcopy(settings[source]) if location != "global" else None,
                    "current": copy.deepcopy(settings[source]),
                }
                for source, location in zip(sources, (self.config["region"], "global"), strict=True)
            ],
        }
        for target in self.lab.group_ids():
            self.lab.state["groups"][target] = {
                "absent_before": True,
                "confirmed": True,
            }
        self.lab.group_owned = Mock(return_value=True)
        self.lab.wait_for_quiescence = Mock()
        self.lab.capture_exports = Mock(return_value=snapshot)
        self.lab.owned_setting = Mock(side_effect=lambda source: copy.deepcopy(settings[source]))
        return sources, settings, snapshot

    def test_forwarder_execution_reads_stay_in_the_destination_subscription(self):
        calls = Mock(return_value=[])
        self.lab.az = calls
        for sub in self.config["subscriptions"]:
            job = self.lab.rg(sub, self.config["control_plane_group"]) + "/providers/Microsoft.App/jobs/forwarder"
            self.assertEqual(self.lab.job_executions(job), [])
            args = calls.call_args.args[0]
            self.assertEqual(args[args.index("--subscription") + 1], sub)

    def test_export_stop_preserves_regional_route_and_retains_drain_hold_after_lost_response(
        self,
    ):
        (regional, global_source), settings, _ = self.export_stop_fixture()
        original_regional = copy.deepcopy(settings[regional])

        def deleted_before_timeout(args):
            self.assertEqual(args[:3], ["monitor", "diagnostic-settings", "delete"])
            self.assertEqual(args[args.index("--resource") + 1], global_source)
            self.assertEqual(args[args.index("--name") + 1], self.lab.state["setting_name"])
            settings[global_source] = None
            raise validation.CLIError("timeout")

        self.lab.az = deleted_before_timeout
        with self.assertRaises(validation.CLIError):
            self.lab.stop_exports()
        self.assertEqual(self.lab.state["operations"][-1]["status"], "uncertain")
        self.assertIn("export-stop", self.lab.state["cleanup_holds"])
        plan = self.lab.stop_exports()
        self.assertTrue(plan["complete"])
        capture = self.lab.capture_exports
        assert isinstance(capture, Mock)
        self.assertEqual(capture.call_count, 2)
        capture.assert_called_with("pre-stop")
        self.assertEqual(settings[regional], original_regional)
        self.assertEqual(len(self.lab.state["operations"]), 1)
        persisted = json.loads(self.lab.path.read_text())
        self.assertEqual(set(persisted["cleanup_holds"]), {"export-drain"})
        self.assertTrue(persisted["export_stop"]["complete"])

    def test_export_stop_rejects_drift_or_incomplete_inventory_before_mutation(self):
        (_, global_source), settings, snapshot = self.export_stop_fixture()
        snapshot["complete"] = False
        with self.assertRaisesRegex(validation.ValidationError, "complete post-quiescence"):
            self.lab.stop_exports()
        snapshot["complete"] = True
        settings[global_source]["storageAccountId"] = "/someone-else/destination"
        with self.assertRaisesRegex(validation.ValidationError, "changed after inventory"):
            self.lab.stop_exports()
        self.assertEqual(self.lab.state["operations"], [])
        self.assertIn("export-drain", self.lab.state["cleanup_holds"])

    def test_export_stop_restores_saved_owned_payload_without_modifying_other_settings(
        self,
    ):
        (_, global_source), settings, snapshot = self.export_stop_fixture()
        saved = {
            **settings[global_source],
            "storageAccountId": "/prior/destination",
            "logs": [{"category": "ProbeHealthStatusEvents", "enabled": True}],
        }
        snapshot["sources"][1]["before"] = copy.deepcopy(saved)

        def restore(args):
            self.assertEqual(args[:3], ["rest", "--method", "put"])
            payload_path = Path(args[args.index("--body") + 1][1:])
            self.assertEqual(payload_path.stat().st_mode & 0o777, 0o600)
            payload = json.loads(payload_path.read_text())
            self.assertEqual(
                payload,
                {"properties": {key: value for key, value in saved.items() if key != "name"}},
            )
            settings[global_source] = copy.deepcopy(saved)

        self.lab.az = restore
        self.assertTrue(self.lab.stop_exports()["complete"])
        self.assertEqual(settings[global_source], saved)
        self.assertEqual(self.lab.state["operations"][0]["label"], "restore inventoried owned export")
        self.assertIn("export-drain", self.lab.state["cleanup_holds"])

    def test_drain_waits_for_delayed_bytes_acknowledgements_and_a_second_quiet_window(self):
        (_, source), _, snapshot = self.export_stop_fixture()
        self.lab.state["sources"] = {source: {"kind": "tm", "subscription": self.lab.sub_b}}
        self.lab.state["export_stop"] = {
            "complete": True,
            "stopped_at": "2026-12-04T00:00:00+00:00",
            "snapshot": copy.deepcopy(snapshot),
            "changes": [],
        }
        self.lab.state["cleanup_holds"] = {"export-drain": {"reason": "pending"}}
        self.lab.state["evidence"]["blob-global"] = {"source": source, "observed_export_latency_seconds": 60}
        snapshot["sources"][1]["current"] = None
        storage = (
            self.lab.rg(self.lab.sub_b, self.config["control_plane_group"])
            + "/providers/Microsoft.Storage/storageAccounts/ddlogstorage123456abcdef"
        )
        regional = (
            self.lab.rg(self.lab.sub_b, self.config["fixture_groups"][1]) + "/providers/Microsoft.Web/sites/control"
        )
        self.lab.state["sources"][regional] = {"kind": "regional", "subscription": self.lab.sub_b}
        snapshot["sources"][0]["source_id"] = regional
        snapshot["sources"][0]["current"]["storageAccountId"] = storage
        self.lab.state["export_stop"]["snapshot"] = copy.deepcopy(snapshot)
        delayed = {"storage_id": storage, "container": "insights-logs-lfovalidation", "blob": "late.json", "bytes": 20}
        self.lab.cache = Mock(
            return_value={self.lab.sub_b: {self.config["region"]: {"resources": {source.lower(): "123456abcdef"}}}}
        )
        self.lab.rehearse_delayed_buffer = Mock(return_value=delayed)
        reads = 0

        def observe(label, *, catalog=None):
            nonlocal reads
            reads += 1
            row = {"container": "insights-logs-real", "blob": "input.json", "bytes": 10, "cursor": 10, "etag": "a"}
            if reads >= 4:
                row.update(
                    cursor=0,
                    cursor_present=False,
                    acknowledged_bytes=10,
                    acknowledgement_evidence={"sha256": "native-complete-input"},
                )
            regional_row = {
                "container": "insights-logs-regional",
                "blob": "resourceId=" + regional.upper() + "/y=2026/m=12/d=04/h=00/m=00/PT1H.json",
                "bytes": 100 + reads,
                "cursor": 101,
                "etag": str(reads),
            }
            blobs = [row, regional_row]
            if reads >= 3:
                blobs.append(
                    {
                        "container": delayed["container"],
                        "blob": delayed["blob"],
                        "bytes": 20,
                        "cursor": 0 if reads == 3 else 20,
                        "etag": "b",
                    }
                )
            return {
                "accounts": [
                    {
                        "storage_id": storage,
                        "subscription": self.lab.sub_b,
                        "region": self.config["region"],
                        "config_id": "123456abcdef",
                        "stable_blobs": True,
                        "stable_executions": reads != 5,
                        "pending_bytes": sum(row["bytes"] - row["cursor"] for row in blobs),
                        "deadletter_count": 0,
                        "blobs": blobs,
                        "executions": [{"status": "Succeeded", "started_at": "2026-12-04T00:05:00+00:00"}],
                    }
                ]
            }

        self.lab.observe_buffers = observe
        clock = {"now": 0}
        results = []
        budgets = []

        def wait(probe, seconds):
            budgets.append(seconds)
            for now in (0, 121, 122, 243) if len(budgets) == 1 else (244,):
                clock["now"] = now
                results.append(probe())

        self.lab.wait = wait
        with patch.object(validation.time, "monotonic", side_effect=lambda: clock["now"]):
            proof = self.lab.drain_feature_buffers()
        self.assertEqual(results, [False, False, False, True, True])
        self.assertEqual(budgets, [self.config["deadlines"]["export"], self.config["deadlines"]["export"] - 243])
        self.assertEqual(proof["quiet_window_seconds"], 121)
        self.assertEqual(proof["regional_cutoff_bytes"][0]["bytes"], 101)
        self.assertGreater(proof["observation"]["accounts"][0]["pending_bytes"], 0)
        self.assertEqual(set(self.lab.state["cleanup_holds"]), {"preserved-regional-routes"})
        self.assertIn("drain-accepted", self.lab.state["evidence"])
        self.lab.wait = lambda probe, seconds: self.assertTrue(probe())
        self.lab.require_retained_drain(proof)

        def late_global_write(label, *, catalog=None):
            observation = observe(label, catalog=catalog)
            observation["accounts"][0]["blobs"][0]["bytes"] += 1
            return observation

        self.lab.observe_buffers = late_global_write
        with self.assertRaisesRegex(validation.ValidationError, "input changed after drain"):
            self.lab.require_retained_drain(proof)

        reads = 0
        clock["now"] = 0
        budgets.clear()
        self.lab.config["deadlines"]["export"] = 243
        self.lab.observe_buffers = observe
        self.lab.wait = wait
        with (
            patch.object(validation.time, "monotonic", side_effect=lambda: clock["now"]),
            self.assertRaisesRegex(validation.ValidationError, "Final drain observation deadline expired"),
        ):
            self.lab.drain_feature_buffers()
        self.assertEqual(budgets, [243])
        self.assertIn("export-drain", self.lab.state["cleanup_holds"])
        self.assertNotIn("drain-accepted", self.lab.state["evidence"])

    def test_retained_drain_waits_for_running_forwarder_but_rejects_input_and_failure_changes(self):
        account = {
            "storage_id": "/owned/storage",
            "blobs": [{"container": "input", "blob": "data.json", "bytes": 12, "cursor": 12, "etag": "unchanged"}],
            "executions": [{"status": "Succeeded", "started_at": "2026-12-04T00:00:00+00:00"}],
            "stable_blobs": True,
            "stable_executions": True,
            "deadletter_count": 0,
        }
        proof = {"observation": {"accounts": [account]}, "preserved_regional_routes": [], "regional_cutoff_bytes": []}
        self.lab.state["evidence"]["drain-accepted"] = copy.deepcopy(proof)
        busy = copy.deepcopy(account)
        busy["stable_executions"] = False
        busy["executions"] = [{"status": "Running", "started_at": "2026-12-04T00:01:00+00:00"}]
        finished = copy.deepcopy(busy)
        finished["stable_executions"] = True
        finished["executions"][0]["status"] = "Succeeded"
        self.lab.observe_buffers = Mock(side_effect=[{"accounts": [busy]}, {"accounts": [finished]}])

        def wait(probe, seconds):
            self.assertEqual(seconds, self.config["deadlines"]["command"])
            self.assertFalse(probe())
            self.assertTrue(probe())

        self.lab.wait = wait
        self.lab.require_retained_drain(proof)
        for change in (
            lambda a: a["blobs"][0].update(etag="changed"),
            lambda a: a["blobs"][0].update(cursor=11),
            lambda a: a.update(deadletter_count=1),
            lambda a: a.update(stable_blobs=False),
            lambda a: a["executions"][0].update(status="Failed"),
        ):
            with self.subTest(change=change):
                bad = copy.deepcopy(finished)
                change(bad)
                self.lab.observe_buffers = Mock(return_value={"accounts": [bad]})
                with self.assertRaises(validation.ValidationError):
                    self.lab.require_retained_drain(proof)

    def test_drain_never_treats_disappearing_or_regressing_data_as_acknowledged(self):
        (_, source), _, snapshot = self.export_stop_fixture()
        snapshot["sources"] = [item for item in snapshot["sources"] if item["location"] == "global"]
        self.lab.state["sources"] = {source: {"kind": "tm"}}
        self.lab.state["export_stop"] = {
            "complete": True,
            "stopped_at": "2026-12-04T00:00:00+00:00",
            "snapshot": snapshot,
        }
        self.lab.state["evidence"]["blob-global"] = {"source": source, "observed_export_latency_seconds": 60}
        original = {"container": "input", "blob": "data.json", "bytes": 12, "cursor": 5}

        def observation(rows):
            return {
                "accounts": [
                    {
                        "storage_id": "/owned/storage",
                        "blobs": rows,
                        "executions": [],
                        "pending_bytes": 7,
                        "deadletter_count": 0,
                        "stable_blobs": True,
                        "stable_executions": True,
                    }
                ]
            }

        for rows in ([], [{**original, "bytes": 10}], [{**original, "cursor": 4}]):
            with self.subTest(rows=rows):
                self.lab.observe_buffers = Mock(side_effect=[observation([original]), observation(rows)])

                def wait(probe, seconds):
                    self.assertFalse(probe())
                    probe()

                self.lab.wait = wait
                with self.assertRaisesRegex(validation.ValidationError, "during drain"):
                    self.lab.drain_feature_buffers()
                self.assertIn("export-drain", self.lab.state["cleanup_holds"])
                self.assertNotIn("drain-accepted", self.lab.state["evidence"])
                self.assertEqual(self.lab.state["operations"], [])

    def test_delayed_writer_uses_owned_assignment_and_the_forwarder_json_line_contract(self):
        (_, source), _, _ = self.export_stop_fixture()
        config_id = "123456abcdef"
        self.lab.state["control_plane_id"] = "123456abcdef"
        self.lab.state["sources"] = {source: {"kind": "tm", "subscription": self.lab.sub_b}}
        self.lab.cache = Mock(
            return_value={self.lab.sub_b: {self.config["region"]: {"resources": {source.lower(): config_id}}}}
        )
        account = {
            "subscription": self.lab.sub_b,
            "region": self.config["region"],
            "config_id": config_id,
            "storage_id": self.lab.rg(self.lab.sub_b, self.config["control_plane_group"])
            + "/providers/Microsoft.Storage/storageAccounts/ddlogstorage"
            + config_id,
        }
        saved = {}

        def az(args):
            if args[:3] == ["storage", "container", "create"]:
                self.assertEqual(args[args.index("--public-access") + 1], "off")
                return {"created": True}
            if args[:3] == ["storage", "blob", "upload"]:
                path = Path(args[args.index("--file") + 1])
                self.assertEqual(path.stat().st_mode & 0o777, 0o600)
                raw = path.read_text()
                self.assertEqual(len(raw.splitlines()), 1)
                saved.update(
                    raw=raw,
                    record=json.loads(raw),
                    blob=args[args.index("--name") + 1],
                    container=args[args.index("--container-name") + 1],
                )
                self.assertEqual(args[args.index("--overwrite") + 1], "false")
                return {}
            if args[:3] == ["storage", "blob", "show"]:
                return {"properties": {"contentLength": len(saved["raw"].encode())}}
            self.fail(str(args))

        self.lab.az = az
        self.lab.storage_auth = Mock(return_value=contextlib.nullcontext())

        def search(payload):
            expected_tags = ["forwarder:lfo", "control_plane_id:123456abcdef", "config_id:123456abcdef"]
            event = {
                "id": "forwarded",
                "attributes": {
                    "message": saved["record"]["properties"]["message"],
                    "tags": expected_tags,
                    "attributes": {"originContainer": saved["container"], "originBlob": saved["blob"]},
                },
            }
            foreign = copy.deepcopy(event)
            foreign["id"] = "foreign-forwarder"
            foreign["attributes"]["tags"][1] = "control_plane_id:000000000000"
            wrong_blob = copy.deepcopy(event)
            wrong_blob["id"] = "another-blob"
            wrong_blob["attributes"]["attributes"]["originBlob"] = "another.json"
            return {"data": [foreign, wrong_blob, event]}

        self.lab.datadog_search = Mock(side_effect=search)
        self.lab.wait = lambda probe, seconds: self.assertTrue(probe())
        proof = self.lab.rehearse_delayed_buffer(account)
        self.assertEqual(proof["datadog_event_ids"], ["forwarded"])
        self.assertEqual(saved["record"]["resourceId"], source)
        self.assertEqual(saved["blob"][11:-37].lower(), source.lower())
        self.assertIn("operator-injected", proof["kind"])
        count = len(self.lab.state["operations"])
        with self.assertRaisesRegex(validation.ValidationError, "differs from assignments"):
            self.lab.rehearse_delayed_buffer({**account, "storage_id": "/foreign/storage"})
        self.assertEqual(len(self.lab.state["operations"]), count)

    def test_unknown_export_latency_keeps_drain_hold_and_never_injects_or_mutates(self):
        (_, source), _, _ = self.export_stop_fixture()
        self.lab.state["sources"] = {source: {"kind": "tm"}}
        self.lab.state["export_stop"] = {"complete": True, "stopped_at": "2026-12-04T00:00:00+00:00"}
        self.lab.rehearse_delayed_buffer = Mock()
        with self.assertRaisesRegex(validation.ValidationError, "measured native export latency"):
            self.lab.drain_feature_buffers()
        self.assertIn("export-drain", self.lab.state["cleanup_holds"])
        self.assertEqual(self.lab.state["operations"], [])
        self.assertNotIn("drain-accepted", self.lab.state["evidence"])

    def test_full_owned_export_stop_includes_regional_and_preserves_prior_payloads(self):
        sources, settings, snapshot = self.export_stop_fixture()

        def delete(args):
            self.assertEqual(args[:3], ["monitor", "diagnostic-settings", "delete"])
            settings[args[args.index("--resource") + 1]] = None

        self.lab.az = delete
        plan = self.lab.stop_exports(all_lab=True)
        self.assertEqual(plan["scope"], "owned-lab")
        self.assertEqual({item["source_id"] for item in plan["changes"]}, set(sources))
        self.assertTrue(all(setting is None for setting in settings.values()))
        self.assertIsNotNone(plan["snapshot"]["sources"][0]["current"])
        self.assertEqual(plan["snapshot"], snapshot)
        self.assertIn("export-drain", self.lab.state["cleanup_holds"])

    def test_full_export_stop_refuses_a_source_outside_created_fixture_scopes(self):
        _, _, snapshot = self.export_stop_fixture()
        snapshot["sources"][0]["source_id"] = (
            self.lab.rg(self.lab.sub_a, "foreign") + "/providers/Microsoft.Web/sites/control"
        )
        with self.assertRaisesRegex(validation.ValidationError, "restricted to created fixture scopes"):
            self.lab.stop_exports(all_lab=True)
        self.assertEqual(self.lab.state["operations"], [])
        self.assertIn("export-stop", self.lab.state["cleanup_holds"])

    def test_owned_catalog_includes_unassigned_pairs_and_refuses_missing_or_unpaired_outputs(self):
        self.lab.state["paused"] = True
        for target in self.lab.installer_group_ids():
            self.lab.state["groups"][target] = {"confirmed": True, "absent_before": True}
        self.lab.group_owned = Mock(return_value=True)
        self.lab.wait_for_quiescence = Mock()
        active, orphan = "111111111111", "222222222222"
        self.lab.cache = Mock(
            return_value={self.lab.sub_a: {self.config["region"]: {"configurations": {active: "storageaccount"}}}}
        )
        group = self.lab.rg(self.lab.sub_a, self.config["control_plane_group"])
        rows = [
            {
                "id": group + "/providers/" + kind + "/" + name,
                "type": kind,
                "name": name,
                "location": self.config["region"],
            }
            for cid in (active, orphan)
            for kind, name in (
                ("Microsoft.Storage/storageAccounts", "ddlogstorage" + cid),
                ("Microsoft.App/jobs", "dd-log-forwarder-" + cid),
            )
        ]
        self.lab.az = Mock(
            side_effect=lambda args: rows if args[args.index("--subscription") + 1] == self.lab.sub_a else []
        )
        catalog = self.lab.forwarder_catalog("complete")
        self.assertEqual(set(catalog[self.lab.sub_a][self.config["region"]]["configurations"]), {active, orphan})
        removed = rows.pop()
        with self.assertRaisesRegex(validation.ValidationError, "Unpaired"):
            self.lab.forwarder_catalog("unpaired")
        rows.append(removed)
        rows[:] = [row for row in rows if not row["name"].endswith(active)]
        with self.assertRaisesRegex(validation.ValidationError, "assigned destination is missing"):
            self.lab.forwarder_catalog("missing-assigned")
        self.assertEqual(self.lab.state["operations"], [])

    def test_full_shutdown_requires_all_export_and_destination_checks_before_releasing_hold(self):
        events = []
        catalog = {"owned": "catalog"}
        self.lab.pause = Mock(side_effect=lambda: events.append("pause"))
        self.lab.forwarder_catalog = Mock(side_effect=lambda label: events.append(label) or catalog)
        stop = Mock(side_effect=lambda **kwargs: events.append("stop-all") or {})
        drain = Mock(side_effect=lambda **kwargs: events.append("drain-all") or {"destination_cleanup_scope": "all"})
        self.lab.stop_exports = stop
        self.lab.drain_feature_buffers = drain
        proof = self.lab.shutdown_lab()
        self.assertEqual(events, ["pause", "shutdown-before", "stop-all", "drain-all", "shutdown-after"])
        stop.assert_called_once_with(all_lab=True)
        drain.assert_called_once_with(preserve_regional=False, catalog=catalog)
        self.assertEqual(proof["drain"]["destination_cleanup_scope"], "all")
        self.assertNotIn("cleanup_holds", self.lab.state)
        self.lab.forwarder_catalog = Mock(side_effect=[catalog, {"different": "catalog"}])
        with self.assertRaisesRegex(validation.ValidationError, "destinations changed"):
            self.lab.shutdown_lab()
        self.assertIn("lab-shutdown", self.lab.state["cleanup_holds"])

    def test_full_drain_uses_baseline_regional_latency_and_requires_every_owned_export_stopped(self):
        (regional, global_source), _, snapshot = self.export_stop_fixture()
        snapshot["sources"][1]["current"] = None
        self.lab.state["sources"] = {
            regional: {"kind": "regional", "subscription": self.lab.sub_a},
            global_source: {"kind": "tm", "subscription": self.lab.sub_b},
        }
        self.lab.state["export_stop"] = {
            "scope": "owned-lab",
            "complete": True,
            "stopped_at": "2026-12-04T00:00:00+00:00",
            "snapshot": copy.deepcopy(snapshot),
            "changes": [{"source_id": regional, "restore": None}],
        }
        prior_regional = snapshot["sources"][0]["current"]
        snapshot["sources"][0]["current"] = None
        self.lab.state["cleanup_holds"] = {
            "preserved-regional-routes": {"reason": "regional active"},
            "teardown": {"reason": "Full disposal still needs its fence and export recheck"},
        }
        self.lab.state["evidence"]["blob-regional"] = {"source": regional, "observed_export_latency_seconds": 60}
        config_id = "111111111111"
        self.lab.cache = Mock(
            return_value={self.lab.sub_a: {self.config["region"]: {"resources": {regional.lower(): config_id}}}}
        )
        catalog = {self.lab.sub_a: {self.config["region"]: {"configurations": {config_id: "storageaccount"}}}}
        storage = (
            self.lab.rg(self.lab.sub_a, self.config["control_plane_group"])
            + "/providers/Microsoft.Storage/storageAccounts/ddlogstorage"
            + config_id
        )
        delayed = {"storage_id": storage, "container": "validation", "blob": "delayed.json", "bytes": 20}
        injection = Mock(return_value=delayed)
        self.lab.rehearse_delayed_buffer = injection
        reads = 0

        def observe(label, *, catalog=None):
            nonlocal reads
            reads += 1
            blobs = [{"container": "regional", "blob": "input.json", "bytes": 10, "cursor": 10}]
            if reads >= 3:
                blobs.append(
                    {
                        "container": delayed["container"],
                        "blob": delayed["blob"],
                        "bytes": 20,
                        "cursor": 0 if reads == 3 else 20,
                    }
                )
            return {
                "accounts": [
                    {
                        "storage_id": storage,
                        "subscription": self.lab.sub_a,
                        "region": self.config["region"],
                        "config_id": config_id,
                        "blobs": blobs,
                        "stable_blobs": True,
                        "stable_executions": True,
                        "deadletter_count": 0,
                        "pending_bytes": sum(row["bytes"] - row["cursor"] for row in blobs),
                        "executions": [{"status": "Succeeded", "started_at": "2026-12-04T00:05:00+00:00"}],
                    }
                ]
            }

        self.lab.observe_buffers = observe
        clock = {"now": 0}

        def wait(probe, seconds):
            for index, now in enumerate((0, 121, 122, 243)):
                clock["now"] = now
                self.assertEqual(probe(), index == 3)

        self.lab.wait = wait
        with patch.object(validation.time, "monotonic", side_effect=lambda: clock["now"]):
            proof = self.lab.drain_feature_buffers(preserve_regional=False, catalog=catalog)
            self.assertEqual(proof["destination_cleanup_scope"], "all")
            self.assertEqual(proof["measured_export_latencies"], [{"source": regional.lower(), "seconds": 60}])
            self.assertEqual(set(self.lab.state["cleanup_holds"]), {"teardown"})
            self.assertEqual(injection.call_args.kwargs, {"allow_regional": True})
            reads = 0
            snapshot["sources"][0]["current"] = prior_regional
            with self.assertRaisesRegex(validation.ValidationError, "every inventoried owned export"):
                self.lab.drain_feature_buffers(preserve_regional=False, catalog=catalog)
        self.assertIn("export-drain", self.lab.state["cleanup_holds"])
        self.assertNotIn("drain-accepted", self.lab.state["evidence"])

    def assert_minutely_drain(
        self,
        sample_seconds: int,
        first_read_offset: int,
        inventory_seconds: int,
        *,
        change_inputs: str | None = None,
        restore_export: bool = False,
    ):
        run = self.root / f"cadence-{sample_seconds}-{first_read_offset}-{inventory_seconds}-{change_inputs}"
        run.mkdir()
        self.lab = validation.Lab(run, self.config, self.azure)
        (regional, global_source), _, snapshot = self.export_stop_fixture()
        before = copy.deepcopy(snapshot)
        for item in snapshot["sources"]:
            item["current"] = None
        self.lab.state["sources"] = {
            regional: {"kind": "regional", "subscription": self.lab.sub_a},
            global_source: {"kind": "tm", "subscription": self.lab.sub_b},
        }
        self.lab.state["export_stop"] = {
            "scope": "owned-lab",
            "complete": True,
            "stopped_at": "2026-12-04T00:00:00+00:00",
            "snapshot": before,
            "changes": [{"source_id": regional, "restore": None}],
        }
        for label, source in (("regional", regional), ("global", global_source)):
            self.lab.state["evidence"]["blob-" + label] = {"source": source, "observed_export_latency_seconds": 60}
        self.lab.config["deadlines"]["export"] = 1800
        config_id, storage = "111111111111", "/owned/destination"
        self.lab.cache = Mock(
            return_value={self.lab.sub_a: {self.config["region"]: {"resources": {regional.lower(): config_id}}}}
        )
        clock = {"now": 0}
        injected = False
        inputs_changed = False
        scans = 0

        def inject(*args, **kwargs):
            nonlocal injected
            injected = True
            return {"storage_id": storage, "container": "validation", "blob": "delayed.json", "bytes": 20}

        def capture(label):
            nonlocal inputs_changed, scans
            scans += 1
            clock["now"] += inventory_seconds
            if scans == 1 and change_inputs:
                inputs_changed = True
            if scans == 2 and restore_export:
                snapshot["sources"][1]["current"] = copy.deepcopy(before["sources"][1]["current"])
            return snapshot

        def observe(label, *, catalog=None):
            first_execution_read = clock["now"] + first_read_offset
            clock["now"] += sample_seconds
            last_execution_read = clock["now"]
            stable = (
                first_execution_read // 60 == last_execution_read // 60
                and first_execution_read % 60 >= 20
                and last_execution_read % 60 >= 20
            )
            blobs = [{"container": "input", "blob": "data.json", "bytes": 10, "cursor": 10}]
            if inputs_changed:
                if change_inputs == "append":
                    blobs.append({"container": "input", "blob": "late.json", "bytes": 5, "cursor": 5})
                else:
                    blobs[0]["etag"] = "changed-during-inventory"
            if injected:
                blobs.append({"container": "validation", "blob": "delayed.json", "bytes": 20, "cursor": 20})
            return {
                "accounts": [
                    {
                        "storage_id": storage,
                        "subscription": self.lab.sub_a,
                        "region": self.config["region"],
                        "config_id": config_id,
                        "blobs": blobs,
                        "stable_blobs": True,
                        "stable_executions": stable,
                        "deadletter_count": 0,
                        "pending_bytes": 0,
                        "executions": [
                            {
                                "status": "Succeeded" if last_execution_read % 60 >= 20 else "Running",
                                "started_at": "2026-12-04T00:05:00+00:00",
                            }
                        ],
                    }
                ]
            }

        def sleep(seconds):
            clock["now"] += seconds

        self.lab.rehearse_delayed_buffer = inject
        self.lab.capture_exports = Mock(side_effect=capture)
        self.lab.observe_buffers = observe
        with (
            patch.object(validation.time, "monotonic", side_effect=lambda: clock["now"]),
            patch.object(validation.time, "sleep", side_effect=sleep),
        ):
            proof = self.lab.drain_feature_buffers(preserve_regional=False, catalog={})
        self.assertTrue(injected)
        self.assertEqual(proof["destination_cleanup_scope"], "all")
        self.assertLess(clock["now"], self.lab.config["deadlines"]["export"])
        self.assertNotIn("export-drain", self.lab.state.get("cleanup_holds", {}))
        self.assertEqual(self.lab.state["evidence"]["drain-accepted"], proof)

    def test_full_drain_completes_with_healthy_minutely_forwarding_executions(self):
        for sample, first_read, inventory in ((35, 16, 75), (44, 11, 95)):
            with self.subTest(sample=sample, first_read=first_read, inventory=inventory):
                self.assert_minutely_drain(sample, first_read, inventory)

    def test_final_export_inventory_is_repeated_when_inputs_change_while_forwarding_finishes(self):
        for change in ("append", "metadata"):
            with self.subTest(change=change):
                with self.assertRaisesRegex(validation.ValidationError, "every inventoried owned export"):
                    self.assert_minutely_drain(44, 11, 95, change_inputs=change, restore_export=True)
                assert isinstance(self.lab.capture_exports, Mock)
                self.assertEqual(self.lab.capture_exports.call_count, 2)
                self.assertIn("export-drain", self.lab.state.get("cleanup_holds", {}))
                self.assertNotIn("drain-accepted", self.lab.state["evidence"])

    def test_cache_inventory_uses_product_names_and_rejects_unknown_or_versioned_blobs(self):
        self.lab.state["cache_account"] = "lfostorage111111111111"
        self.lab.storage_auth = Mock(return_value=contextlib.nullcontext())
        row = {"name": "resources.json", "properties": {"etag": "original", "contentLength": 2}}
        self.lab.az = Mock(return_value=[row])
        self.assertEqual(self.lab.cache_blob_inventory(), [row])
        for invalid in (
            {**row, "name": "unknown.json"},
            {**row, "snapshot": "snapshot"},
            {**row, "versionId": "version"},
        ):
            self.lab.az = Mock(return_value=[invalid])
            with self.assertRaisesRegex(validation.ValidationError, "Unknown, versioned or snapshotted"):
                self.lab.cache_blob_inventory()
        self.assertEqual(self.lab.state["operations"], [])

    def fresh_reset_fixture(self, name):
        config = copy.deepcopy(self.config)
        config["scenario"] = "fresh"
        root = self.root / ("fresh-" + name)
        root.mkdir(mode=0o700)
        self.lab = validation.Lab(root, config, FakeAzure(config))
        group = self.lab.rg(self.lab.sub_b, config["control_plane_group"])
        job = group + "/providers/Microsoft.App/jobs/dd-log-forwarder-111111111111"
        storage = group + "/providers/Microsoft.Storage/storageAccounts/ddlogstorage111111111111"
        preserved = [
            {"id": group + "/providers/Microsoft.App/managedEnvironments/shared", "location": config["region"]}
        ]
        archive = root / "fresh-cache-archive"
        archive.mkdir(mode=0o700)
        path = archive / "resources.json"
        path.touch(mode=0o600)
        path.write_bytes(b"{}")
        proof = {"destination_cleanup_scope": "all"}
        manifest = {
            "phase": "prepared",
            "destinations": [job, storage],
            "deleted": [],
            "preserved": preserved,
            "full_drain_sha256": validation.digest(proof),
            "cache_blobs": [
                {
                    "name": "resources.json",
                    "etag": "original-etag",
                    "path": str(path),
                    "sha256": validation.file_digest(path),
                }
            ],
        }
        self.lab.state.update(paused=True, cache_account="lfostorage111111111111", fresh_reset=manifest)
        self.lab.state["evidence"].update(
            {
                "lab-shutdown": {"drain": proof},
                "owned-forwarder-catalog-shutdown-before": {"resources": [{"job_id": job, "storage_id": storage}]},
            }
        )
        self.lab.wait_for_quiescence = Mock()
        self.lab.require_exports_stopped = Mock()
        self.lab.preserved_infrastructure = Mock(return_value=preserved)
        self.lab.capture_grants = Mock()
        self.lab.storage_auth = Mock(return_value=contextlib.nullcontext())
        remaining = {job, storage}
        mode = {"cache": True, "etag": "original-etag", "lose_job_response": False, "fail_storage_once": False}
        events = []
        self.lab.cache_blob_inventory = Mock(
            side_effect=lambda: [{"name": "resources.json", "properties": {"etag": mode["etag"], "contentLength": 2}}]
            if mode["cache"]
            else []
        )

        def az(args):
            if args[:2] == ["resource", "list"]:
                return [
                    {
                        "id": target,
                        "name": target.rsplit("/", 1)[-1],
                        "type": "Microsoft.App/jobs" if target == job else "Microsoft.Storage/storageAccounts",
                    }
                    for target in remaining
                    if target.split("/")[2] == args[args.index("--subscription") + 1]
                ]
            if args[:2] == ["resource", "show"]:
                if args[-1] in remaining:
                    return {"id": args[-1]}
                raise validation.CLIError("not-found")
            if args[:3] == ["containerapp", "job", "delete"]:
                self.assertEqual(args[args.index("--name") + 1], job.rsplit("/", 1)[-1])
                events.append("delete-job")
                remaining.remove(job)
                if mode["lose_job_response"]:
                    mode["lose_job_response"] = False
                    raise validation.CLIError("timeout")
                return None
            if args[:3] == ["storage", "account", "delete"]:
                self.assertEqual(args[args.index("--ids") + 1], storage)
                events.append("delete-storage")
                if mode["fail_storage_once"]:
                    mode["fail_storage_once"] = False
                    raise validation.CLIError("forbidden")
                remaining.remove(storage)
                return None
            if args[:3] == ["storage", "blob", "exists"]:
                return {"exists": mode["cache"]}
            if args[:3] == ["storage", "blob", "delete"]:
                self.assertEqual(args[args.index("--if-match") + 1], "original-etag")
                self.assertEqual(args[args.index("--name") + 1], "resources.json")
                events.append("delete-cache")
                mode["cache"] = False
                return None
            if args[:3] == ["storage", "blob", "download"]:
                self.assertEqual(args[args.index("--if-match") + 1], "original-etag")
                Path(args[args.index("--file") + 1]).write_bytes(b"{}")
                return None
            self.fail(str(args))

        self.lab.az = az
        self.lab.wait = lambda probe, seconds: self.assertTrue(probe())
        return manifest, remaining, mode, events

    def test_fresh_reset_archives_etags_and_deletes_only_recorded_outputs_and_caches(self):
        _, remaining, mode, events = self.fresh_reset_fixture("archive")
        self.lab.state.pop("fresh_reset")
        proof = self.lab.state["evidence"]["lab-shutdown"]["drain"]
        self.lab.shutdown_lab = Mock(return_value={"drain": proof})
        manifest = self.lab.reset_fresh_lab()
        self.assertEqual(manifest["phase"], "reset-complete")
        self.assertEqual(events, ["delete-job", "delete-storage", "delete-cache"])
        self.assertEqual(remaining, set())
        self.assertFalse(mode["cache"])
        archived = Path(manifest["cache_blobs"][0]["path"])
        self.assertEqual((archived.read_bytes(), archived.stat().st_mode & 0o777), (b"{}", 0o600))
        self.assertNotIn("cleanup_holds", self.lab.state)

    def test_fresh_reset_resumes_lost_delete_response_without_repeating_deletion(self):
        manifest, remaining, mode, events = self.fresh_reset_fixture("lost")
        mode["lose_job_response"] = True
        with self.assertRaises(validation.CLIError):
            self.lab.reset_fresh_lab()
        self.assertIn("fresh-reset", self.lab.state["cleanup_holds"])
        self.lab.reset_fresh_lab()
        self.assertEqual(events, ["delete-job", "delete-storage", "delete-cache"])
        self.assertEqual(manifest["phase"], "reset-complete")
        self.assertFalse(remaining)
        self.assertEqual(self.lab.state["operations"][0]["status"], "resolved-by-absence")

    def test_fresh_reset_rejects_changed_cache_and_recreated_or_foreign_targets(self):
        for fault, reason in (
            ("etag", "cache writer changed"),
            ("foreign", "outside the exact owned"),
            ("archive", "Archived cache bytes changed"),
        ):
            with self.subTest(fault=fault):
                manifest, _, mode, events = self.fresh_reset_fixture(fault)
                if fault == "etag":
                    mode["etag"] = "new-etag"
                elif fault == "foreign":
                    manifest["destinations"][0] = (
                        self.lab.rg(self.lab.sub_b, "foreign")
                        + "/providers/Microsoft.App/jobs/dd-log-forwarder-111111111111"
                    )
                else:
                    Path(manifest["cache_blobs"][0]["path"]).write_bytes(b"changed")
                with self.assertRaisesRegex(validation.ValidationError, reason):
                    self.lab.reset_fresh_lab()
                self.assertEqual(events, [])
        manifest, remaining, mode, events = self.fresh_reset_fixture("replacement")
        mode["fail_storage_once"] = True
        with self.assertRaises(validation.CLIError):
            self.lab.reset_fresh_lab()
        remaining.add(manifest["destinations"][0])
        with self.assertRaisesRegex(validation.ValidationError, "reappeared"):
            self.lab.reset_fresh_lab()
        self.assertEqual(events, ["delete-job", "delete-storage"])

    def test_upgrade_and_recovery_can_never_reset_owned_state(self):
        self.lab.state["paused"] = True
        for scenario in ("upgrade", "recovery"):
            self.lab.config["scenario"] = scenario
            with self.assertRaisesRegex(validation.ValidationError, "forbidden"):
                self.lab.reset_fresh_lab()
        self.assertEqual(self.lab.state["operations"], [])

    def fresh_replay_fixture(self, name):
        manifest, remaining, mode, events = self.fresh_reset_fixture("replay-" + name)
        remaining.clear()
        mode.update(cache=False, script=True, script_state="Succeeded", lose_replay_response=False, shared_trace=True)
        manifest["phase"] = "reset-complete"
        manifest["completed_at"] = "2026-12-04T00:00:00+00:00"
        self.lab.state.update(phase="candidate-transition", control_plane_id="123456abcdef")
        group = self.lab.rg(self.lab.sub_b, self.config["control_plane_group"])
        script = group + "/providers/Microsoft.Resources/deploymentScripts/initialRun"
        identity = group + "/providers/Microsoft.ManagedIdentity/userAssignedIdentities/initialRunIdentity123456abcdef"
        self.lab.state["tasks"] = {
            task: group + "/providers/Microsoft.App/jobs/" + task for task in (*validation.TASKS, "deployer_task")
        }
        self.lab.state["evidence"]["initial-script-baseline"] = {
            "id": script,
            "identity": identity,
            "status": "Succeeded",
        }
        source = (
            self.lab.rg(self.lab.sub_b, self.config["fixture_groups"][1])
            + "/providers/Microsoft.Network/trafficManagerProfiles/global"
        )
        self.lab.state["sources"] = {source: {"subscription": self.lab.sub_b, "kind": "tm"}}
        installer = self.lab.root / "pinned-installer"
        installer.mkdir()
        module = installer / "initial_run.bicep"
        module.write_text("param initialRunIdentity string\n")
        self.lab.installer = Mock(return_value=installer)
        self.lab.exists = Mock(side_effect=lambda target: mode["script"] if target == script else target in remaining)
        self.lab.stage_tasks = Mock(side_effect=lambda phase: events.append("stage-" + phase))
        self.lab.verify_staged_tasks = Mock(side_effect=lambda phase: events.append("verify-" + phase))
        self.lab.forwarder_catalog = Mock(return_value={})
        self.lab.task_setting = Mock(
            side_effect=lambda task, key: {"FORWARDER_IMAGE": "existing/forwarder:image", "PII_SCRUBBER_RULES": "{}"}[
                key
            ]
        )
        self.lab.stage_script = Mock(return_value=("https://private.blob.core.windows.net", "FAKE_SAS_CANARY"))
        self.lab.job_executions = Mock(
            side_effect=lambda target: [{"name": "previous", "properties": {"status": "Failed"}}]
            + ([{"name": "replay-updater", "properties": {"status": "Failed"}}] if mode["cache"] else [])
        )

        def az(args):
            if args[:2] == ["resource", "show"]:
                return {
                    "id": script,
                    "identity": {"userAssignedIdentities": {identity: {}}},
                    "properties": {"provisioningState": mode["script_state"]},
                }
            if args[:2] == ["deployment-scripts", "delete"]:
                events.append("delete-old-script")
                mode["script"] = False
                return None
            if args[:3] == ["deployment", "group", "create"]:
                saved = json.loads(self.lab.path.read_text())
                self.assertEqual(saved["fresh_reset"]["phase"], "replay-pending")
                self.assertIn(saved["fresh_reset"]["replay_deployment"], saved["deployments"])
                self.assertEqual(saved["operations"][-1]["status"], "intent")
                params = Path(args[args.index("--parameters") + 1][1:])
                self.assertEqual(params.stat().st_mode & 0o777, 0o600)
                values = json.loads(params.read_text())["parameters"]
                self.assertEqual(values["initialRunIdentity"]["value"], identity)
                self.assertEqual(values["forwarderImage"]["value"], "existing/forwarder:image")
                self.assertEqual(values["piiScrubberRules"]["value"], "{}")
                self.assertEqual(
                    values["monitoredSubscriptions"]["value"], json.dumps(self.lab.config["subscriptions"])
                )
                self.assertEqual(Path(args[args.index("--template-file") + 1]), module)
                events.append("submit-replay")
                mode.update(script=True, cache=True)
                if mode["lose_replay_response"]:
                    mode["lose_replay_response"] = False
                    raise validation.CLIError("timeout")
                return {}
            self.fail(str(args))

        self.lab.az = az
        self.lab.deployment_succeeded = Mock(return_value=True)
        self.lab.deployment_tree = Mock()

        def script_proof(phase):
            events.append("script-proof")
            self.lab.state["evidence"]["initial-script-candidate"] = {
                "executed_sha256": "verified-candidate",
                "identity": identity,
            }

        self.lab.capture_initial_script = script_proof
        self.lab.capture_bootstrap_artifacts = Mock()
        self.lab.pause = Mock(side_effect=lambda: events.append("pause"))
        self.lab.quiescent_snapshot = Mock(return_value={"tasks": "stopped", "updater": "manual"})
        self.lab.task_telemetry = Mock(
            side_effect=lambda task, since: [
                {
                    "execution_id": "fresh-shared" if mode["shared_trace"] else task,
                    "event_id": task,
                    "task": task,
                    "time": since,
                }
            ]
        )
        self.lab.cache = Mock(
            return_value={self.lab.sub_b: {self.config["region"]: {source.lower(): {"include": True}}}}
        )
        self.lab.routes_ready = Mock(return_value=True)

        def wait(probe, seconds):
            for _ in range(3):
                if probe():
                    return
            raise validation.ValidationError("Test observation deadline")

        self.lab.wait = wait
        return manifest, mode, events

    def test_fresh_replay_uses_same_module_identity_and_empty_caches_before_periodic_writers(self):
        manifest, _, events = self.fresh_replay_fixture("success")
        with patch.dict(os.environ, {self.lab.config["datadog_api_key_env"]: "FAKE_API_CANARY"}):
            self.lab.fresh_replay()
        self.assertEqual(
            events,
            [
                "stage-candidate",
                "delete-old-script",
                "verify-candidate",
                "submit-replay",
                "script-proof",
                "pause",
                "verify-candidate",
            ],
        )
        self.assertEqual((manifest["phase"], self.lab.state["phase"]), ("replay-complete", "candidate-transition"))
        self.assertNotIn("cleanup_holds", self.lab.state)
        proof = self.lab.state["evidence"]["fresh-initial-run"]
        self.assertTrue(proof["observed_before_periodic_writers"])
        self.assertEqual(proof["empty_cache_observation"]["cache_blobs"], [])
        self.assertEqual(proof["empty_cache_observation"]["forwarder_catalog"], {})
        self.assertFalse(proof["native_first_bootstrap_distribution_proven"])
        self.assertNotIn("FAKE_API_CANARY", self.lab.path.read_text())
        self.assertNotIn("FAKE_SAS_CANARY", self.lab.path.read_text())
        self.assertFalse(list(self.lab.root.glob(".parameters-*")))

    def test_fresh_replay_observes_lost_submission_instead_of_reinitializing_partial_caches(self):
        manifest, mode, events = self.fresh_replay_fixture("lost-response")
        mode["lose_replay_response"] = True
        with patch.dict(os.environ, {self.lab.config["datadog_api_key_env"]: "FAKE_API_CANARY"}):
            with self.assertRaises(validation.CLIError):
                self.lab.fresh_replay()
            self.assertEqual(manifest["phase"], "replay-pending")
            self.assertIn("fresh-replay", self.lab.state["cleanup_holds"])
            self.lab.fresh_replay()
        self.assertEqual(events.count("submit-replay"), 1)
        self.assertEqual(events.count("delete-old-script"), 1)
        self.assertEqual(manifest["phase"], "replay-complete")
        replay = next(
            operation for operation in self.lab.state["operations"] if operation["label"] == "replay pinned initial run"
        )
        self.assertEqual(replay["status"], "resolved-by-deployment")

    def test_fresh_replay_retains_state_for_active_old_script_or_unshared_runtime_trace(self):
        _, mode, events = self.fresh_replay_fixture("active-old")
        mode["script_state"] = "Running"
        with self.assertRaisesRegex(validation.ValidationError, "active or different initial-run"):
            self.lab.fresh_replay()
        self.assertNotIn("delete-old-script", events)
        _, mode, events = self.fresh_replay_fixture("trace")
        mode["shared_trace"] = False
        with (
            patch.dict(os.environ, {self.lab.config["datadog_api_key_env"]: "FAKE_API_CANARY"}),
            self.assertRaisesRegex(validation.ValidationError, "Test observation deadline"),
        ):
            self.lab.fresh_replay()
        self.assertIn("fresh-replay", self.lab.state["cleanup_holds"])
        self.assertNotIn("fresh-initial-run", self.lab.state["evidence"])

    def test_verify_resumes_fresh_transition_without_repeating_baseline_delivery(self):
        config = copy.deepcopy(self.config)
        config["scenario"] = "fresh"
        root = self.root / "verify-fresh-resume"
        root.mkdir(mode=0o700)
        lab = validation.Lab(root, config, FakeAzure(config))
        lab.state.update(
            phase="cleanup-failed",
            sources={"/global": {"subscription": lab.sub_b}},
            cleanup_holds={"fresh-replay": {"reason": "lost response"}},
        )
        lab.state["evidence"]["exports-baseline"] = {"complete": True}
        with (
            patch.object(lab, "delivery") as delivery,
            patch.object(lab, "fresh_replay") as replay,
            patch.object(lab, "capture_exports") as exports,
            patch.object(lab, "capture_grants"),
            patch.object(lab, "run_task_once"),
            patch.object(lab, "cache", return_value={}),
            self.assertRaisesRegex(validation.ValidationError, "Controlled discovery did not publish"),
        ):
            lab.verify()
        replay.assert_called_once_with()
        delivery.assert_not_called()
        exports.assert_not_called()

    def recovery_fixture(self, fault):
        config = copy.deepcopy(self.config)
        config.update(scenario="recovery", recovery=copy.deepcopy(config["baseline"]))
        root = self.root / ("recovery-" + fault)
        root.mkdir(mode=0o700)
        self.lab = validation.Lab(root, config, FakeAzure(config))
        (regional, global_source), _, snapshot = self.export_stop_fixture()
        self.lab.state["sources"] = {
            regional: {"kind": "regional", "subscription": self.lab.sub_a, "host": "control.invalid"},
            global_source: {"kind": "tm", "subscription": self.lab.sub_b},
        }
        self.lab.state["phase"] = "delivery-observed"
        plan = {"snapshot": copy.deepcopy(snapshot), "complete": True}
        snapshot["sources"][1]["current"] = None
        events = []
        discovered, scaled = False, False

        def run(task, label, *, phase):
            self.assertEqual(phase, "recovery")
            nonlocal discovered, scaled
            events.append(label)
            if task == "resources_task":
                discovered = True
            if task == "scaling_task":
                scaled = True

        def cache(name):
            if name == "resources.json":
                result: dict[str, Any] = {
                    self.lab.sub_a: {self.config["region"]: {regional.lower(): {"include": True}}}
                }
                if not discovered or fault == "resources":
                    result.setdefault(self.lab.sub_b, {}).setdefault(self.config["region"], {})[
                        global_source.lower()
                    ] = {"include": True}
                return result
            result = {
                self.lab.sub_a: {
                    self.config["region"]: {
                        "resources": {regional.lower(): "changed" if scaled and fault == "regional" else "111111111111"}
                    }
                }
            }
            if not scaled or fault == "assignments":
                result.setdefault(self.lab.sub_b, {}).setdefault(self.config["region"], {}).setdefault("resources", {})[
                    global_source.lower()
                ] = "222222222222"
            return result

        def retained(proof):
            events.append("drain-recheck")
            if fault == "drain":
                raise validation.ValidationError("Late global write after drain")

        self.lab.pause = Mock(side_effect=lambda: events.append("pause"))
        self.lab.stage_tasks = Mock(side_effect=lambda phase: events.append("stage-" + phase))
        self.lab.capture_grants = Mock()
        self.lab.stop_exports = Mock(side_effect=lambda: events.append("stop-exports") or plan)
        self.lab.drain_feature_buffers = Mock(side_effect=lambda: events.append("drain") or {})
        self.lab.require_retained_drain = retained
        self.lab.http = Mock(side_effect=lambda host, path: events.append("regional-health") or True)
        self.lab.run_task_once = run
        self.lab.cache = cache
        self.lab.delivery = Mock(side_effect=lambda phase, globals_expected: events.append("delivery-" + phase))
        return events

    def test_recovery_waits_for_cache_barriers_and_preserves_regional_assignments(self):
        events = self.recovery_fixture("success")
        self.lab.recover()
        self.assertEqual(
            events,
            [
                "pause",
                "stage-recovery",
                "stop-exports",
                "drain",
                "recovery-discovery",
                "regional-health",
                "drain-recheck",
                "recovery-scaling-first",
                "recovery-scaling-second",
                "recovery-diagnostics",
                "delivery-recovery",
            ],
        )
        self.assertEqual(self.lab.state["phase"], "recovery-observed")
        self.assertNotIn("cleanup_holds", self.lab.state)
        self.assertFalse(self.lab.state["evidence"]["recovery-observed"]["schedules_resumed"])

    def test_recovery_blocks_scaling_or_diagnostics_on_stale_state_or_late_writes(self):
        for fault, forbidden, reason in (
            ("resources", "recovery-scaling-first", "retains global"),
            ("drain", "recovery-scaling-first", "Late global write"),
            ("assignments", "recovery-diagnostics", "retains global"),
            ("regional", "recovery-diagnostics", "changed an existing regional assignment"),
        ):
            with self.subTest(fault=fault):
                events = self.recovery_fixture(fault)
                with self.assertRaisesRegex(validation.ValidationError, reason):
                    self.lab.recover()
                self.assertNotIn(forbidden, events)
                self.assertEqual(self.lab.state["phase"], "recovery-transition")
                self.assertIn("recovery", self.lab.state["cleanup_holds"])

    def test_unresolved_export_hold_prevents_scope_and_grant_deletion(self):
        self.lab.state.update(
            phase="baseline",
            paused=True,
            tasks={},
            root_deployment="/owned-deployment",
            cleanup_holds={"export-inventory": {"reason": "Unmatched owned source"}},
        )
        self.lab.state["evidence"]["exports-baseline"] = {"sources": [], "complete": True}
        for target in self.lab.group_ids():
            self.lab.state["groups"][target] = {"absent_before": True, "confirmed": True}
            self.azure.resources[target] = {"id": target}
        before = copy.deepcopy(self.azure.resources)
        self.lab.cancel_deployments = Mock()
        self.lab.pause = Mock()
        self.lab.group_owned = Mock(return_value=True)
        self.lab.capture_exports = Mock(side_effect=validation.ValidationError("Unmatched owned source"))
        self.lab.delete_grants = Mock()
        self.lab.audit_residuals = Mock(return_value=[])
        failure = None
        try:
            self.lab.down()
        except validation.ValidationError as exc:
            failure = str(exc)
        self.assertEqual(self.azure.resources, before, "An unresolved hold must preserve every destination scope")
        self.assertIn("retained destinations", failure or "")
        self.lab.delete_grants.assert_not_called()
        self.assertEqual(self.lab.state["operations"], [])

    def test_legacy_journal_migration_protects_retention_from_older_readers(self):
        state = json.loads(self.lab.path.read_text())
        state["schema"] = 1
        validation.atomic_json(self.lab.path, state)
        migrated = validation.Lab(self.root, az=self.azure)
        self.assertEqual(migrated.state["schema"], 2)
        self.assertEqual(json.loads(migrated.path.read_text())["schema"], 2)
        self.assertEqual(migrated.state["config_digest"], state["config_digest"])
        self.assertEqual(self.azure.calls, [])
        with (
            patch.object(validation, "SCHEMA", 1),
            self.assertRaisesRegex(validation.ValidationError, "Invalid or changed run state"),
        ):
            validation.Lab(self.root, az=self.azure)
        self.assertEqual(self.azure.calls, [])

    def test_staged_initial_script_reports_its_actual_digest(self):
        import contextlib

        self.lab.context()
        original = self.root / "payload.sh"
        original.write_text("#!/usr/bin/env bash\necho payload-ran\n")
        self.lab.state["staging_account"] = "/owned/account"
        with (
            patch.object(self.lab, "artifact", return_value=original),
            patch.object(self.lab, "storage_auth", return_value=contextlib.nullcontext()),
            patch.object(self.lab, "mutate", return_value="private-sas"),
        ):
            _, sas = self.lab.stage_script("baseline")
        self.assertEqual(sas, "private-sas")
        staged = self.root / "baseline-initial_run.sh"
        result = subprocess.run(["bash", str(staged)], capture_output=True, text=True, check=True)
        self.assertIn(
            "LFO_VALIDATION_WRAPPER_SHA256=" + validation.file_digest(staged),
            result.stdout,
        )
        self.assertIn("payload-ran", result.stdout)
        self.assertNotIn("private-sas", self.lab.path.read_text())

    def test_delivery_readiness_waits_for_both_cache_blobs(self):
        self.lab.state.update(
            cache_account="cacheaccount",
            sources={"/source": {"subscription": self.lab.sub_a, "kind": "regional"}},
            setting_name="owned-setting",
        )
        present = {"resources.json": False, "assignments.json": False}
        resources = {self.lab.sub_a: {"eastus": {"/source": {"include": True}}}}
        assignments = {self.lab.sub_a: {"eastus": {"resources": {"/source": "abc"}}}}
        destination = (
            self.lab.rg(self.lab.sub_a, self.config["control_plane_group"])
            + "/providers/Microsoft.Storage/storageAccounts/ddlogstorageabc"
        )

        def az(args):
            if args[:3] == ["storage", "blob", "exists"]:
                return {"exists": present[args[args.index("--name") + 1]]}
            return {"value": [{"name": "owned-setting", "storageAccountId": destination}]}

        def read_cache(name):
            if not present[name]:
                raise validation.CLIError("command-error", 3)
            return resources if name == "resources.json" else assignments

        self.lab.az = az
        with (
            patch.object(self.lab, "storage_auth", return_value=contextlib.nullcontext()),
            patch.object(
                self.lab,
                "cache",
                side_effect=read_cache,
            ) as cache,
        ):
            self.assertFalse(self.lab.routes_ready(False))
            cache.assert_not_called()
            present["resources.json"] = True
            self.assertFalse(self.lab.routes_ready(False))
            cache.assert_not_called()
            present["assignments.json"] = True
            self.assertTrue(self.lab.routes_ready(False))
            self.assertEqual(cache.call_count, 2)
        self.assertEqual(self.lab.state["operations"], [])

    def test_delivery_cache_readiness_preserves_unknown_and_failed_reads(self):
        self.lab.state["cache_account"] = "cacheaccount"
        with patch.object(self.lab, "storage_auth", return_value=contextlib.nullcontext()):
            for response in ({}, {"exists": None}, {"exists": 1}, []):
                with self.subTest(response=response):
                    self.lab.az = Mock(return_value=response)
                    with self.assertRaisesRegex(validation.ValidationError, "Cache blob existence is unknown"):
                        self.lab.routes_ready(False)
            for category in ("forbidden", "timeout", "command-error"):
                with self.subTest(category=category):
                    self.lab.az = Mock(side_effect=validation.CLIError(category))
                    with self.assertRaises(validation.CLIError):
                        self.lab.routes_ready(False)

    def test_delivery_readiness_requires_actual_assignment_and_owned_setting(self):
        self.lab.state["cache_account"] = "cacheaccount"
        self.lab.state["sources"] = {"/source": {"subscription": self.lab.sub_a, "kind": "regional"}}
        self.lab.state["setting_name"] = "owned-setting"
        resources = {self.lab.sub_a: {"eastus": {"/source": {"include": True}}}}
        assignments = {}
        settings = []
        self.lab.az = Mock(
            side_effect=lambda args: {"exists": True}
            if args[:3] == ["storage", "blob", "exists"]
            else {"value": settings}
        )
        with (
            patch.object(self.lab, "storage_auth", return_value=contextlib.nullcontext()),
            patch.object(
                self.lab,
                "cache",
                side_effect=lambda name: resources if name == "resources.json" else assignments,
            ),
        ):
            self.assertFalse(self.lab.routes_ready(True))
            assignments[self.lab.sub_a] = {"eastus": {"resources": {"/source": "abc"}}}
            self.assertFalse(self.lab.routes_ready(True))
            expected = (
                self.lab.rg(self.lab.sub_a, self.config["control_plane_group"])
                + "/providers/Microsoft.Storage/storageAccounts/ddlogstorageabc"
            )
            settings.append({"name": "owned-setting", "storageAccountId": expected})
            self.assertTrue(self.lab.routes_ready(True))

    def test_operator_storage_auth_is_ephemeral_and_never_journaled(self):
        self.lab.az = Mock(return_value=[{"value": "ephemeral-secret"}])
        previous = dict(os.environ)
        with (
            self.assertRaises(RuntimeError),
            self.lab.storage_auth(self.lab.sub_a, "owned", "ownedaccount"),
        ):
            self.assertEqual(os.environ["AZURE_STORAGE_KEY"], "ephemeral-secret")
            raise RuntimeError("interrupted")
        self.assertEqual(dict(os.environ), previous)
        self.assertNotIn("ephemeral-secret", self.lab.path.read_text())
        self.assertEqual(self.lab.state["operations"], [])

    def test_phase_parameters_are_private_and_removed_after_error(self):
        name = None
        with (
            self.assertRaises(RuntimeError),
            self.lab.parameters({"datadogApiKey": "never-log-me"}) as arg,
        ):
            name = Path(arg[1:])
            self.assertEqual(name.stat().st_mode & 0o777, 0o600)
            raise RuntimeError("interrupt")
        assert name is not None
        self.assertFalse(name.exists())
        self.assertNotIn("never-log-me", self.lab.path.read_text())

    def test_missing_nested_history_does_not_skip_running_sibling(self):
        root = "/providers/Microsoft.Management/managementGroups/lab/providers/Microsoft.Resources/deployments/root"
        missing = self.lab.rg(self.lab.sub_a, "missing") + "/providers/Microsoft.Resources/deployments/missing"
        sibling = self.lab.rg(self.lab.sub_a, "sibling") + "/providers/Microsoft.Resources/deployments/sibling"
        self.lab.state["root_deployment"] = root
        states = {root: "Running", sibling: "Running"}

        def az(args):
            url = args[args.index("--url") + 1].split("?")[0].removeprefix("https://management.azure.com")
            if url in {missing, missing + "/operations"}:
                raise validation.CLIError("not-found")
            if url.endswith("/cancel"):
                states[url.removesuffix("/cancel")] = "Canceled"
                return None
            if url.endswith("/operations"):
                children = [missing, sibling] if url == root + "/operations" else []
                return {
                    "value": [
                        {
                            "properties": {
                                "targetResource": {
                                    "id": child,
                                    "resourceType": "Microsoft.Resources/deployments",
                                }
                            }
                        }
                        for child in children
                    ]
                }
            return {"properties": {"provisioningState": states[url]}}

        self.lab.context()
        self.lab.az = az
        with self.assertRaisesRegex(validation.ValidationError, "Incomplete deployment provenance"):
            self.lab.cancel_deployments()
        self.assertEqual(states, {root: "Canceled", sibling: "Canceled"})
        self.assertFalse(self.lab.state.get("deployment_reconciled", False))

    def test_invisible_root_submission_cannot_resolve_by_empty_group_reads(self):
        root = "/providers/Microsoft.Management/managementGroups/lab/providers/Microsoft.Resources/deployments/root"
        self.lab.state["root_deployment"] = root
        self.lab.state["operations"] = [
            {
                "target": root,
                "status": "uncertain",
                "label": "install pinned baseline",
                "started": "2026-12-04T00:00:00+00:00",
            }
        ]
        self.lab.context()
        self.lab.az = Mock(side_effect=validation.CLIError("not-found"))
        with self.assertRaisesRegex(validation.ValidationError, "Incomplete deployment provenance"):
            self.lab.cancel_deployments()
        self.assertEqual(self.lab.state["operations"][0]["status"], "uncertain")

    def test_reconciled_history_survives_scope_deletion_but_not_new_work(self):
        self.lab.context()
        root = "/providers/Microsoft.Management/managementGroups/lab/providers/Microsoft.Resources/deployments/root"
        child = (
            self.lab.rg(self.lab.sub_b, self.config["control_plane_group"])
            + "/providers/Microsoft.Resources/deployments/child"
        )
        self.lab.state.update(
            root_deployment=root,
            deployments=[root, child],
            deployment_reconciled=True,
            deployment_correlations=["known"],
        )
        for group in self.lab.group_ids():
            self.lab.state["groups"][group] = {"absent_before": True, "confirmed": True}
            self.lab.state["operations"].append({"target": group, "label": "delete owned group", "status": "complete"})
        self.lab.exists = Mock(return_value=False)
        correlation = "known"
        calls = []

        def az(args):
            calls.append(args)
            if args[:3] == ["deployment", "group", "create"]:
                raise validation.CLIError("timeout")
            url = args[args.index("--url") + 1].split("?")[0].removeprefix("https://management.azure.com")
            if url in {child, child + "/operations"}:
                raise validation.CLIError("not-found")
            if url == root + "/operations":
                return {
                    "value": [
                        {
                            "properties": {
                                "targetResource": {"id": child, "resourceType": "Microsoft.Resources/deployments"}
                            }
                        }
                    ]
                }
            return {"properties": {"provisioningState": "Failed", "correlationId": correlation}}

        self.lab.az = az
        self.lab.cancel_deployments()
        self.assertIn("disposed-deployment-scopes", self.lab.state["evidence"])
        self.assertFalse(any(args[:3] == ["rest", "--method", "post"] for args in calls))
        self.lab.exists.return_value = True
        with self.assertRaisesRegex(validation.ValidationError, "Incomplete deployment provenance"):
            self.lab.cancel_deployments()
        self.lab.exists.return_value = False
        correlation = "new"
        with self.assertRaisesRegex(validation.ValidationError, "changed correlation"):
            self.lab.cancel_deployments()
        self.assertFalse(any(args[:3] == ["rest", "--method", "post"] for args in calls))
        correlation = "known"
        with self.assertRaises(validation.CLIError):
            self.lab.mutate("replay", root, ["deployment", "group", "create"])
        self.assertFalse(json.loads(self.lab.path.read_text())["deployment_reconciled"])
        with self.assertRaisesRegex(validation.ValidationError, "Incomplete deployment provenance"):
            self.lab.cancel_deployments()

    def test_partial_scope_disposal_rechecks_live_deployment_siblings(self):
        self.lab.context()
        root = "/providers/Microsoft.Management/managementGroups/lab/providers/Microsoft.Resources/deployments/root"
        gone_group, live_group = self.lab.group_ids()[:2]
        gone = gone_group + "/providers/Microsoft.Resources/deployments/gone"
        live = live_group + "/providers/Microsoft.Resources/deployments/live"
        self.lab.state.update(
            root_deployment=root,
            deployments=[root, gone, live],
            deployment_reconciled=True,
            deployment_correlations=["known"],
        )
        self.lab.state["groups"][gone_group] = {"absent_before": True, "confirmed": True}
        self.lab.state["operations"].append({"target": gone_group, "label": "delete owned group", "status": "complete"})
        self.lab.exists = Mock(side_effect=lambda target: target != gone_group)
        live_status = "Succeeded"
        live_correlation = "known"
        gone_error = "not-found"
        unknown = gone_group + "/providers/Microsoft.Resources/deployments/unknown"
        children = [gone, live]
        seen = []

        def az(args):
            url = args[args.index("--url") + 1].split("?")[0].removeprefix("https://management.azure.com")
            seen.append(url)
            if url in {gone, gone + "/operations", unknown, unknown + "/operations"}:
                raise validation.CLIError(gone_error)
            if url == live + "/cancel":
                return None
            if url.endswith("/operations"):
                listed = children if url == root + "/operations" else []
                return {
                    "value": [
                        {
                            "properties": {
                                "targetResource": {"id": child, "resourceType": "Microsoft.Resources/deployments"}
                            }
                        }
                        for child in listed
                    ]
                }
            return {
                "properties": {
                    "provisioningState": live_status if url == live else "Succeeded",
                    "correlationId": live_correlation if url == live else "known",
                }
            }

        self.lab.az = az
        self.lab.cancel_deployments()
        self.assertIn(live + "/operations", seen)
        self.assertTrue(self.lab.state["deployment_reconciled"])
        self.assertFalse(self.lab.state["operations"][-1]["label"].startswith("cancel"))
        gone_error = "forbidden"
        with self.assertRaises(validation.ValidationError):
            self.lab.cancel_deployments()
        gone_error = "not-found"
        live_correlation = "replacement"
        with self.assertRaisesRegex(validation.ValidationError, "changed correlation"):
            self.lab.cancel_deployments()
        live_correlation = "known"
        live_status = "Running"
        self.lab.wait = lambda probe, seconds: None
        with self.assertRaisesRegex(validation.ValidationError, "Incomplete deployment provenance"):
            self.lab.cancel_deployments()
        self.assertIn(live + "/cancel", seen)
        self.assertFalse(self.lab.state["deployment_reconciled"])
        live_status = "Succeeded"
        self.lab.state["deployment_reconciled"] = True
        children.append(unknown)
        for _ in range(2):
            with self.assertRaisesRegex(validation.ValidationError, "Incomplete deployment provenance"):
                self.lab.cancel_deployments()
            self.assertFalse(json.loads(self.lab.path.read_text())["deployment_reconciled"])

    def test_independent_residual_scan_finds_unrecorded_grant_and_nested_setting(self):
        self.lab.context()
        sub = self.lab.sub_a
        parent = self.lab.rg(sub, "sentinel") + "/providers/Microsoft.Cdn/profiles/profile"
        child = parent + "/endpoints/nested"
        owned_grant = f"/subscriptions/{sub}/providers/Microsoft.Authorization/roleAssignments/owned"
        sentinel_grant = f"/subscriptions/{sub}/providers/Microsoft.Authorization/roleAssignments/sentinel"
        self.lab.state.update(
            root_deployment="/owned-deployment",
            control_plane_id="abc123",
            setting_name="datadog_log_forwarding_abc123",
        )
        self.lab.state["evidence"]["preflight"] = {
            "inventories": {subscription: {"grants": [], "roles": []} for subscription in self.config["subscriptions"]}
        }
        calls = []

        def az(args):
            calls.append(args)
            if args[:3] == ["role", "assignment", "list"]:
                return (
                    [
                        {"id": owned_grant, "description": "ddlfoabc123"},
                        {"id": sentinel_grant, "description": "sentinel"},
                    ]
                    if args[-1] == sub
                    else []
                )
            if args[:3] == ["role", "definition", "list"]:
                return []
            if args[:2] == ["resource", "list"]:
                return (
                    [
                        {
                            "id": parent,
                            "type": "Microsoft.Cdn/profiles",
                            "location": "GLOBAL",
                            "sku": {"name": "Standard_Microsoft"},
                        }
                    ]
                    if args[-1] == sub
                    else []
                )
            if args[:2] == ["provider", "show"]:
                return {
                    "resourceTypes": [
                        {
                            "resourceType": "profiles/endpoints",
                            "apiVersions": ["2025-01-01"],
                        }
                    ]
                }
            if args[:2] == ["rest", "--method"]:
                return {"value": [{"id": child}]}
            if args[:3] == ["monitor", "diagnostic-settings", "list"]:
                return (
                    [
                        {"name": "datadog_log_forwarding_abc123"},
                        {"name": "sentinel-setting"},
                    ]
                    if args[-1] == child
                    else [{"name": "sentinel-setting"}]
                )
            self.fail(f"Unexpected command: {args}")

        self.lab.az = az
        inventory = self.lab.source_inventory(sub)
        self.assertEqual(inventory[child.lower()]["location"], "GLOBAL")
        self.assertEqual(inventory[child.lower()]["parent_id"], parent)
        residuals = self.lab.audit_residuals()
        self.assertEqual({entry["id"] for entry in residuals}, {owned_grant, child})
        self.assertTrue(all("delete" not in args for args in calls))
        self.assertTrue(self.lab.state["evidence"]["independent-residual-scan"]["complete"])

    def test_source_inventory_refuses_foreign_subscription_results(self):
        self.lab.az = Mock(
            return_value=[
                {
                    "id": "/subscriptions/foreign/resourceGroups/group/providers/Microsoft.Cdn/profiles/profile",
                    "type": "Microsoft.Cdn/profiles",
                }
            ]
        )
        with self.assertRaisesRegex(validation.ValidationError, "left its selected subscription"):
            self.lab.source_inventory(self.lab.sub_a)
        self.lab.az.assert_called_once_with(["resource", "list", "--subscription", self.lab.sub_a])

    def test_nested_inventory_requires_independent_parent_absence_proof(self):
        self.lab.context()
        parent = self.lab.rg(self.lab.sub_a, "stale") + "/providers/Microsoft.Web/sites/stale"
        for parent_result in (validation.CLIError("not-found"), {"id": parent}, validation.CLIError("forbidden")):
            with self.subTest(parent_result=type(parent_result).__name__):

                def az(args, result=parent_result):
                    if args[:2] == ["resource", "list"]:
                        return [{"id": parent, "type": "Microsoft.Web/sites", "location": "eastus"}]
                    if args[:2] == ["provider", "show"]:
                        return {"resourceTypes": [{"resourceType": "sites/slots", "apiVersions": ["2025-01-01"]}]}
                    if args[:2] == ["rest", "--method"]:
                        raise validation.CLIError("not-found")
                    if args[:2] == ["resource", "show"]:
                        if isinstance(result, Exception):
                            raise result
                        return result
                    self.fail(str(args))

                self.lab.az = az
                if isinstance(parent_result, validation.CLIError) and parent_result.category == "not-found":
                    record = self.lab.source_inventory(self.lab.sub_a)[parent.lower()]
                    self.assertEqual(record["absent_parent"]["resource_id"], parent)
                else:
                    with self.assertRaises(validation.CLIError):
                        self.lab.source_inventory(self.lab.sub_a)
        self.assertEqual(self.lab.state["operations"], [])

    def test_probe_proof_rejects_initial_up_as_recovery(self):
        source = "/subscriptions/sub/providers/Microsoft.Network/trafficManagerProfiles/source"
        window = {
            "down_requested_at": "2026-12-04T00:01:00+00:00",
            "up_requested_at": "2026-12-04T00:02:00+00:00",
        }

        def event(time, status):
            return {
                "time": time,
                "resourceId": source,
                "properties": {"endpoint": "unique-endpoint", "status": status},
            }

        initial = event("2026-12-04T00:00:30+00:00", "Up")
        down = event("2026-12-04T00:01:30+00:00", "Down")
        recovery = event("2026-12-04T00:02:30+00:00", "Up")
        proof = validation.probe_records({"records": [initial, down]}, source, "unique-endpoint", window)
        self.assertEqual([record["status"] for record in proof], ["Down"])
        forwarded = {"attributes": {"message": json.dumps(recovery)}}
        self.assertEqual(
            validation.probe_records(forwarded, source, "unique-endpoint", window),
            [{"status": "Up", "time": recovery["time"]}],
        )

    def test_probe_restoration_waits_for_original_down_export(self):
        self.assert_probe_export_required(None)

    def test_probe_restoration_refuses_a_missing_down_export(self):
        self.assert_probe_export_required("Down")

    def test_probe_restoration_refuses_a_missing_initial_up_export(self):
        self.assert_probe_export_required("Up")

    def assert_probe_export_required(self, missing):
        sources, _, _ = self.delivery_fixture()
        source, info = next((s, i) for s, i in sources.items() if i["kind"] == "tm")
        self.lab.state["sources"] = {source: info}
        info.update(group="source-b", name="global")
        self.lab.probes = validation.Lab.probes.__get__(self.lab)
        original_az = self.lab.az
        paths = []
        reads = {"Up": 0, "Down": 0}
        emitted = None
        original_down_observed = False
        initial_export_observed = False

        def mutate(label, target, args):
            nonlocal emitted
            path = args[args.index("--path") + 1]
            if label.startswith("Prime Traffic Manager probe "):
                self.assertEqual(path, "/missing")
                self.assertEqual(paths, [])
                paths.append(path)
                return
            if path == "/health" and initial_export_observed:
                self.assertTrue(original_down_observed, "Restored before the original Down event was exported")
            paths.append(path)
            if path == "/missing":
                self.assertTrue(
                    initial_export_observed, "Stimulated failure before diagnostics exported initial health"
                )
                emitted = validation.datetime.now(validation.UTC).isoformat()

        def az(args):
            nonlocal original_down_observed, initial_export_observed
            if args[:4] == ["network", "traffic-manager", "endpoint", "show"]:
                return {"endpointMonitorStatus": "Degraded" if paths[-1] == "/missing" else "Online"}
            if args[:3] == ["storage", "container", "list"]:
                return [{"name": "insights-logs-probehealthstatusevents"}]
            if args[:3] == ["storage", "blob", "list"]:
                return [{"name": "current-hour.json"}]
            if args[:3] == ["storage", "blob", "download"]:
                wanted = "Down" if paths[-1] == "/missing" else "Up"
                reads[wanted] += 1
                records = [
                    {
                        "time": "2020-01-01T00:00:00Z",
                        "resourceId": source,
                        "properties": {"endpoint": info["endpoint_name"], "status": "Down"},
                    },
                    {
                        "time": emitted,
                        "resourceId": source,
                        "properties": {"endpoint": "foreign-endpoint", "status": "Down"},
                    },
                    {
                        "time": emitted,
                        "resourceId": source + "-foreign",
                        "properties": {"endpoint": info["endpoint_name"], "status": "Down"},
                    },
                ]
                payload = json.dumps({"records": records})
                if missing != wanted and reads[wanted] >= 3:
                    payload += json.dumps(
                        {
                            "records": [
                                {
                                    "time": emitted
                                    if wanted == "Down"
                                    else validation.datetime.now(validation.UTC).isoformat(),
                                    "resourceId": source,
                                    "properties": {
                                        "endpoint": info["endpoint_name"],
                                        "status": wanted,
                                        "message": "SECRET_LOG_BODY_CANARY",
                                    },
                                }
                            ]
                        }
                    )
                    if wanted == "Down":
                        original_down_observed = True
                    else:
                        initial_export_observed = True
                Path(args[args.index("--file") + 1]).write_text(payload)
                return None
            return original_az(args)

        def wait(probe, seconds):
            self.assertEqual(seconds, self.config["deadlines"]["export"])
            for _ in range(4):
                if probe():
                    return
            raise validation.ValidationError("Observation deadline expired")

        self.lab.az = az
        self.lab.mutate = Mock(side_effect=mutate)
        self.lab.wait = wait
        self.lab.storage_auth = Mock(side_effect=lambda *args: contextlib.nullcontext())
        self.lab.observe_buffers = Mock()
        if missing is None:
            self.lab.delivery("candidate", True)
            self.assertEqual(paths, ["/missing", "/health", "/missing", "/health"])
            self.assertEqual(reads, {"Up": 3, "Down": 3})
            self.assertTrue(self.lab.state["evidence"]["delivery-candidate"]["complete"])
        else:
            with self.assertRaisesRegex(validation.ValidationError, "deadline expired"):
                self.lab.delivery("candidate", True)
            self.assertEqual(paths, ["/missing"] + (["/health", "/missing"] if missing == "Down" else ["/health"]))
            self.assertFalse(self.lab.state["evidence"]["delivery-candidate"]["complete"])
            assert isinstance(self.lab.observe_blob_and_datadog, Mock)
            self.lab.observe_blob_and_datadog.assert_not_called()
        self.assertNotIn("SECRET_LOG_BODY_CANARY", self.lab.path.read_text())

    def test_probe_creates_fresh_exports_for_an_already_online_endpoint(self):
        self.assert_probe_state_changes("Online")

    def test_probe_accepts_an_event_emitted_before_the_online_status_poll(self):
        self.assert_probe_state_changes("Degraded")

    def assert_probe_state_changes(self, initial_status):
        sources, _, _ = self.delivery_fixture()
        source, info = next((s, i) for s, i in sources.items() if i["kind"] == "tm")
        info.update(group="source-b", name="global")
        self.lab.probes = validation.Lab.probes.__get__(self.lab)
        clock = [datetime(2026, 12, 9, tzinfo=validation.UTC)]
        state = {"status": initial_status}
        records = []

        class ProbeClock:
            fromisoformat = staticmethod(datetime.fromisoformat)

            @staticmethod
            def now(tz):
                return clock[0]

        def mutate(label, target, args):
            self.assertEqual(target, source)
            path = args[args.index("--path") + 1]
            next_status = "Online" if path == "/health" else "Degraded"
            if next_status != state["status"]:
                records.append(
                    {
                        "time": clock[0].isoformat(),
                        "resourceId": source,
                        "properties": {
                            "endpoint": info["endpoint_name"],
                            "status": "Up" if next_status == "Online" else "Down",
                        },
                    }
                )
            state["status"] = next_status
            clock[0] += timedelta(seconds=1)

        def az(args):
            if args[:4] == ["network", "traffic-manager", "endpoint", "show"]:
                clock[0] += timedelta(seconds=1)
                return {"endpointMonitorStatus": state["status"]}
            if args[:3] == ["storage", "container", "list"]:
                return [{"name": "insights-logs-probehealthstatusevents"}]
            if args[:3] == ["storage", "blob", "list"]:
                return [{"name": "current-hour.json"}]
            if args[:3] == ["storage", "blob", "download"]:
                Path(args[args.index("--file") + 1]).write_text(json.dumps({"records": records}))
                return None
            self.fail("Unexpected Azure operation in probe fixture")

        def wait(probe, seconds):
            self.assertEqual(seconds, self.config["deadlines"]["export"])
            for _ in range(5):
                if probe():
                    return
                clock[0] += timedelta(seconds=1)
            raise validation.ValidationError("State-change-only emitter observation deadline expired")

        self.lab.az = az
        self.lab.mutate = Mock(side_effect=mutate)
        self.lab.wait = wait
        self.lab.storage_auth = Mock(side_effect=lambda *args: contextlib.nullcontext())
        self.lab.observe_buffers = Mock()
        with patch.object(validation, "datetime", ProbeClock):
            window = self.lab.probes(source, info, "owned-store")
        self.assertEqual(state["status"], "Online")
        selected = validation.probe_records({"records": records}, source, info["endpoint_name"], window)
        self.assertEqual(len(selected), 2)
        self.assertEqual({record["status"] for record in selected}, {"Down", "Up"})
        self.assertLess(
            datetime.fromisoformat(window["down_requested_at"]),
            datetime.fromisoformat(window["up_requested_at"]),
        )

    def forwarder_artifact_fixture(self):
        sub = self.lab.sub_a
        config_id = "123456abcdef"
        control_id = "abcdef123456"
        group = self.lab.rg(sub, self.config["control_plane_group"])
        job_id = group + "/providers/Microsoft.App/jobs/dd-log-forwarder-" + config_id
        image = self.lab.config.get("bootstrap_registry", validation.DEFAULT_BOOTSTRAP_REGISTRY) + "/forwarder:latest"
        self.lab.state.update(paused=True, control_plane_id=control_id)
        self.lab.state["evidence"]["delivery-candidate"] = {
            "complete": True,
            "phase": "candidate",
            "run_id": self.lab.run_id,
            "config_digest": self.lab.state["config_digest"],
            "started_at": "2026-12-04T00:01:00+00:00",
        }
        job = {
            "id": job_id,
            "type": "Microsoft.App/jobs",
            "location": "East US",
            "identity": {"type": "None", "principalId": None, "userAssignedIdentities": None},
            "properties": {
                "provisioningState": "Succeeded",
                "environmentId": group
                + "/providers/Microsoft.App/managedEnvironments/dd-log-forwarder-env-"
                + control_id
                + "-eastus",
                "configuration": {
                    "triggerType": "Schedule",
                    "secrets": [
                        {"name": "dd-api-key", "value": "SECRET_VALUE_CANARY"},
                        {"name": "connection-string", "value": "SECRET_VALUE_CANARY"},
                    ],
                },
                "template": {
                    "containers": [
                        {
                            "name": "forwarder",
                            "image": image,
                            "env": [
                                {"name": "AzureWebJobsStorage", "secretRef": "connection-string"},
                                {"name": "DD_API_KEY", "secretRef": "dd-api-key"},
                                {"name": "DD_SITE", "value": self.config["datadog_site"]},
                                {"name": "CONTROL_PLANE_ID", "value": control_id},
                                {"name": "CONFIG_ID", "value": config_id},
                            ],
                        }
                    ]
                },
            },
        }
        name = job_id.rsplit("/", 1)[1] + "-actual"
        execution = {
            "id": job_id + "/executions/" + name,
            "name": name,
            "properties": {
                "status": "Succeeded",
                "startTime": "2026-12-04T00:02:00Z",
                "template": copy.deepcopy(job["properties"]["template"]),
            },
        }
        self.lab.forwarder_catalog = Mock(
            return_value={sub: {self.config["region"]: {"configurations": {config_id: "storageaccount"}}}}
        )
        self.lab.az = Mock(side_effect=lambda args: copy.deepcopy(job))
        self.lab.job_executions = Mock(return_value=[execution])
        self.lab.wait_for_quiescence = Mock()
        self.lab.wait = lambda probe, seconds: self.assertTrue(probe())
        return job, execution, sub, config_id

    def test_forwarder_observation_records_existing_authentication_without_secret_values(self):
        job, execution, _, _ = self.forwarder_artifact_fixture()
        self.lab.capture_forwarder_artifacts("candidate")
        proof = self.lab.state["evidence"]["forwarder-artifacts-candidate"]
        self.assertTrue(proof["complete"])
        observed = proof["observations"][0]
        self.assertEqual(observed["definition"]["id"], job["id"].lower())
        self.assertEqual(observed["definition"]["identity_type"], "None")
        self.assertEqual(observed["definition"]["reference_names"], ["connection-string", "dd-api-key"])
        self.assertEqual(observed["execution"]["id"], execution["id"])
        self.assertFalse(proof["runtime_pull_digest_proven"])
        self.assertNotIn("SECRET_VALUE_CANARY", self.lab.path.read_text())

    def test_forwarder_observation_rejects_definition_or_authentication_drift_before_runtime_read(self):
        for fault in ("identity", "principal", "environment", "image", "command", "secret", "site", "config"):
            with self.subTest(fault=fault):
                job, _, _, _ = self.forwarder_artifact_fixture()
                properties = job["properties"]
                container = properties["template"]["containers"][0]
                if fault == "identity":
                    job["identity"]["type"] = "SystemAssigned"
                elif fault == "principal":
                    job["identity"]["principalId"] = "unexpected-principal"
                elif fault == "environment":
                    properties["environmentId"] = "/foreign/environment"
                elif fault == "image":
                    container["image"] = "other.invalid/forwarder:latest"
                elif fault == "command":
                    container["command"] = ["unexpected"]
                elif fault == "secret":
                    container["env"][0]["secretRef"] = "other-secret"
                elif fault == "site":
                    container["env"][2]["value"] = "other.datadoghq.com"
                else:
                    container["env"][4]["value"] = "other-config"
                with self.assertRaises(validation.ValidationError):
                    self.lab.capture_forwarder_artifacts("candidate")
                executions = self.lab.job_executions
                assert isinstance(executions, Mock)
                executions.assert_not_called()
                self.assertFalse(self.lab.state["evidence"]["forwarder-artifacts-candidate"]["complete"])

    def test_forwarder_observation_waits_for_a_new_successful_matching_execution(self):
        _, execution, _, _ = self.forwarder_artifact_fixture()
        old = copy.deepcopy(execution)
        old["properties"]["startTime"] = "2026-12-04T00:00:00Z"
        old["properties"]["status"] = "Failed"
        self.lab.job_executions = Mock(side_effect=[[old], [old, execution]])
        observations = []

        def wait(probe, seconds):
            observations.extend([probe(), probe()])

        self.lab.wait = wait
        self.lab.capture_forwarder_artifacts("candidate")
        self.assertEqual(observations, [False, True])

    def test_forwarder_observation_rejects_foreign_execution_or_changed_definition(self):
        for fault in (
            "execution_scope",
            "execution_image",
            "failed_execution",
            "failed_after_success",
            "identity_after",
        ):
            with self.subTest(fault=fault):
                job, execution, _, _ = self.forwarder_artifact_fixture()
                if fault == "execution_scope":
                    execution["id"] = "/foreign/execution"
                elif fault == "execution_image":
                    execution["properties"]["template"]["containers"][0]["image"] = "other.invalid/forwarder:latest"
                elif fault == "failed_execution":
                    execution["properties"]["status"] = "Failed"
                elif fault == "failed_after_success":
                    failed = copy.deepcopy(execution)
                    failed["properties"]["status"] = "Failed"
                    self.lab.job_executions = Mock(return_value=[execution, failed])
                else:
                    changed = copy.deepcopy(job)
                    changed["identity"]["type"] = "SystemAssigned"
                    self.lab.az = Mock(side_effect=[job, changed])
                with self.assertRaises(validation.ValidationError):
                    self.lab.capture_forwarder_artifacts("candidate")
                self.assertFalse(self.lab.state["evidence"]["forwarder-artifacts-candidate"]["complete"])

    def test_forwarder_observation_requires_this_delivery_and_paused_writers(self):
        for fault in ("paused", "delivery", "phase", "run", "config"):
            with self.subTest(fault=fault):
                self.forwarder_artifact_fixture()
                delivery = self.lab.state["evidence"]["delivery-candidate"]
                if fault == "paused":
                    self.lab.state["paused"] = False
                elif fault == "delivery":
                    delivery["complete"] = False
                elif fault == "phase":
                    delivery["phase"] = "other-phase"
                elif fault == "run":
                    delivery["run_id"] = "other-run"
                else:
                    delivery["config_digest"] = "other-config"
                with self.assertRaises(validation.ValidationError):
                    self.lab.capture_forwarder_artifacts("candidate")
                catalog, reader = self.lab.forwarder_catalog, self.lab.az
                assert isinstance(catalog, Mock) and isinstance(reader, Mock)
                catalog.assert_not_called()
                reader.assert_not_called()

    def delivery_fixture(self, *, globals_expected=True):
        region = self.lab.config["region"]
        config_id = "123456abcdef"
        sources = {
            self.lab.rg(self.lab.sub_a, "source-a").lower() + "/providers/microsoft.web/sites/origin": {
                "subscription": self.lab.sub_a,
                "kind": "regional",
                "host": "owned-origin.example",
            },
            self.lab.rg(self.lab.sub_b, "source-b").lower()
            + "/providers/microsoft.network/trafficmanagerprofiles/global": {
                "subscription": self.lab.sub_b,
                "kind": "tm",
                "endpoint_name": "same-endpoint-across-phases",
            },
        }
        self.lab.state.update(sources=sources, setting_name="datadog_log_forwarding_123456abcdef")
        resources, assignments = {}, {}
        for source, info in sources.items():
            if not globals_expected and info["kind"] != "regional":
                continue
            sub = info["subscription"]
            resources.setdefault(sub, {}).setdefault(region, {})[source] = {"include": True}
            assignments.setdefault(sub, {}).setdefault(region, {"resources": {}})["resources"][source] = config_id
        self.lab.cache = Mock(side_effect=lambda name: resources if name == "resources.json" else assignments)
        self.lab.routes_ready = Mock(return_value=True)
        self.lab.wait = lambda probe, seconds: self.assertTrue(probe())
        self.lab.http = Mock(return_value=True)
        self.lab.probes = Mock(
            side_effect=lambda *args: {"down_requested_at": validation.datetime.now(validation.UTC).isoformat()}
        )

        def az(args):
            if args[:2] == ["resource", "show"]:
                return {"name": "ddlogstorage" + config_id, "location": region}
            if args[:3] == ["monitor", "diagnostic-settings", "categories"]:
                return [{"name": "actual-category"}]
            self.assertEqual(args[:3], ["monitor", "diagnostic-settings", "list"])
            sub = args[args.index("--subscription") + 1]
            return [
                {
                    "name": self.lab.state["setting_name"],
                    "storageAccountId": self.lab.rg(sub, self.config["control_plane_group"])
                    + "/providers/Microsoft.Storage/storageAccounts/ddlogstorage"
                    + config_id,
                }
            ]

        def observe(source, account, sub, marker, started, probe, window):
            suffix = validation.digest(marker + started)[:12]
            self.lab.evidence(
                "blob-" + suffix,
                {
                    "source": source,
                    "account": account,
                    "marker": marker,
                    "stimulus_started_at": started,
                    "probe_window": window,
                    "proofs": [{"blob": "observed.json", "sha256": "a" * 64}],
                },
            )
            self.lab.evidence(
                "datadog-" + suffix,
                {"source": source, "marker": marker, "event_ids": ["actual-event-" + suffix], "probe_window": window},
            )

        self.lab.az = az
        self.lab.observe_blob_and_datadog = Mock(side_effect=observe)
        return sources, resources, assignments

    def test_delivery_binds_each_phase_to_its_own_export_and_ingested_event_receipts(self):
        sources, resources, assignments = self.delivery_fixture()
        self.lab.delivery("candidate", True)
        self.lab.delivery("late", True)
        candidate = self.lab.state["evidence"]["delivery-candidate"]
        late = self.lab.state["evidence"]["delivery-late"]
        for receipt in (candidate, late):
            self.assertTrue(receipt["complete"])
            self.assertEqual(receipt["run_id"], self.lab.run_id)
            self.assertEqual(receipt["config_digest"], self.lab.state["config_digest"])
            self.assertEqual(receipt["collector_sha256"], validation.HARNESS_SHA256)
            self.assertEqual(receipt["resources_sha256"], validation.digest(resources))
            self.assertEqual(receipt["assignments_sha256"], validation.digest(assignments))
            self.assertEqual({x["source"] for x in receipt["sources"]}, set(sources))
            for item in receipt["sources"]:
                for observation in item["observations"]:
                    self.assertEqual(
                        observation["sha256"], validation.digest(self.lab.state["evidence"][observation["key"]])
                    )
        first = next(x for x in candidate["sources"] if x["kind"] == "tm")
        second = next(x for x in late["sources"] if x["kind"] == "tm")
        self.assertEqual(first["marker"], second["marker"])
        self.assertNotEqual(first["stimulus_started_at"], second["stimulus_started_at"])
        self.assertNotEqual(first["observations"], second["observations"])

    def test_delivery_records_rejected_globals_without_inventing_events(self):
        sources, _, _ = self.delivery_fixture(globals_expected=False)
        self.lab.delivery("baseline", False)
        receipt = self.lab.state["evidence"]["delivery-baseline"]
        self.assertTrue(receipt["complete"])
        self.assertEqual(
            [x["source"] for x in receipt["sources"]], [next(s for s, i in sources.items() if i["kind"] == "regional")]
        )
        self.assertEqual(receipt["rejected_globals"], [next(s for s, i in sources.items() if i["kind"] == "tm")])

    def test_failed_delivery_invalidates_a_previous_passing_phase(self):
        self.delivery_fixture()
        self.lab.delivery("candidate", True)
        original = self.lab.observe_blob_and_datadog
        calls = 0

        def fail_later(*args):
            nonlocal calls
            calls += 1
            if calls == 2:
                raise validation.ValidationError("Missing actual source event")
            return original(*args)

        self.lab.observe_blob_and_datadog = Mock(side_effect=fail_later)
        with self.assertRaisesRegex(validation.ValidationError, "Missing actual"):
            self.lab.delivery("candidate", True)
        persisted = json.loads(self.lab.path.read_text())["evidence"]["delivery-candidate"]
        self.assertFalse(persisted["complete"])
        self.assertNotIn("completed_at", persisted)

    def test_delivery_cannot_pass_without_new_export_and_datadog_observations(self):
        self.delivery_fixture()
        self.lab.delivery("candidate", True)
        self.lab.observe_blob_and_datadog = Mock()
        with self.assertRaisesRegex(validation.ValidationError, "matched source"):
            self.lab.delivery("candidate", True)
        self.assertFalse(self.lab.state["evidence"]["delivery-candidate"]["complete"])

    def test_delivery_cannot_record_success_without_an_included_source(self):
        self.delivery_fixture()
        self.lab.state["sources"] = {}
        with self.assertRaisesRegex(validation.ValidationError, "no included source"):
            self.lab.delivery("candidate", True)
        self.assertFalse(self.lab.state["evidence"]["delivery-candidate"]["complete"])

    def test_probe_proof_keeps_both_blob_identities_and_ingested_transitions(self):
        self.lab.observe_buffers = Mock()
        source = "/subscriptions/sub/providers/Microsoft.Network/trafficManagerProfiles/source"
        marker = "unique-endpoint"
        window = {
            "down_requested_at": "2026-12-04T00:01:00+00:00",
            "up_requested_at": "2026-12-04T00:02:00+00:00",
        }
        down = {
            "time": "2026-12-04T00:01:30+00:00",
            "resourceId": source,
            "properties": {"endpoint": marker, "status": "Down"},
        }
        up = {
            "time": "2026-12-04T00:02:30+00:00",
            "resourceId": source,
            "properties": {"endpoint": marker, "status": "Up"},
        }

        def az(args):
            if args[:3] == ["storage", "container", "list"]:
                return [{"name": "insights-logs-probehealthstatusevents"}]
            if args[:3] == ["storage", "blob", "list"]:
                return [{"name": "down.json"}, {"name": "up.json"}]
            if args[:3] == ["storage", "blob", "download"]:
                record = down if args[args.index("--name") + 1] == "down.json" else up
                Path(args[args.index("--file") + 1]).write_text(json.dumps({"records": [record]}))
                return None
            self.fail(f"Unexpected command: {args}")

        self.lab.az = az
        self.lab.state["control_plane_id"] = "123456abcdef"
        events = [
            {
                "id": record["properties"]["status"],
                "attributes": {
                    "message": json.dumps(record),
                    "tags": ["forwarder:lfo", "control_plane_id:123456abcdef", "config_id:account"],
                    "attributes": {
                        "originContainer": "insights-logs-probehealthstatusevents",
                        "originBlob": record["properties"]["status"].lower() + ".json",
                    },
                },
            }
            for record in (down, up)
        ]
        with (
            patch.object(self.lab, "storage_auth", return_value=contextlib.nullcontext()),
            patch.object(self.lab, "datadog_search", return_value={"data": events}),
            patch.object(
                self.lab,
                "wait",
                side_effect=lambda probe, seconds: self.assertTrue(probe()),
            ),
        ):
            self.lab.observe_blob_and_datadog(
                source,
                "account",
                self.lab.sub_a,
                marker,
                "2026-12-04T00:00:00+00:00",
                True,
                window,
            )
        evidence = self.lab.state["evidence"]
        blob = next(value for key, value in evidence.items() if key.startswith("blob-"))
        self.assertEqual({proof["blob"] for proof in blob["proofs"]}, {"down.json", "up.json"})
        self.assertEqual(blob["stimulus_started_at"], "2026-12-04T00:00:00+00:00")
        self.assertGreaterEqual(blob["observed_export_latency_seconds"], 0)
        self.assertIn("observed_at", blob)
        ingested = next(value for key, value in evidence.items() if key.startswith("datadog-"))
        self.assertEqual(set(ingested["event_ids"]), {"Down", "Up"})
        self.assertEqual({record["status"] for record in ingested["records"]}, {"Down", "Up"})

    def test_nested_arm_cancellation_precedes_resource_deletion(self):
        root = "/providers/Microsoft.Management/managementGroups/lab/providers/Microsoft.Resources/deployments/root"
        child = self.lab.rg(self.lab.sub_a, "child") + "/providers/Microsoft.Resources/deployments/child"
        self.lab.state["root_deployment"] = root
        states = {root: "Running", child: "Running"}
        calls = []

        def az(args):
            url = args[args.index("--url") + 1].split("?")[0].removeprefix("https://management.azure.com")
            calls.append((args[2], url))
            if url.endswith("/cancel"):
                states[url.removesuffix("/cancel")] = "Canceled"
                return None
            if url.endswith("/operations"):
                return (
                    {
                        "value": [
                            {
                                "properties": {
                                    "targetResource": {
                                        "id": child,
                                        "resourceType": "Microsoft.Resources/deployments",
                                    }
                                }
                            }
                        ]
                    }
                    if url == root + "/operations"
                    else {"value": []}
                )
            return {"properties": {"provisioningState": states[url]}}

        self.lab.context()
        self.lab.az = az
        self.lab.cancel_deployments()
        self.assertEqual(states, {root: "Canceled", child: "Canceled"})
        cancels = [url for method, url in calls if method == "post"]
        self.assertEqual(cancels, [root + "/cancel", child + "/cancel"])


class TestBoundaries(unittest.TestCase):
    def test_failed_resource_reads_retain_sanitized_operation_and_target(self):
        group = "/subscriptions/00000000-0000-0000-0000-00000000000a/resourceGroups/owned"
        target = group + "/providers/Microsoft.App/jobs/resources-task-abcdef123456"
        commands = [
            (["resource", "show", "--ids", target], "resource show", target),
            (
                ["resource", "list", "--subscription", group.split("/")[2], "--resource-group", "owned"],
                "resource list",
                group,
            ),
        ]
        for args, operation, expected in commands:
            with self.subTest(operation=operation):
                process = Mock(returncode=3)
                process.communicate.return_value = ("", "ERROR: (ResourceNotFound) sig=private password=secret")
                with (
                    patch.object(subprocess, "Popen", return_value=process),
                    self.assertRaises(validation.CLIError) as failure,
                ):
                    validation.Azure(1)(args)
                self.assertEqual(failure.exception.context, {"operation": operation, "target": expected})
                self.assertNotIn("private", json.dumps(vars(failure.exception)))
                self.assertNotIn("secret", str(failure.exception))

    def test_error_context_never_retains_arbitrary_arguments_or_urls(self):
        for args in (
            ["rest", "--url", "https://example.invalid/?sig=secret", "--headers", "token=secret"],
            ["resource", "show", "--ids", "/subscriptions/bad/resourceGroups/secret"],
            ["resource", "show", "--ids", "https://example.invalid/?sig=secret"],
            ["resource", "list", "--subscription", "secret", "--resource-group", "owned"],
        ):
            with self.subTest(command=args[:2]):
                process = Mock(returncode=3)
                process.communicate.return_value = ("", "ERROR: (ResourceNotFound) secret")
                with (
                    patch.object(subprocess, "Popen", return_value=process),
                    self.assertRaises(validation.CLIError) as failure,
                ):
                    validation.Azure(1)(args)
                self.assertNotIn("secret", json.dumps(failure.exception.context))
                self.assertNotIn("target", failure.exception.context)

    def test_run_failure_preserves_read_context_before_finally_cleanup(self):
        target = (
            "/subscriptions/00000000-0000-0000-0000-00000000000a/resourceGroups/owned/providers/Microsoft.App/jobs/task"
        )
        process = Mock(returncode=3)
        process.communicate.return_value = ("", "ERROR: (ResourceNotFound) secret")
        with patch.object(subprocess, "Popen", return_value=process), self.assertRaises(validation.CLIError) as failure:
            validation.Azure(1)(["resource", "show", "--ids", target])
        lab = Mock(state={"phase": "preflight"})
        lab.up.side_effect = failure.exception
        order = []
        lab.evidence.side_effect = lambda *args: order.append("evidence")
        lab.down.side_effect = lambda: order.append("down")
        with (
            tempfile.TemporaryDirectory() as tmp,
            patch.object(validation, "Lab", return_value=lab),
            patch("builtins.print"),
        ):
            config = Path(tmp) / "config.json"
            config.write_text(json.dumps(example_config()))
            result = validation.main(["run", "--config", str(config), "--run-dir", str(Path(tmp) / "run")])
        self.assertEqual(result, 1)
        self.assertEqual(order, ["evidence", "down"])
        name, receipt = lab.evidence.call_args.args
        self.assertEqual(name, "run-failure")
        self.assertEqual(receipt["azure_resource_read"], {"operation": "resource show", "target": target})
        self.assertNotIn("secret", json.dumps(receipt))

    def test_validation_rejects_new_secret_fields(self):
        config = example_config()
        config["apiKey"] = "secret"
        with self.assertRaisesRegex(validation.ValidationError, "Unknown"):
            validation.validate_config(config)

    def test_mutable_images_are_rejected(self):
        config = example_config()
        config["candidate"]["images"]["resources_task"] = "registry/task:latest"
        with self.assertRaisesRegex(validation.ValidationError, "digest"):
            validation.validate_config(config)

    def test_journal_redaction_does_not_include_secrets_or_sas(self):
        value = validation.redact(
            {
                "storageAccountSas": "secret",
                "environment": [{"name": "DD_API_KEY", "value": "secret"}],
                "download": "https://account.blob.core.windows.net/lfo/initial_run.sh?sig=secret",
            }
        )
        self.assertNotIn("secret", json.dumps(value))
        self.assertIn("<redacted>", json.dumps(value))

    def test_exclusive_writer_lock(self):
        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp)
            with (
                validation.locked_run(path),
                self.assertRaisesRegex(validation.ValidationError, "Another process"),
                validation.locked_run(path),
            ):
                self.fail("second writer acquired lock")

    def test_command_errors_never_print_raw_credentials(self):
        process = Mock(returncode=1, pid=999999)
        process.communicate.return_value = (
            "",
            "ERROR: (AuthorizationFailed) DD_API_KEY=secret sig=private 403",
        )
        with (
            patch.object(subprocess, "Popen", return_value=process),
            self.assertRaises(validation.CLIError) as failure,
        ):
            validation.Azure(1)(["group", "show"])
        self.assertEqual(failure.exception.category, "forbidden")
        self.assertNotIn("private", str(failure.exception))
        self.assertNotIn("secret", str(failure.exception))

    def test_bare_404_does_not_establish_resource_absence(self):
        process = Mock(returncode=1)
        process.communicate.return_value = ("", "upstream proxy failure 404")
        with (
            patch.object(subprocess, "Popen", return_value=process),
            self.assertRaises(validation.CLIError) as failure,
        ):
            validation.Azure(1)(["group", "show"])
        self.assertEqual(failure.exception.category, "command-error")

    def test_repeated_signal_is_deferred_until_child_cleanup_finishes(self):
        process = Mock(pid=54321)

        def second_signal(**kwargs):
            os.kill(os.getpid(), signal.SIGTERM)
            return ("", "")

        # Use a callback so the second communicate injects a real second signal.
        calls = 0

        def communicate(**kwargs):
            nonlocal calls
            calls += 1
            if calls == 1:
                raise subprocess.TimeoutExpired("az", 1)
            return second_signal()

        process.communicate.side_effect = communicate
        handler = Mock(side_effect=RuntimeError("signal escaped cleanup"))
        previous = signal.signal(signal.SIGTERM, handler)
        try:
            with (
                patch.object(subprocess, "Popen", return_value=process),
                patch.object(os, "killpg"),
                self.assertRaises(validation.CLIError),
            ):
                validation.Azure(1)(["group", "create"])
            handler.assert_not_called()
            self.assertIs(signal.getsignal(signal.SIGTERM), handler)
        finally:
            signal.signal(signal.SIGTERM, previous)

    def test_timeout_stops_only_invocation_owned_process_group(self):
        process = Mock(pid=54321)
        process.communicate.side_effect = [subprocess.TimeoutExpired("az", 1), ("", "")]
        with (
            patch.object(subprocess, "Popen", return_value=process),
            patch.object(os, "killpg") as kill,
            self.assertRaises(validation.CLIError),
        ):
            validation.Azure(1)(["group", "create"])
        kill.assert_called_once_with(54321, signal.SIGTERM)


class AzureReadThrottleTests(unittest.TestCase):
    READ = [
        "rest",
        "--method",
        "get",
        "--url",
        "https://management.azure.com/subscriptions/00000000-0000-0000-0000-000000000001/resourceGroups/lab/providers/Microsoft.App/jobs/scaling?api-version=2026-01-01",
    ]
    THROTTLED = 'ERROR: Too Many Requests({"error":{"code":"TooManyRequests","message":"sig=private password=secret"}})'
    DNS_FAILED = "ERROR: Max retries exceeded with url: /private (Caused by NameResolutionError(\"Failed to resolve 'management.azure.com'; sig=private password=secret\"))"

    @contextlib.contextmanager
    def backend(self, responses, timeout=1000):
        self.now = 0.0
        processes = []
        for code, stdout, stderr, elapsed in responses:
            process = Mock(returncode=code, pid=999999)

            def communicate(*, timeout, reply=(stdout, stderr), elapsed=elapsed):
                self.now += elapsed
                return reply

            process.communicate.side_effect = communicate
            processes.append(process)

        def sleep(seconds):
            self.now += seconds

        with (
            patch.object(subprocess, "Popen", side_effect=processes) as popen,
            patch.object(validation.time, "monotonic", side_effect=lambda: self.now),
            patch.object(validation.time, "time", side_effect=lambda: self.now),
            patch.object(validation.time, "sleep", side_effect=sleep) as sleeper,
        ):
            yield validation.Azure(timeout), popen, sleeper, processes

    def test_throttled_read_recovers_without_resetting_command_budget(self):
        with self.backend([(1, "", self.THROTTLED, 0), (0, '{"ok":true}', "", 0)]) as (azure, popen, sleep, processes):
            self.assertEqual(azure(self.READ), {"ok": True})
            self.assertEqual(popen.call_count, 2)
            sleep.assert_called_once_with(60)
            self.assertEqual(processes[0].communicate.call_args.kwargs["timeout"], 1000)
            self.assertEqual(processes[1].communicate.call_args.kwargs["timeout"], 940)

    def test_rest_get_recovers_typed_dns_failure_with_original_deadline(self):
        with self.backend([(1, "", self.DNS_FAILED, 45), (0, '{"ok":true}', "", 0)]) as (
            azure,
            popen,
            sleep,
            processes,
        ):
            self.assertEqual(azure(self.READ), {"ok": True})
            self.assertEqual(popen.call_count, 2)
            sleep.assert_called_once_with(1)
            self.assertEqual(processes[1].communicate.call_args.kwargs["timeout"], 954)

    def test_rest_get_dns_retries_are_finite_and_redacted(self):
        with self.backend([(1, "", self.DNS_FAILED, 0)] * 4) as (azure, popen, sleep, _):
            with self.assertRaises(validation.CLIError) as failure:
                azure(self.READ)
            self.assertEqual(popen.call_count, 4)
            self.assertEqual([call.args[0] for call in sleep.call_args_list], [1, 2, 4])
            self.assertEqual(failure.exception.category, "name-resolution")
            self.assertNotIn("private", str(failure.exception))
            self.assertNotIn("secret", str(failure.exception))

    def test_dns_does_not_retry_writes_implicit_gets_or_unrecognized_commands(self):
        commands = [
            ["rest", "--method", method, "--url", self.READ[-1]] for method in ("put", "post", "patch", "delete")
        ]
        commands += [
            self.READ + ["--body", "{}"],
            self.READ + ["--method", "delete"],
            ["rest", "--url", self.READ[-1]],
            ["unknown-command", "show"],
            ["resource", "show", "delete"],
            ["storage", "blob", "download"],
            ["storage", "blob", "download", "--overwrite", "false"],
        ]
        for command in commands:
            with self.subTest(command=command), self.backend([(1, "", self.DNS_FAILED, 0)]) as (azure, popen, sleep, _):
                with self.assertRaises(validation.CLIError):
                    azure(command)
                self.assertEqual(popen.call_count, 1)
                sleep.assert_not_called()

    def test_dns_read_does_not_retry_untyped_or_certificate_and_permission_errors(self):
        errors = [
            "ERROR: Max retries exceeded",
            "ERROR: NameResolutionError without failed-resolution details",
            "ERROR: Failed to resolve host without a typed DNS failure",
            self.DNS_FAILED + " CERTIFICATE_VERIFY_FAILED",
            self.DNS_FAILED + " SSLError",
            self.DNS_FAILED + " AuthorizationFailed 403",
        ]
        for stderr in errors:
            with self.subTest(stderr=stderr), self.backend([(1, "", stderr, 0)]) as (azure, popen, sleep, _):
                with self.assertRaises(validation.CLIError):
                    azure(self.READ)
                self.assertEqual(popen.call_count, 1)
                sleep.assert_not_called()

    def test_dns_retry_stops_when_backoff_would_exhaust_original_budget(self):
        with self.backend([(1, "", self.DNS_FAILED, 29)], timeout=30) as (azure, popen, sleep, _):
            with self.assertRaises(validation.CLIError):
                azure(self.READ)
            self.assertEqual(popen.call_count, 1)
            sleep.assert_not_called()

    def test_read_respects_exposed_retry_after_seconds_or_date(self):
        for value, expected in (("7", 7), ("0", 1), ("Thu, 01 Jan 1970 00:02:00 GMT", 120), ("invalid secret", 60)):
            with (
                self.subTest(value=value),
                self.backend([(1, "", self.THROTTLED + "\nRetry-After: " + value, 0), (0, "{}", "", 0)]) as (
                    azure,
                    _,
                    sleep,
                    _,
                ),
            ):
                self.assertEqual(azure(self.READ), {})
                sleep.assert_called_once_with(expected)

    def test_writes_ambiguous_methods_and_read_bodies_are_not_retried(self):
        commands = [
            ["rest", "--method", method, "--url", self.READ[-1]] for method in ("put", "post", "patch", "delete")
        ]
        commands += [
            self.READ + ["--body", "{}"],
            self.READ + ["--method", "delete"],
            ["rest", "--url", self.READ[-1]],
            ["group", "create"],
        ]
        for command in commands:
            with self.subTest(command=command), self.backend([(1, "", self.THROTTLED, 0)]) as (azure, popen, sleep, _):
                with self.assertRaises(validation.CLIError):
                    azure(command)
                self.assertEqual(popen.call_count, 1)
                sleep.assert_not_called()

    def test_permission_absence_and_other_errors_are_not_retried(self):
        for stderr in (
            "ERROR: (AuthorizationFailed) 403",
            "ERROR: (ResourceNotFound)",
            'ERROR: Internal Server Error({"error":{"code":"InternalServerError"}})',
            self.THROTTLED + " AuthorizationFailed",
        ):
            with self.subTest(stderr=stderr), self.backend([(1, "", stderr, 0)]) as (azure, popen, sleep, _):
                with self.assertRaises(validation.CLIError):
                    azure(self.READ)
                self.assertEqual(popen.call_count, 1)
                sleep.assert_not_called()

    def test_repeated_throttling_has_a_finite_attempt_count_and_redacted_error(self):
        with self.backend([(1, "", self.THROTTLED, 0)] * 4) as (azure, popen, sleep, _):
            with self.assertRaises(validation.CLIError) as failure:
                azure(self.READ)
            self.assertEqual(popen.call_count, 4)
            self.assertEqual([call.args[0] for call in sleep.call_args_list], [60, 120, 240])
            self.assertEqual(failure.exception.category, "throttled")
            self.assertNotIn("secret", str(failure.exception))
            self.assertNotIn("private", str(failure.exception))

    def test_retry_after_beyond_remaining_budget_stops_without_sleep(self):
        with self.backend([(1, "", self.THROTTLED + "\nRetry-After: 60", 0)], timeout=30) as (azure, popen, sleep, _):
            with self.assertRaises(validation.CLIError):
                azure(self.READ)
            self.assertEqual(popen.call_count, 1)
            sleep.assert_not_called()

    def test_time_spent_in_failed_request_counts_toward_backoff_budget(self):
        with self.backend([(1, "", self.THROTTLED, 45)], timeout=90) as (azure, popen, sleep, _):
            with self.assertRaises(validation.CLIError):
                azure(self.READ)
            self.assertEqual(popen.call_count, 1)
            sleep.assert_not_called()

    def test_backoff_remains_interruptible_before_a_second_request(self):
        with self.backend([(1, "", self.THROTTLED, 0)]) as (azure, popen, sleep, _):
            sleep.side_effect = KeyboardInterrupt
            with self.assertRaises(KeyboardInterrupt):
                azure(self.READ)
            self.assertEqual(popen.call_count, 1)

    EXECUTIONS = [
        "containerapp",
        "job",
        "execution",
        "list",
        "--subscription",
        "00000000-0000-0000-0000-000000000001",
        "--resource-group",
        "lab",
        "--name",
        "scaling",
    ]
    DISCONNECTED = "ERROR: ('Connection aborted.', RemoteDisconnected('Remote end closed connection; sig=private password=secret'))"
    RESET = "ERROR: ('Connection aborted.', ConnectionResetError(104, 'Connection reset by peer; sig=private password=secret'))"
    UNREACHABLE = "ERROR: Max retries exceeded (Caused by NewConnectionError('[Errno 101] Network is unreachable; sig=private password=secret'))"
    UNAVAILABLE = (
        "ERROR: The command failed with an unexpected error.\n"
        "azure.cli.core.azclierror.HTTPError: Service Unavailable(<!DOCTYPE html>"
        "<style>body {color: red;}</style>sig=private password=secret)\n"
        "json.decoder.JSONDecodeError: Expecting property name enclosed in double quotes: line 1 column 2 (char 1)"
    )
    UNAVAILABLE_RENDERINGS = (
        UNAVAILABLE,
        "ERROR: Service Unavailable(<!DOCTYPE html><style>body {color: red;}</style>sig=private password=secret)",
        "ERROR: (ServiceUnavailable) sig=private password=secret\nCode: ServiceUnavailable",
    )

    def caller_reads(self):
        operations = set()
        for node in ast.walk(ast.parse(Path(validation.__file__).read_text())):
            if not isinstance(node, ast.List):
                continue
            words = []
            for child in node.elts:
                if not isinstance(child, ast.Constant) or not isinstance(child.value, str):
                    break
                if not re.fullmatch(r"[a-z][a-z0-9-]*", child.value):
                    break
                words.append(child.value)
            if len(words) > 1 and words[-1] in {"show", "list", "exists", "list-runtimes"}:
                operations.add(tuple(words))
        self.assertGreater(len(operations), 20)
        return [list(operation) for operation in sorted(operations)] + [
            self.READ,
            ["storage", "blob", "download", "--overwrite", "true"],
        ]

    def test_all_harness_reads_recover_network_errors_with_one_original_deadline(self):
        for command in self.caller_reads():
            for error in (self.DNS_FAILED, self.DISCONNECTED, self.RESET, self.UNREACHABLE):
                with (
                    self.subTest(command=command, error=error),
                    self.backend([(1, "", error, 45), (0, '{"ok":true}', "", 0)]) as (azure, popen, sleep, processes),
                ):
                    self.assertEqual(azure(command), {"ok": True})
                    self.assertEqual(popen.call_count, 2)
                    sleep.assert_called_once_with(1)
                    self.assertEqual(processes[1].communicate.call_args.kwargs["timeout"], 954)

    def test_all_harness_reads_recover_throttling_with_one_original_deadline(self):
        for command in self.caller_reads():
            with (
                self.subTest(command=command),
                self.backend([(1, "", self.THROTTLED, 45), (0, '{"ok":true}', "", 0)]) as (
                    azure,
                    popen,
                    sleep,
                    processes,
                ),
            ):
                self.assertEqual(azure(command), {"ok": True})
                self.assertEqual(popen.call_count, 2)
                sleep.assert_called_once_with(60)
                self.assertEqual(processes[1].communicate.call_args.kwargs["timeout"], 895)

    def test_read_transport_recovery_never_retries_security_errors(self):
        for command in (self.READ, self.EXECUTIONS):
            for error in (
                self.DNS_FAILED,
                self.DISCONNECTED,
                self.RESET,
                self.UNREACHABLE,
                *self.UNAVAILABLE_RENDERINGS,
            ):
                for security in (
                    "AuthenticationFailed 401",
                    "AuthorizationFailed 403",
                    "SSLError",
                    "CERTIFICATE_VERIFY_FAILED",
                ):
                    with (
                        self.subTest(command=command, security=security),
                        self.backend([(1, "", error + " " + security, 0)]) as (azure, popen, sleep, _),
                    ):
                        with self.assertRaises(validation.CLIError):
                            azure(command)
                        self.assertEqual(popen.call_count, 1)
                        sleep.assert_not_called()

    def test_reset_recovery_is_finite_and_redacted(self):
        with self.backend([(1, "", self.RESET, 0)] * 4) as (azure, popen, sleep, _):
            with self.assertRaises(validation.CLIError) as failure:
                azure(self.EXECUTIONS)
            self.assertEqual(popen.call_count, 4)
            self.assertEqual([call.args[0] for call in sleep.call_args_list], [1, 2, 4])
            self.assertEqual(failure.exception.category, "connection-interrupted")
            self.assertNotIn("secret", str(failure.exception))
            self.assertNotIn("private", str(failure.exception))

    def test_network_unreachable_retry_preserves_original_deadline_and_retry_bound(self):
        with self.backend([(1, "", self.UNREACHABLE, 45), (0, '{"ok":true}', "", 0)]) as (
            azure,
            popen,
            sleep,
            processes,
        ):
            self.assertEqual(azure(self.READ), {"ok": True})
            self.assertEqual(popen.call_count, 2)
            sleep.assert_called_once_with(1)
            self.assertEqual(processes[1].communicate.call_args.kwargs["timeout"], 954)
        with self.backend([(1, "", self.UNREACHABLE, 0)] * 4) as (azure, popen, sleep, _):
            with self.assertRaises(validation.CLIError) as failure:
                azure(self.READ)
            self.assertEqual(popen.call_count, 4)
            self.assertEqual([call.args[0] for call in sleep.call_args_list], [1, 2, 4])
            self.assertEqual(failure.exception.category, "connection-interrupted")
            self.assertNotIn("secret", str(failure.exception))
            self.assertNotIn("private", str(failure.exception))
        with self.backend([(1, "", self.UNREACHABLE, 29)], timeout=30) as (azure, popen, sleep, _):
            with self.assertRaises(validation.CLIError):
                azure(self.READ)
            self.assertEqual(popen.call_count, 1)
            sleep.assert_not_called()

    def test_network_unreachable_requires_typed_errno_and_preserves_security_failures(self):
        errors = [
            "ERROR: Network is unreachable",
            "ERROR: NewConnectionError without the observed errno",
            "ERROR: [Errno 101] Network is unreachable without a typed exception",
            "ERROR: NewConnectionError('[Errno 113] No route to host')",
            *[
                self.UNREACHABLE + " " + security
                for security in (
                    "AuthenticationFailed 401",
                    "AuthorizationFailed 403",
                    "SSLError",
                    "CERTIFICATE_VERIFY_FAILED",
                )
            ],
        ]
        for error in errors:
            with self.subTest(error=error), self.backend([(1, "", error, 0)]) as (azure, popen, sleep, _):
                with self.assertRaises(validation.CLIError):
                    azure(self.READ)
                self.assertEqual(popen.call_count, 1)
                sleep.assert_not_called()

    def test_all_reads_recover_original_service_unavailable_semantics(self):
        for command in self.caller_reads():
            for error in self.UNAVAILABLE_RENDERINGS:
                with (
                    self.subTest(command=command, error=error),
                    self.backend([(1, "", error, 153), (0, '{"ok":true}', "", 0)]) as (azure, popen, sleep, processes),
                ):
                    self.assertEqual(azure(command), {"ok": True})
                    self.assertEqual(popen.call_count, 2)
                    sleep.assert_called_once_with(1)
                    self.assertEqual(processes[0].communicate.call_args.kwargs["timeout"], 1000)
                    self.assertEqual(processes[1].communicate.call_args.kwargs["timeout"], 846)

    def test_service_unavailable_retries_are_finite_and_redacted(self):
        with self.backend([(1, "", self.UNAVAILABLE, 0)] * 4) as (azure, popen, sleep, _):
            with self.assertRaises(validation.CLIError) as failure:
                azure(self.EXECUTIONS)
            self.assertEqual(popen.call_count, 4)
            self.assertEqual([call.args[0] for call in sleep.call_args_list], [1, 2, 4])
            self.assertEqual(failure.exception.category, "service-unavailable")
            self.assertNotIn("private", str(failure.exception))
            self.assertNotIn("secret", str(failure.exception))
            self.assertNotIn("JSONDecodeError", str(failure.exception))

    def test_service_unavailable_honors_retry_after_and_original_budget(self):
        for value, expected in (("7", 7), ("0", 1), ("Thu, 01 Jan 1970 00:02:00 GMT", 120), ("invalid secret", 1)):
            with (
                self.subTest(value=value),
                self.backend([(1, "", self.UNAVAILABLE + "\nRetry-After: " + value, 0), (0, "{}", "", 0)]) as (
                    azure,
                    _,
                    sleep,
                    processes,
                ),
            ):
                self.assertEqual(azure(self.READ), {})
                sleep.assert_called_once_with(expected)
                self.assertEqual(processes[1].communicate.call_args.kwargs["timeout"], 1000 - expected)
        for response, timeout in (
            ((1, "", self.UNAVAILABLE, 29), 30),
            ((1, "", self.UNAVAILABLE + "\nRetry-After: 120", 0), 90),
        ):
            with self.subTest(timeout=timeout), self.backend([response], timeout=timeout) as (azure, popen, sleep, _):
                with self.assertRaises(validation.CLIError):
                    azure(self.READ)
                self.assertEqual(popen.call_count, 1)
                sleep.assert_not_called()

    def test_service_unavailable_does_not_retry_generic_JSON_or_other_HTTP_failures(self):
        errors = (
            "ERROR: JSONDecodeError: Expecting property name; Service Unavailable",
            "ERROR: Invalid configuration mentions Service Unavailable",
            "HTTPError: Service Unavailable(unknown source)",
            "azure.cli.core.azclierror.HTTPError: Bad Request(body mentions Service Unavailable)",
            "ERROR: Service UnavailableForResource(unknown)",
            "ERROR: (ServiceUnavailableForResource) unknown",
            "ERROR: Internal Server Error(unrecognized)",
            "ERROR: Bad Gateway(unrecognized)",
            "ERROR: Gateway Timeout(unrecognized)",
        )
        for error in errors:
            with self.subTest(error=error), self.backend([(1, "", error, 0)]) as (azure, popen, sleep, _):
                with self.assertRaises(validation.CLIError):
                    azure(self.READ)
                self.assertEqual(popen.call_count, 1)
                sleep.assert_not_called()
        with self.backend([(0, "not JSON", self.UNAVAILABLE, 0)]) as (azure, popen, sleep, _):
            with self.assertRaises(validation.CLIError) as failure:
                azure(self.READ)
            self.assertEqual(failure.exception.category, "non-JSON response")
            self.assertEqual(popen.call_count, 1)
            sleep.assert_not_called()

    def test_transport_errors_never_repeat_mutations_or_ambiguous_read_flags(self):
        commands = [
            ["resource", "delete"],
            ["resource", "update"],
            ["containerapp", "job", "start"],
            ["containerapp", "job", "update"],
            ["monitor", "diagnostic-settings", "delete"],
            ["role", "assignment", "create"],
            ["storage", "blob", "upload"],
            ["storage", "blob", "delete"],
            ["storage", "blob", "download", "--overwrite", "true", "--overwrite=false"],
            self.READ + ["--method=delete"],
            self.READ + ["-m", "delete"],
            self.READ + ["-mdelete"],
            self.READ + ["--body={}"],
            self.READ + ["-b", "{}"],
        ]
        for command in commands:
            for error in (
                self.DNS_FAILED,
                self.DISCONNECTED,
                self.RESET,
                self.UNREACHABLE,
                self.THROTTLED,
                *self.UNAVAILABLE_RENDERINGS,
            ):
                with (
                    self.subTest(command=command, error=error),
                    self.backend([(1, "", error, 0)]) as (
                        azure,
                        popen,
                        sleep,
                        _,
                    ),
                ):
                    with self.assertRaises(validation.CLIError):
                        azure(command)
                    self.assertEqual(popen.call_count, 1)
                    sleep.assert_not_called()

    def test_execution_list_recovers_connection_drop_with_original_deadline(self):
        with self.backend([(1, "", self.DISCONNECTED, 45), (0, '[{"status":"Succeeded"}]', "", 0)]) as (
            azure,
            popen,
            sleep,
            processes,
        ):
            self.assertEqual(azure(self.EXECUTIONS), [{"status": "Succeeded"}])
            self.assertEqual(popen.call_count, 2)
            sleep.assert_called_once_with(1)
            self.assertEqual(processes[0].communicate.call_args.kwargs["timeout"], 1000)
            self.assertEqual(processes[1].communicate.call_args.kwargs["timeout"], 954)

    def test_execution_list_connection_retries_are_finite_and_redacted(self):
        with self.backend([(1, "", self.DISCONNECTED, 0)] * 4) as (azure, popen, sleep, _):
            with self.assertRaises(validation.CLIError) as failure:
                azure(self.EXECUTIONS)
            self.assertEqual(popen.call_count, 4)
            self.assertEqual([call.args[0] for call in sleep.call_args_list], [1, 2, 4])
            self.assertEqual(failure.exception.category, "connection-interrupted")
            self.assertNotIn("secret", str(failure.exception))
            self.assertNotIn("private", str(failure.exception))

    def test_execution_list_other_errors_are_not_retried(self):
        responses = [
            (1, "", "ERROR: (AuthorizationFailed) 403 " + self.DISCONNECTED, 0),
            (1, "", "ERROR: (ResourceNotFound) " + self.DISCONNECTED, 0),
            (1, "", "ERROR: Internal Server Error", 0),
            (1, "", "ERROR: connection aborted without a typed remote disconnect", 0),
            (1, "", "ERROR: RemoteDisconnected without connection-aborted evidence", 0),
            (0, "not JSON", self.DISCONNECTED, 0),
        ]
        for response in responses:
            with self.subTest(response=response[:1]), self.backend([response]) as (azure, popen, sleep, _):
                with self.assertRaises(validation.CLIError):
                    azure(self.EXECUTIONS)
                self.assertEqual(popen.call_count, 1)
                sleep.assert_not_called()

    def test_connection_drop_on_other_commands_is_not_retried(self):
        commands = [
            ["containerapp", "job", "start"],
            ["containerapp", "job", "stop"],
            ["containerapp", "job", "update"],
            ["containerapp", "job", "execution", "show"],
            ["unknown-command", "show"],
            ["rest", "--method", "post", "--body", "{}", "--url", self.READ[-1]],
        ]
        for command in commands:
            with (
                self.subTest(command=command),
                self.backend([(1, "", self.DISCONNECTED, 0)]) as (
                    azure,
                    popen,
                    sleep,
                    _,
                ),
            ):
                with self.assertRaises(validation.CLIError):
                    azure(command)
                self.assertEqual(popen.call_count, 1)
                sleep.assert_not_called()

    def test_execution_list_connection_retry_cannot_exceed_command_budget(self):
        with self.backend([(1, "", self.DISCONNECTED, 29)], timeout=30) as (azure, popen, sleep, _):
            with self.assertRaises(validation.CLIError):
                azure(self.EXECUTIONS)
            self.assertEqual(popen.call_count, 1)
            sleep.assert_not_called()

    def test_execution_list_connection_backoff_remains_interruptible(self):
        with self.backend([(1, "", self.DISCONNECTED, 0)]) as (azure, popen, sleep, _):
            sleep.side_effect = KeyboardInterrupt
            with self.assertRaises(KeyboardInterrupt):
                azure(self.EXECUTIONS)
            self.assertEqual(popen.call_count, 1)


if __name__ == "__main__":
    unittest.main()
