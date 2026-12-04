# Unless explicitly stated otherwise all files in this repository are licensed under the Apache-2 License.
# Copyright 2026 Datadog, Inc.

import copy
import json
import os
import signal
import subprocess
import tempfile
import unittest
from pathlib import Path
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
                "endpoints": {"resourceManager": "https://management.azure.com/"},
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
    return json.loads((Path(__file__).parents[1] / "global_resource_fixtures/sandbox.example.json").read_text())


class TestLab(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.root = Path(self.tmp.name)
        self.config = example_config()
        self.azure = FakeAzure(self.config)
        self.lab = validation.Lab(self.root, self.config, self.azure)

    def test_changed_role_definition_fails_unchanged_grants_gate(self):
        assignments = [{"id": "/assignments/b"}, {"id": "/assignments/a"}]
        definitions = [{"id": "/roles/a", "permissions": [{"actions": ["read"]}]}]

        def inventory(args):
            if args[:3] == ["role", "assignment", "list"]:
                return assignments
            if args[:3] == ["role", "definition", "list"]:
                return definitions
            self.fail(f"Unexpected command: {args}")

        self.lab.az = inventory
        self.lab.capture_grants("baseline")
        assignments.reverse()
        self.lab.capture_grants("candidate")
        definitions[0]["permissions"][0]["actions"].append("write")
        with self.assertRaisesRegex(validation.ValidationError, "role definitions changed"):
            self.lab.capture_grants("changed")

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

    def test_unvalidated_scenarios_fail_before_writes(self):
        for scenario in ("fresh", "recovery"):
            self.lab.config["scenario"] = scenario
            with self.assertRaisesRegex(validation.ValidationError, "not validated"):
                self.lab.preflight()
        self.assertEqual(self.lab.state["operations"], [])

    def test_cannot_stage_with_active_writers(self):
        with self.assertRaisesRegex(validation.ValidationError, "Pause all writers"):
            self.lab.stage_tasks("candidate")
        self.assertEqual(self.lab.state["operations"], [])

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

    def test_delivery_readiness_requires_actual_assignment_and_owned_setting(self):
        self.lab.state["sources"] = {"/source": {"subscription": self.lab.sub_a, "kind": "regional"}}
        self.lab.state["setting_name"] = "owned-setting"
        resources = {self.lab.sub_a: {"eastus": {"/source": {"include": True}}}}
        assignments = {}
        with patch.object(
            self.lab,
            "cache",
            side_effect=lambda name: resources if name == "resources.json" else assignments,
        ):
            self.assertFalse(self.lab.routes_ready(True))
            assignments[self.lab.sub_a] = {"eastus": {"resources": {"/source": "abc"}}}
            self.lab.az = Mock(return_value={"value": []})
            self.assertFalse(self.lab.routes_ready(True))
            expected = (
                self.lab.rg(self.lab.sub_a, self.config["control_plane_group"])
                + "/providers/Microsoft.Storage/storageAccounts/ddlogstorageabc"
            )
            self.lab.az.return_value = {"value": [{"name": "owned-setting", "storageAccountId": expected}]}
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


if __name__ == "__main__":
    unittest.main()
