# Unless explicitly stated otherwise all files in this repository are licensed under the Apache-2 License.

# This product includes software developed at Datadog (https://www.datadoghq.com/) Copyright 2025 Datadog, Inc.

# stdlib
from copy import deepcopy
from json import dumps
from typing import Any
from unittest import TestCase
from unittest.mock import Mock, call
from uuid import uuid4

# 3p
from azure.core.exceptions import HttpResponseError

# project
from cache.env import (
    CONTROL_PLANE_ID_SETTING,
    CONTROL_PLANE_REGION_SETTING,
    RESOURCE_PROVIDER_CONFIGS_SETTING,
)
from cache.resources_cache import (
    RESOURCE_CACHE_BLOB,
    RegionToResourcesDict,
    ResourceCache,
    ResourceCacheV1,
    ResourceMetadata,
    ResourceProviderConfigs,
    _deserialize_v2_resource_cache,
)
from tasks.client.datadog_api_client import StatusCode
from tasks.resources_task import RESOURCES_TASK_NAME, ResourcesTask, place_global_resources
from tasks.tests.common import AsyncMockClient, TaskTestCase, UnexpectedException, async_generator, mock
from tasks.version import VERSION

sub_id1 = "a062baee-fdd3-4784-beb4-d817f591422c"
sub_id2 = "77602a31-36b2-4417-a27c-9071107ca3e6"
sub1 = mock(subscription_id=sub_id1)
sub2 = mock(subscription_id=sub_id2)

SUPPORTED_REGION_1 = "norwayeast"
SUPPORTED_REGION_2 = "southafricanorth"
CONTAINER_APPS_UNSUPPORTED_REGION = "newzealandnorth"
UNSUPPORTED_REGION = "uae"
resource1 = mock(id="res1", name="1", location=SUPPORTED_REGION_1, type="Microsoft.KeyVault/vaults")
resource2 = mock(id="res2", name="2", location=SUPPORTED_REGION_1, type="Microsoft.Network/applicationgateways")
resource3 = mock(id="res3", name="3", location=SUPPORTED_REGION_2, type="Microsoft.Network/loadBalancers")
included_metadata = ResourceMetadata(include=True)


class TestResourcesTask(TaskTestCase):
    TASK_NAME = RESOURCES_TASK_NAME

    def setUp(self) -> None:
        super().setUp()
        self.sub_client = AsyncMockClient()
        self.subscription_client_mock = self.patch("SubscriptionClient")
        self.subscription_client_mock.return_value = self.sub_client
        self.datadog_client = AsyncMockClient()
        self.patch_path("tasks.task.DatadogClient").return_value = self.datadog_client
        self.resource_client = self.patch("ResourceClient")
        self.resource_client_mapping: ResourceCache = {}
        self.log = self.patch_path("tasks.task.log").getChild.return_value

        self.resource_mock_client = AsyncMockClient()
        self.resource_mock_client.log = self.log
        self.last_resource_client_base_url: str | None = None

        self.last_resource_client_kwargs: dict[str, Any] = {}

        def create_resource_client(_log: Any, _cred: Any, _tags: Any, sub_id: str, base_url: str = "", **kwargs: Any):
            assert sub_id in self.resource_client_mapping, "subscription not mocked properly"
            self.last_resource_client_base_url = base_url
            self.last_resource_client_kwargs = kwargs
            self.resource_mock_client.get_resources_per_region.return_value = self.resource_client_mapping[sub_id]
            return self.resource_mock_client

        self.resource_client.side_effect = create_resource_client

    async def run_resources_task(
        self, cache: ResourceCache | ResourceCacheV1, execution_id: str = "", is_initial_run: bool = False
    ) -> ResourcesTask:
        async with ResourcesTask(
            dumps(cache, default=list), is_initial_run=is_initial_run, execution_id=execution_id
        ) as task:
            await task.run()
        return task

    @property
    def cache(self) -> ResourceCache:
        return self.cache_value(RESOURCE_CACHE_BLOB, _deserialize_v2_resource_cache)

    async def test_global_placement_is_visible_before_publication_and_stable(self):
        self.env[CONTROL_PLANE_REGION_SETTING] = "EastUS"
        self.resource_client_mapping = {
            sub_id1: {"global": {"global-a": included_metadata}, "eastus": {"regional": included_metadata}},
            sub_id2: {
                "global": {"global-b": ResourceMetadata(include=False)},
                "westus": {"regional-b": included_metadata},
            },
        }
        expected: ResourceCache = {
            sub_id1: {"eastus": {"global-a": included_metadata, "regional": included_metadata}},
            sub_id2: {
                "eastus": {"global-b": ResourceMetadata(include=False)},
                "westus": {"regional-b": included_metadata},
            },
        }
        for initial in (False, True):
            self.sub_client.subscriptions.list = Mock(return_value=async_generator(sub1, sub2))
            async with ResourcesTask("{}", is_initial_run=initial) as task:
                await task.run()
                self.assertEqual(task.resource_cache, expected)
            self.assertEqual(self.cache, expected)
            self.write_cache.reset_mock()
            self.sub_client.subscriptions.list = Mock(return_value=async_generator(sub1, sub2))
            await self.run_resources_task(expected, is_initial_run=initial)
            self.write_cache.assert_not_called()

    async def test_invalid_global_target_aborts_without_replacing_cache(self):
        for target in ("global", ""):
            for initial in (False, True):
                with self.subTest(target=target, initial=initial):
                    self.env[CONTROL_PLANE_REGION_SETTING] = target
                    self.patch("get_config_option", return_value=target)
                    self.sub_client.subscriptions.list = Mock(return_value=async_generator(sub1))
                    self.resource_client_mapping = {sub_id1: {"global": {"g": included_metadata}}}
                    status = self.patch("ResourcesTask.submit_status_update")
                    self.write_cache.reset_mock()
                    with self.assertRaisesRegex(ValueError, "Invalid control-plane region"):
                        await self.run_resources_task(
                            {sub_id1: {"eastus": {"previous": included_metadata}}}, is_initial_run=initial
                        )
                    self.write_cache.assert_not_called()
                    message = f"Invalid control-plane region for global placement: target={target!r}, subscription={sub_id1}, global_count=1"
                    status.assert_any_await("resources_list", StatusCode.DESERIALIZATION_ERROR, message)
                    self.log.error.assert_called_with(message)

    async def test_invalid_cache(self):
        self.sub_client.subscriptions.list = Mock(return_value=async_generator(sub1, sub2))
        self.resource_client_mapping = {
            sub_id1: {
                SUPPORTED_REGION_1: {
                    "res1": included_metadata,
                    "res2": included_metadata,
                }
            },
            sub_id2: {SUPPORTED_REGION_2: {"res3": included_metadata}},
        }

        async with ResourcesTask("[[[[{{{{{asjdklahjs]]]}}}") as task:
            await task.run()

        self.log.warning.assert_called_once_with("Resource Cache is in an invalid format, task will reset the cache")
        self.write_cache.assert_called_once()
        self.assertEqual(
            self.cache,
            {
                sub_id1: {
                    SUPPORTED_REGION_1: {
                        "res1": included_metadata,
                        "res2": included_metadata,
                    }
                },
                sub_id2: {SUPPORTED_REGION_2: {"res3": included_metadata}},
            },
        )
        self.subscription_client_mock.assert_called_once_with(self.credential, base_url="https://management.azure.com")
        self.assertEqual(self.last_resource_client_base_url, "https://management.azure.com")

    async def test_gov_cloud_base_url(self):
        self.env[CONTROL_PLANE_REGION_SETTING] = "usgovarizona"
        self.sub_client.subscriptions.list = Mock(return_value=async_generator(sub1))
        self.resource_client_mapping = {
            sub_id1: {SUPPORTED_REGION_1: {"res1": included_metadata}},
        }

        await self.run_resources_task({})

        self.subscription_client_mock.assert_called_once_with(
            self.credential, base_url="https://management.usgovcloudapi.net"
        )
        self.assertEqual(self.last_resource_client_base_url, "https://management.usgovcloudapi.net")

    async def test_cache_upgrade_schema(self):
        self.sub_client.subscriptions.list = Mock(return_value=async_generator(sub1, sub2))
        self.resource_client_mapping = {
            sub_id1: {SUPPORTED_REGION_1: {"res1": included_metadata, "res2": included_metadata}},
            sub_id2: {SUPPORTED_REGION_2: {"res3": included_metadata}},
        }

        await self.run_resources_task(
            {sub_id1: {SUPPORTED_REGION_1: {"res1", "res2"}}, sub_id2: {SUPPORTED_REGION_2: {"res3"}}}
        )

        self.log.warning.assert_called_once_with("Detected resource cache schema upgrade, flushing cache")
        self.write_cache.assert_called_once()

        self.assertEqual(
            self.cache,
            {
                sub_id1: {SUPPORTED_REGION_1: {"res1": included_metadata, "res2": included_metadata}},
                sub_id2: {SUPPORTED_REGION_2: {"res3": included_metadata}},
            },
        )

    async def test_cache_upgrade_schema_add_resources(self):
        self.sub_client.subscriptions.list = Mock(return_value=async_generator(sub1, sub2))
        self.resource_client_mapping = {
            sub_id1: {SUPPORTED_REGION_1: {"res1": included_metadata, "res2": included_metadata}},
            sub_id2: {SUPPORTED_REGION_2: {"res3": included_metadata}},
        }

        await self.run_resources_task(
            {
                sub_id1: {SUPPORTED_REGION_1: {"res1", "res2", "res3"}},
                sub_id2: {SUPPORTED_REGION_2: {"res4", "res5", "res6"}},
            }
        )

        self.log.warning.assert_called_once_with("Detected resource cache schema upgrade, flushing cache")
        self.assertEqual(self.write_cache.call_count, 2)

        self.assertEqual(
            self.cache,
            {
                sub_id1: {SUPPORTED_REGION_1: {"res1": included_metadata, "res2": included_metadata}},
                sub_id2: {SUPPORTED_REGION_2: {"res3": included_metadata}},
            },
        )

    async def test_empty_cache_adds_resources(self):
        self.sub_client.subscriptions.list = Mock(return_value=async_generator(sub1, sub2))
        self.resource_client_mapping = {
            sub_id1: {SUPPORTED_REGION_1: {"res1": included_metadata, "res2": included_metadata}},
            sub_id2: {SUPPORTED_REGION_2: {"res3": included_metadata}},
        }

        async with ResourcesTask("") as task:
            await task.run()

        self.log.warning.assert_called_once_with("Resource Cache is in an invalid format, task will reset the cache")
        self.write_cache.assert_called_once()
        self.assertEqual(
            self.cache,
            {
                sub_id1: {SUPPORTED_REGION_1: {"res1": included_metadata, "res2": included_metadata}},
                sub_id2: {SUPPORTED_REGION_2: {"res3": included_metadata}},
            },
        )

    async def test_no_new_resources_doesnt_cache(self):
        self.sub_client.subscriptions.list = Mock(return_value=async_generator(sub1, sub2))
        self.resource_client_mapping = {
            sub_id1: {SUPPORTED_REGION_1: {"res1": included_metadata, "res2": included_metadata}},
            sub_id2: {SUPPORTED_REGION_2: {"res3": included_metadata}},
        }
        await self.run_resources_task(
            {
                sub_id1: {SUPPORTED_REGION_1: {"res1": included_metadata, "res2": included_metadata}},
                sub_id2: {SUPPORTED_REGION_2: {"res3": included_metadata}},
            }
        )

        self.write_cache.assert_not_called()

    async def test_resources_gone(self):
        self.sub_client.subscriptions.list = Mock(return_value=async_generator(sub1, sub2))
        self.resource_client_mapping = {
            sub_id1: {},
            sub_id2: {},
        }
        await self.run_resources_task(
            {
                sub_id1: {SUPPORTED_REGION_2: {"res1": included_metadata, "res2": included_metadata}},
                sub_id2: {SUPPORTED_REGION_1: {"res3": included_metadata}},
            }
        )
        self.write_cache.assert_called_once()
        self.assertEqual(self.cache, {})

    async def test_subscriptions_gone(self):
        self.sub_client.subscriptions.list = Mock(return_value=async_generator())
        # we dont return any subscriptions, so we should never call the resource client, if we do, it will error
        await self.run_resources_task(
            {
                sub_id1: {SUPPORTED_REGION_1: {"res1": included_metadata, "res2": included_metadata}},
                sub_id2: {SUPPORTED_REGION_2: {"res3": included_metadata}},
            }
        )
        self.write_cache.assert_called_once()
        self.assertEqual(self.cache, {})

    async def test_unexpected_failure_skips_cache_write(self):
        write_caches = self.patch("ResourcesTask.write_caches")
        self.sub_client.subscriptions.list = Mock(side_effect=UnexpectedException("unexpected"))
        with self.assertRaises(UnexpectedException):
            await self.run_resources_task(
                {
                    sub_id1: {SUPPORTED_REGION_1: {"res1": included_metadata, "res2": included_metadata}},
                    sub_id2: {SUPPORTED_REGION_2: {"res3": included_metadata}},
                }
            )
        write_caches.assert_not_awaited()

    async def test_unmonitored_subscriptions_ignored(self):
        sub_id3 = "6522f787-edd0-4005-a901-d61c0ee60cb8"

        def getenv_mock(name, default=None):
            env_vars = {
                "MONITORED_SUBSCRIPTIONS": '["a062baee-fdd3-4784-beb4-d817f591422c", "77602a31-36b2-4417-a27c-9071107ca3e6"]'
            }
            return env_vars.get(name, default)

        self.patch("getenv").side_effect = getenv_mock
        self.sub_client.subscriptions.list = Mock(return_value=async_generator(sub1, Mock(subscription_id=sub_id3)))
        self.resource_client_mapping = {
            sub_id1: {SUPPORTED_REGION_1: {"res1": included_metadata, "res2": included_metadata}},
            sub_id2: {SUPPORTED_REGION_2: {"res3": included_metadata}},
        }
        await self.run_resources_task({})
        self.write_cache.assert_called_once()
        self.assertEqual(
            self.cache,
            {sub_id1: {SUPPORTED_REGION_1: {"res1": included_metadata, "res2": included_metadata}}},
        )

    def patch_resource_provider_configs(self, value: str | None) -> None:
        self.patch("getenv").side_effect = lambda name, default=None: (
            value if name == RESOURCE_PROVIDER_CONFIGS_SETTING else default
        )

    async def test_resource_provider_configs_unset_defaults(self):
        # GIVEN RESOURCE_PROVIDER_CONFIGS is unset
        self.patch_resource_provider_configs(None)
        self.sub_client.subscriptions.list = Mock(return_value=async_generator(sub1))
        self.resource_client_mapping = {sub_id1: {SUPPORTED_REGION_1: {"res1": included_metadata}}}

        # WHEN
        await self.run_resources_task({})

        # THEN
        expected_resource_provider_configs = ResourceProviderConfigs(overrides={}, logs_enabled_default=True)
        self.assertEqual(
            self.last_resource_client_kwargs, {"resource_provider_configs": expected_resource_provider_configs}
        )
        self.log.error.assert_not_called()

    async def test_resource_provider_configs_passed_to_resource_client(self):
        # GIVEN RESOURCE_PROVIDER_CONFIGS disabling logs by default, with web and keyvault overrides
        resource_provider_configs_setting = dumps(
            {
                "logs_enabled_default": False,
                "providers": [
                    {"namespace": "Microsoft.Web", "logs_enabled": True},
                    {"namespace": " microsoft.KEYVAULT ", "logs_enabled": False},
                ],
            }
        )
        self.patch_resource_provider_configs(resource_provider_configs_setting)
        self.sub_client.subscriptions.list = Mock(return_value=async_generator(sub1))
        self.resource_client_mapping = {sub_id1: {SUPPORTED_REGION_1: {"res1": included_metadata}}}

        # WHEN
        await self.run_resources_task({})

        # THEN
        expected_resource_provider_configs = ResourceProviderConfigs(
            overrides={"microsoft.web": True, "microsoft.keyvault": False}, logs_enabled_default=False
        )
        self.assertEqual(
            self.last_resource_client_kwargs, {"resource_provider_configs": expected_resource_provider_configs}
        )

    async def test_invalid_resource_provider_configs_leaves_cache_unchanged(self):
        # GIVEN an existing resource cache and an override missing logs_enabled in RESOURCE_PROVIDER_CONFIGS
        invalid_resource_provider_configs_setting = (
            '{"logs_enabled_default": false, "providers": [{"namespace": "Microsoft.Web"}]}'
        )
        self.patch_resource_provider_configs(invalid_resource_provider_configs_setting)
        self.sub_client.subscriptions.list = Mock(return_value=async_generator(sub1))
        # what the task would write if it kept the disabled default but dropped the Microsoft.Web override
        self.resource_client_mapping = {sub_id1: {SUPPORTED_REGION_1: {"res1": ResourceMetadata(include=False)}}}
        initial_resource_cache: ResourceCache = {sub_id1: {SUPPORTED_REGION_1: {"res1": included_metadata}}}

        # WHEN
        await self.run_resources_task(initial_resource_cache)

        # THEN
        self.log.error.assert_called_once_with(
            "Invalid value for %s, resource cache will not be updated: %s",
            RESOURCE_PROVIDER_CONFIGS_SETTING,
            invalid_resource_provider_configs_setting,
        )
        self.subscription_client_mock.assert_not_called()
        self.resource_client.assert_not_called()
        self.write_cache.assert_not_called()

    async def test_tags(self):
        self.env[CONTROL_PLANE_ID_SETTING] = "a2b4c5d6"
        self.sub_client.subscriptions.list = Mock(return_value=async_generator())

        task = await self.run_resources_task({})

        self.assertCountEqual(
            task.tags,
            [
                "forwarder:lfocontrolplane",
                "task:resources_task",
                "control_plane_id:a2b4c5d6",
                f"version:{VERSION}",
            ],
        )

    async def test_initial_run_golden_path(self):
        self.sub_client.subscriptions.list = Mock(return_value=async_generator(sub1, sub2))
        self.resource_client_mapping = {
            sub_id1: {SUPPORTED_REGION_1: {"res1": included_metadata, "res2": included_metadata}},
            sub_id2: {SUPPORTED_REGION_2: {"res3": included_metadata}},
        }
        status_client = AsyncMockClient()
        self.datadog_client.submit_status_update = status_client

        uuid = str(uuid4())

        await self.run_resources_task({}, is_initial_run=True, execution_id=uuid)

        expected_calls = [
            call("resources_task.task_start", StatusCode.OK, "Resources task started", uuid, "unknown", "unknown"),
            call("resources_task.task_complete", StatusCode.OK, "Resources task completed", uuid, "unknown", "unknown"),
        ]

        status_client.assert_has_calls(expected_calls)
        self.assertEqual(status_client.call_count, len(expected_calls))

    async def test_subscriptions_list_errors(self):
        test_string = "meow"
        self.sub_client.subscriptions.list = Mock(return_value=async_generator(HttpResponseError(test_string)))
        self.resource_client_mapping = {
            sub_id1: {SUPPORTED_REGION_1: {"res1": included_metadata, "res2": included_metadata}},
            sub_id2: {SUPPORTED_REGION_2: {"res3": included_metadata}},
        }
        status_client = AsyncMockClient()
        self.datadog_client.submit_status_update = status_client

        uuid = str(uuid4())

        await self.run_resources_task({}, is_initial_run=True, execution_id=uuid)

        expected_calls = [
            call("resources_task.task_start", StatusCode.OK, "Resources task started", uuid, "unknown", "unknown"),
            call(
                "resources_task.subscriptions_list",
                StatusCode.AZURE_RESPONSE_ERROR,
                f"Failed to list subscriptions. Reason: {test_string}",
                uuid,
                "unknown",
                "unknown",
            ),
        ]

        status_client.assert_has_calls(expected_calls)
        self.assertEqual(status_client.call_count, len(expected_calls))

    async def test_resources_list_errors(self):
        test_string = "meow"
        self.sub_client.subscriptions.list = Mock(return_value=async_generator(sub1, sub2))
        self.resource_client_mapping = {
            sub_id1: {SUPPORTED_REGION_1: {"res1": included_metadata, "res2": included_metadata}},
            sub_id2: {SUPPORTED_REGION_2: {"res3": included_metadata}},
        }

        def get_resources_per_region(*args, **kwargs):
            raise HttpResponseError(test_string)

        self.resource_mock_client.get_resources_per_region = get_resources_per_region
        status_client = AsyncMockClient()
        self.datadog_client.submit_status_update = status_client

        uuid = str(uuid4())

        await self.run_resources_task({}, is_initial_run=True, execution_id=uuid)

        expected_calls = [
            call("resources_task.task_start", StatusCode.OK, "Resources task started", uuid, "unknown", "unknown"),
            call(
                "resources_task.resources_list",
                StatusCode.AZURE_RESPONSE_ERROR,
                f"Failed to list resources for subscription {sub_id1}. Reason: {test_string}",
                uuid,
                "unknown",
                "unknown",
            ),
            call(
                "resources_task.resources_list",
                StatusCode.AZURE_RESPONSE_ERROR,
                f"Failed to list resources for subscription {sub_id2}. Reason: {test_string}",
                uuid,
                "unknown",
                "unknown",
            ),
            call("resources_task.task_complete", StatusCode.OK, "Resources task completed", uuid, "unknown", "unknown"),
        ]

        status_client.assert_has_calls(expected_calls)
        self.assertEqual(status_client.call_count, len(expected_calls))


class TestGlobalPlacement(TestCase):
    def test_placement_merges_without_mutating_discovery(self):
        regional = ResourceMetadata(include=True)
        excluded = ResourceMetadata(include=False)
        discovered: RegionToResourcesDict = {
            "eastus": {"r": regional, "duplicate": regional},
            "global": {"g": excluded, "duplicate": excluded},
            "westus": {"w": regional},
        }
        before = deepcopy(discovered)
        placed = place_global_resources(discovered, "EastUS")
        self.assertEqual(
            placed, {"eastus": {"r": regional, "g": excluded, "duplicate": regional}, "westus": {"w": regional}}
        )
        self.assertEqual(discovered, before)
        for region in placed:
            self.assertIsNot(placed[region], discovered[region])

    def test_new_installed_region_does_not_need_discovery_allowlist_membership(self):
        self.assertEqual(
            place_global_resources({"global": {"g": included_metadata}}, "InstalledFutureRegion"),
            {"installedfutureregion": {"g": included_metadata}},
        )

    def test_empty_globals_do_not_validate_or_create_destination(self):
        for discovered in (
            {},
            {"global": {}},
            {"eastus": {"r": included_metadata}},
            {"global": {}, "eastus": {"r": included_metadata}},
        ):
            for destination in ("", "GLOBAL", "eastus"):
                with self.subTest(discovered=discovered, destination=destination):
                    self.assertEqual(
                        place_global_resources(discovered, destination),
                        {k: v for k, v in discovered.items() if k != "global"},
                    )

    def test_nonempty_globals_require_physical_target(self):
        for destination in ("", "global", "Global", "GLOBAL"):
            with (
                self.subTest(destination=destination),
                self.assertRaisesRegex(ValueError, "Invalid control-plane region"),
            ):
                place_global_resources({"global": {"g": included_metadata}}, destination)
