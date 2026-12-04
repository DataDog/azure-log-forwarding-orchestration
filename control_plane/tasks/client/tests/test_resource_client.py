# Unless explicitly stated otherwise all files in this repository are licensed under the Apache-2 License.

# This product includes software developed at Datadog (https://www.datadoghq.com/) Copyright 2025 Datadog, Inc.

# stdlib
from unittest import IsolatedAsyncioTestCase, TestCase
from unittest.mock import AsyncMock, Mock, patch

# 3p
from azure.core.exceptions import ResourceNotFoundError

# project
from cache.resources_cache import RegionToResourcesDict, ResourceMetadata, ResourceProviderConfigs
from tasks.client.resource_client import (
    RESOURCE_QUERY_FILTER,
    ExclusionReason,
    ResourceClient,
    should_ignore_resource,
)
from tasks.client.tests.fixtures import (
    CONTAINER_APPS_UNSUPPORTED_REGION,
    SUPPORTED_REGION_1,
    SUPPORTED_REGION_2,
    UNSUPPORTED_REGION,
    control_plane_storage_account,
    eventhub_resource,
    excluded_metadata,
    included_metadata,
    keyvault_resource,
    network1,
    network2,
    sub_id1,
)
from tasks.constants import FETCHED_RESOURCE_TYPES
from tasks.tests.common import AsyncMockClient, async_generator, mock


class TestResourceClientHelpers(TestCase):
    def test_resource_query_filter(self):
        for rt in FETCHED_RESOURCE_TYPES:
            self.assertTrue(f"resourceType eq '{rt}'" in RESOURCE_QUERY_FILTER)

        self.assertEqual(
            RESOURCE_QUERY_FILTER.count("or resourceType"),
            len(FETCHED_RESOURCE_TYPES) - 1,
        )

    def test_should_ignore_resource_by_region(self):
        resource_type = "Microsoft.Network/loadBalancers"
        resource_name = "lb1"
        # valid regions
        self.assertFalse(should_ignore_resource(SUPPORTED_REGION_1, resource_type, resource_name))
        self.assertFalse(should_ignore_resource(SUPPORTED_REGION_2, resource_type, resource_name))
        self.assertFalse(should_ignore_resource(CONTAINER_APPS_UNSUPPORTED_REGION, resource_type, resource_name))

        # invalid regions
        self.assertTrue(should_ignore_resource(UNSUPPORTED_REGION, resource_type, resource_name))
        self.assertTrue(should_ignore_resource("nonsense region that doesn't exist", resource_type, resource_name))
        for location in ("global", "Global", "GLOBAL"):
            self.assertFalse(should_ignore_resource(location, resource_type, resource_name))

    def test_should_ignore_resource_by_type(self):
        # valid types
        self.assertFalse(should_ignore_resource(SUPPORTED_REGION_1, "Microsoft.Network/loadBalancers", "lb1"))
        self.assertFalse(should_ignore_resource(SUPPORTED_REGION_1, "Microsoft.Network/applicationGateways", "ag1"))

        # invalid types
        self.assertTrue(should_ignore_resource(SUPPORTED_REGION_1, "Microsoft.Compute/virtualMachines", "vm1"))
        self.assertTrue(should_ignore_resource(SUPPORTED_REGION_1, "Microsoft.Compute/Snapshots", "snap1"))
        self.assertTrue(
            should_ignore_resource(SUPPORTED_REGION_1, "Microsoft.AlertsManagement/PrometheusRuleGroups", "prg1")
        )

    def test_should_ignore_resource_by_name(self):
        # normal resources
        self.assertFalse(should_ignore_resource(SUPPORTED_REGION_1, "Microsoft.Network/loadBalancers", "lb1"))
        self.assertFalse(should_ignore_resource(SUPPORTED_REGION_1, "Microsoft.Network/loadBalancers", "lb2"))

        # TODO (AZINTS-2763): ensure storage accounts are ignored
        # control plane resources

        self.assertTrue(
            should_ignore_resource(SUPPORTED_REGION_1, "Microsoft.App/managedEnvironments", "dd-log-forwarder-env-")
        )
        self.assertTrue(should_ignore_resource(SUPPORTED_REGION_1, "Microsoft.Web/sites", "scaling-task-"))
        self.assertTrue(should_ignore_resource(SUPPORTED_REGION_1, "Microsoft.Web/sites", "resources-task-"))
        self.assertTrue(should_ignore_resource(SUPPORTED_REGION_1, "Microsoft.Web/sites", "diagnostic-settings-task-"))
        self.assertTrue(should_ignore_resource(SUPPORTED_REGION_1, "Microsoft.App/jobs", "scaling-task-"))
        self.assertTrue(should_ignore_resource(SUPPORTED_REGION_1, "Microsoft.App/jobs", "resources-task-"))
        self.assertTrue(should_ignore_resource(SUPPORTED_REGION_1, "Microsoft.App/jobs", "diag-settings-task-"))


class TestResourceClient(IsolatedAsyncioTestCase):
    MOCKED_CLIENTS = {
        "ResourceManagementClient",
        "RedisEnterpriseManagementClient",
        "CdnManagementClient",
        "HealthcareApisManagementClient",
        "AzureMediaServices",
        "NetworkManagementClient",
        "NetAppManagementClient",
        "NotificationHubsManagementClient",
        "PowerBIEmbeddedManagementClient",
        "SqlManagementClient",
        "SynapseManagementClient",
        "WebSiteManagementClient",
    }

    def setUp(self) -> None:
        super().setUp()
        self.log = mock()
        self.cred = mock()
        self.mock_clients = {}
        for client in self.MOCKED_CLIENTS:
            c = AsyncMockClient()
            p = patch(f"tasks.client.resource_client.{client}", return_value=c)
            p.start()
            self.addCleanup(p.stop)
            self.mock_clients[client] = c

    async def test_clients_mocked_properly(self):
        resource_client = ResourceClient(self.log, self.cred, [], sub_id1)
        for client, _ in resource_client._get_sub_resources_map.values():
            if client is None:
                continue
            self.assertIsInstance(client, AsyncMock)  # everything should be mocked

        async with resource_client as client:
            for client in self.MOCKED_CLIENTS:
                self.mock_clients[client].__aenter__.assert_awaited_once()

        for client in self.MOCKED_CLIENTS:
            self.mock_clients[client].__aexit__.assert_awaited_once()

    async def test_global_resources_keep_source_grouping(self):
        for location in ("global", "Global", "GLOBAL"):
            with self.subTest(location=location):
                self.mock_clients["ResourceManagementClient"].resources.list = mock(
                    return_value=async_generator(
                        mock(
                            id="/frontdoor", name="fd", location=location, type="Microsoft.Network/frontDoors", tags={}
                        ),
                        mock(
                            id="/trafficmanager",
                            name="tm",
                            location=location,
                            type="Microsoft.Network/trafficManagerProfiles",
                            tags={},
                        ),
                    )
                )
                async with ResourceClient(self.log, self.cred, [], sub_id1) as client:
                    resources = await client.get_resources_per_region()
                self.assertEqual(
                    resources, {"global": {"/frontdoor": included_metadata, "/trafficmanager": included_metadata}}
                )

    async def test_global_nested_sources_inherit_filters_and_survive_child_failure(self):
        parent = mock(
            id="/subscriptions/s/resourceGroups/rg/providers/Microsoft.Cdn/profiles/cdn",
            name="cdn",
            resource_group="rg",
            location="Global",
            type="Microsoft.Cdn/profiles",
            tags={"logs": "yes"},
        )
        for tags, providers, included in (
            ([], ResourceProviderConfigs({}, True), True),
            (["logs:no"], ResourceProviderConfigs({}, True), False),
            ([], ResourceProviderConfigs({"microsoft.cdn": False}, True), False),
        ):
            with self.subTest(tags=tags, providers=providers):
                self.mock_clients["ResourceManagementClient"].resources.list = mock(
                    return_value=async_generator(parent)
                )
                self.mock_clients["CdnManagementClient"].endpoints.list_by_profile = mock(
                    return_value=async_generator(mock(id=parent.id + "/endpoints/child"))
                )
                async with ResourceClient(
                    self.log, self.cred, tags, sub_id1, resource_provider_configs=providers
                ) as client:
                    resources = await client.get_resources_per_region()
                metadata = ResourceMetadata(include=included)
                self.assertEqual(
                    resources,
                    {"global": {parent.id.lower(): metadata, (parent.id + "/endpoints/child").lower(): metadata}},
                )
        self.mock_clients["ResourceManagementClient"].resources.list = mock(return_value=async_generator(parent))
        self.mock_clients["CdnManagementClient"].endpoints.list_by_profile = mock(
            return_value=async_generator(ResourceNotFoundError("nested listing failed"))
        )
        async with ResourceClient(self.log, self.cred, [], sub_id1) as client:
            self.assertEqual(
                await client.get_resources_per_region(), {"global": {parent.id.lower(): included_metadata}}
            )

    async def test_unsupported_resource_types_ignored(self):
        self.mock_clients["ResourceManagementClient"].resources.list = mock(
            return_value=async_generator(
                mock(id="res1", location=SUPPORTED_REGION_1, type="Microsoft.Compute/Snapshots", tags={}),
                network2,
                mock(
                    id="res3",
                    location=SUPPORTED_REGION_2,
                    type="Microsoft.AlertsManagement/PrometheusRuleGroups",
                    tags={},
                ),
            )
        )
        async with ResourceClient(self.log, self.cred, [], sub_id1) as client:
            resources = await client.get_resources_per_region()

        self.assertEqual(resources, {SUPPORTED_REGION_1: {network2.id: included_metadata}})

    async def test_lfo_resource_is_ignored(self):
        self.mock_clients["ResourceManagementClient"].resources.list = mock(
            return_value=async_generator(
                mock(
                    id="/subscriptions/whatever/whatever/dd-lfo-control-12983471",
                    name="scaling-task-12983471",
                    location=SUPPORTED_REGION_1,
                    type="Microsoft.Web/sites",
                    tags={},
                ),
                network1,
            )
        )

        async with ResourceClient(self.log, self.cred, [], sub_id1) as client:
            resources = await client.get_resources_per_region()
        self.assertEqual(resources, {SUPPORTED_REGION_1: {network1.id: included_metadata}})

    async def test_storage_account_sub_resources_collected(self):
        self.mock_clients["ResourceManagementClient"].resources.list = mock(
            return_value=async_generator(
                mock(
                    id="/subscriptions/WHATEVER/whatever/some-storage-account",
                    name="some-storage-account",
                    location=SUPPORTED_REGION_1,
                    type="MICROSOFT.STORAGE/STORAGEACCOUNTS",
                    tags={},
                ),
                network1,
            )
        )

        async with ResourceClient(self.log, self.cred, [], sub_id1) as client:
            resources = await client.get_resources_per_region()

        self.assertEqual(
            resources,
            {
                SUPPORTED_REGION_1: {
                    "/subscriptions/whatever/whatever/some-storage-account/fileservices/default": ResourceMetadata(
                        include=True,
                    ),
                    "/subscriptions/whatever/whatever/some-storage-account/queueservices/default": ResourceMetadata(
                        include=True,
                    ),
                    "/subscriptions/whatever/whatever/some-storage-account/blobservices/default": ResourceMetadata(
                        include=True,
                    ),
                    "/subscriptions/whatever/whatever/some-storage-account/tableservices/default": ResourceMetadata(
                        include=True,
                    ),
                    "res1": included_metadata,
                }
            },
        )

    async def test_resource_tags_normalized(self):
        inclusive_tags = ["datadog:true"]
        network1.tags = {" DATADOG ": "tRuE    "}
        self.mock_clients["ResourceManagementClient"].resources.list = mock(
            return_value=async_generator(
                network1,
            )
        )

        async with ResourceClient(self.log, self.cred, inclusive_tags, sub_id1) as client:
            resources = await client.get_resources_per_region()

        self.assertEqual(
            resources,
            {SUPPORTED_REGION_1: {network1.id: included_metadata}},
        )

    async def test_resource_filtered_out_by_excluding_tags(self):
        excluding_tags = ["!datadog:true"]
        self.mock_clients["ResourceManagementClient"].resources.list = mock(
            return_value=async_generator(
                network1,
            )
        )

        async with ResourceClient(self.log, self.cred, excluding_tags, sub_id1) as client:
            resources = await client.get_resources_per_region()

        self.assertEqual(
            resources,
            {SUPPORTED_REGION_1: {network1.id: ResourceMetadata(include=False)}},
        )

    async def test_resource_filtered_out_by_inclusive_tags(self):
        inclusive_tags = ["hello:world"]
        self.mock_clients["ResourceManagementClient"].resources.list = mock(
            return_value=async_generator(
                network1,
            )
        )

        async with ResourceClient(self.log, self.cred, inclusive_tags, sub_id1) as client:
            resources = await client.get_resources_per_region()

        self.assertEqual(
            resources,
            {SUPPORTED_REGION_1: {network1.id: ResourceMetadata(include=False)}},
        )

    async def test_resource_included_by_inclusive_tags(self):
        inclusive_tags = ["datadog:true"]
        self.mock_clients["ResourceManagementClient"].resources.list = mock(
            return_value=async_generator(
                network1,
            )
        )

        async with ResourceClient(self.log, self.cred, inclusive_tags, sub_id1) as client:
            resources = await client.get_resources_per_region()

        self.assertEqual(
            resources,
            {SUPPORTED_REGION_1: {network1.id: included_metadata}},
        )

    async def get_resources_with_provider_configs(
        self,
        *,
        resource_provider_configs: ResourceProviderConfigs,
        tag_filters: list[str],
        resources: tuple[Mock, ...],
    ) -> RegionToResourcesDict:
        self.mock_clients["ResourceManagementClient"].resources.list = mock(return_value=async_generator(*resources))
        async with ResourceClient(
            self.log, self.cred, tag_filters, sub_id1, resource_provider_configs=resource_provider_configs
        ) as client:
            return await client.get_resources_per_region()

    async def test_resource_provider_unlisted_uses_enabled_default(self):
        # GIVEN network resources, an override only for microsoft.web, and logs enabled by default
        resources = (network1, network2)
        resource_provider_configs = ResourceProviderConfigs(
            overrides={"microsoft.web": False}, logs_enabled_default=True
        )
        tag_filters: list[str] = []

        # WHEN
        resources_per_region = await self.get_resources_with_provider_configs(
            resource_provider_configs=resource_provider_configs,
            tag_filters=tag_filters,
            resources=resources,
        )

        # THEN
        expected_resources_per_region: RegionToResourcesDict = {
            SUPPORTED_REGION_1: {network1.id: included_metadata, network2.id: included_metadata}
        }
        self.assertEqual(resources_per_region, expected_resources_per_region)

    async def test_resource_provider_unlisted_uses_disabled_default(self):
        # GIVEN network resources, an override only for microsoft.web, and logs disabled by default
        resources = (network1, network2)
        resource_provider_configs = ResourceProviderConfigs(
            overrides={"microsoft.web": True}, logs_enabled_default=False
        )
        tag_filters: list[str] = []

        # WHEN
        resources_per_region = await self.get_resources_with_provider_configs(
            resource_provider_configs=resource_provider_configs,
            tag_filters=tag_filters,
            resources=resources,
        )

        # THEN
        expected_resources_per_region: RegionToResourcesDict = {
            SUPPORTED_REGION_1: {network1.id: excluded_metadata, network2.id: excluded_metadata}
        }
        self.assertEqual(resources_per_region, expected_resources_per_region)

    async def test_resource_provider_config_overrides_disabled_default(self):
        # GIVEN network resources with microsoft.network enabled and logs disabled by default
        resources = (network1, network2)
        resource_provider_configs = ResourceProviderConfigs(
            overrides={"microsoft.network": True}, logs_enabled_default=False
        )
        tag_filters: list[str] = []

        # WHEN
        resources_per_region = await self.get_resources_with_provider_configs(
            resource_provider_configs=resource_provider_configs,
            tag_filters=tag_filters,
            resources=resources,
        )

        # THEN
        expected_resources_per_region: RegionToResourcesDict = {
            SUPPORTED_REGION_1: {network1.id: included_metadata, network2.id: included_metadata}
        }
        self.assertEqual(resources_per_region, expected_resources_per_region)

    async def test_resource_provider_config_overrides_enabled_default(self):
        # GIVEN network resources with microsoft.network disabled and logs enabled by default
        resources = (network1, network2)
        resource_provider_configs = ResourceProviderConfigs(
            overrides={"microsoft.network": False}, logs_enabled_default=True
        )
        tag_filters: list[str] = []

        # WHEN
        resources_per_region = await self.get_resources_with_provider_configs(
            resource_provider_configs=resource_provider_configs,
            tag_filters=tag_filters,
            resources=resources,
        )

        # THEN
        expected_resources_per_region: RegionToResourcesDict = {
            SUPPORTED_REGION_1: {network1.id: excluded_metadata, network2.id: excluded_metadata}
        }
        self.assertEqual(resources_per_region, expected_resources_per_region)

    async def test_resource_provider_filter_takes_precedence_over_tag_filters(self):
        # GIVEN microsoft.network disabled and a tag filter that network1 matches
        resources = (network1, network2)
        resource_provider_configs = ResourceProviderConfigs(
            overrides={"microsoft.network": False}, logs_enabled_default=True
        )
        tag_filters: list[str] = ["datadog:true"]

        # WHEN
        resources_per_region = await self.get_resources_with_provider_configs(
            resource_provider_configs=resource_provider_configs,
            tag_filters=tag_filters,
            resources=resources,
        )

        # THEN
        expected_resources_per_region: RegionToResourcesDict = {
            SUPPORTED_REGION_1: {network1.id: excluded_metadata, network2.id: excluded_metadata}
        }
        self.assertEqual(resources_per_region, expected_resources_per_region)

    async def test_tag_filters_apply_to_enabled_resource_provider(self):
        # GIVEN microsoft.network enabled and a tag filter that only network1 matches
        resources = (network1, network2)
        resource_provider_configs = ResourceProviderConfigs(
            overrides={"microsoft.network": True}, logs_enabled_default=False
        )
        tag_filters: list[str] = ["datadog:true"]

        # WHEN
        resources_per_region = await self.get_resources_with_provider_configs(
            resource_provider_configs=resource_provider_configs,
            tag_filters=tag_filters,
            resources=resources,
        )

        # THEN
        expected_resources_per_region: RegionToResourcesDict = {
            SUPPORTED_REGION_1: {network1.id: included_metadata, network2.id: excluded_metadata}
        }
        self.assertEqual(resources_per_region, expected_resources_per_region)

    async def test_mixed_resource_providers_with_enabled_default(self):
        # GIVEN eventhub enabled, keyvault disabled, and network1's microsoft.network left to the enabled default
        resources = (eventhub_resource, keyvault_resource, network1)
        resource_provider_configs = ResourceProviderConfigs(
            overrides={"microsoft.eventhub": True, "microsoft.keyvault": False},
            logs_enabled_default=True,
        )
        tag_filters: list[str] = []

        # WHEN
        resources_per_region = await self.get_resources_with_provider_configs(
            resource_provider_configs=resource_provider_configs,
            tag_filters=tag_filters,
            resources=resources,
        )

        # THEN
        expected_resources_per_region: RegionToResourcesDict = {
            SUPPORTED_REGION_1: {
                eventhub_resource.id: included_metadata,
                keyvault_resource.id: excluded_metadata,
                network1.id: included_metadata,
            }
        }
        self.assertEqual(resources_per_region, expected_resources_per_region)

    async def test_mixed_resource_providers_with_disabled_default(self):
        # GIVEN eventhub enabled, keyvault disabled, and network1's microsoft.network left to the disabled default
        resources = (eventhub_resource, keyvault_resource, network1)
        resource_provider_configs = ResourceProviderConfigs(
            overrides={"microsoft.eventhub": True, "microsoft.keyvault": False},
            logs_enabled_default=False,
        )
        tag_filters: list[str] = []

        # WHEN
        resources_per_region = await self.get_resources_with_provider_configs(
            resource_provider_configs=resource_provider_configs,
            tag_filters=tag_filters,
            resources=resources,
        )

        # THEN
        expected_resources_per_region: RegionToResourcesDict = {
            SUPPORTED_REGION_1: {
                eventhub_resource.id: included_metadata,
                keyvault_resource.id: excluded_metadata,
                network1.id: excluded_metadata,
            }
        }
        self.assertEqual(resources_per_region, expected_resources_per_region)

    def test_is_resource_provider_enabled(self):
        # GIVEN microsoft.web enabled, microsoft.network disabled, and logs disabled by default
        resource_provider_configs = ResourceProviderConfigs(
            overrides={"microsoft.web": True, "microsoft.network": False}, logs_enabled_default=False
        )
        client = ResourceClient(self.log, self.cred, [], sub_id1, resource_provider_configs=resource_provider_configs)

        # WHEN
        is_web_enabled = client.is_resource_provider_enabled("Microsoft.Web/sites")
        is_network_enabled = client.is_resource_provider_enabled("MICROSOFT.NETWORK/loadBalancers")
        is_keyvault_enabled = client.is_resource_provider_enabled("Microsoft.KeyVault/vaults")

        # THEN
        self.assertTrue(is_web_enabled)
        self.assertFalse(is_network_enabled)
        self.assertFalse(is_keyvault_enabled)

    def test_exclusion_reason_attributed_to_first_matching_check(self):
        # GIVEN microsoft.storage and microsoft.network disabled, and a tag filter
        resource_provider_configs = ResourceProviderConfigs(
            overrides={"microsoft.storage": False, "microsoft.network": False}, logs_enabled_default=True
        )
        tag_filters = ["datadog:true"]
        client = ResourceClient(
            self.log, self.cred, tag_filters, sub_id1, resource_provider_configs=resource_provider_configs
        )

        # WHEN
        control_plane_storage_account_reason = client.exclusion_reason(control_plane_storage_account)
        # network2 also fails the tag filter, but its resource provider is checked first
        network2_reason = client.exclusion_reason(network2)
        keyvault_reason = client.exclusion_reason(keyvault_resource)

        # THEN
        self.assertIs(control_plane_storage_account_reason, ExclusionReason.CONTROL_PLANE_STORAGE_ACCOUNT)
        self.assertIs(network2_reason, ExclusionReason.RESOURCE_PROVIDER)
        self.assertIsNone(keyvault_reason)

    async def test_resource_included_by_key_only_tag(self):
        inclusive_tags = ["datadog"]
        self.mock_clients["ResourceManagementClient"].resources.list = mock(
            return_value=async_generator(
                mock(
                    id="res_key_only",
                    name="1",
                    location=SUPPORTED_REGION_1,
                    type="Microsoft.Network/loadBalancers",
                    tags={"datadog": ""},
                )
            )
        )

        async with ResourceClient(self.log, self.cred, inclusive_tags, sub_id1) as client:
            resources = await client.get_resources_per_region()

        self.assertEqual(
            resources,
            {SUPPORTED_REGION_1: {"res_key_only": included_metadata}},
        )

    async def test_sql_managedinstances_manageddatabases_collected(self):
        mockSqlManagedInstance = mock(
            id="/subscriptions/WHATEVER/resourceGroups/my-rg/whatever/some-sql-managed-instance",
            name="some-sql-managed-instance",
            resource_group="my-rg",
            location=SUPPORTED_REGION_1,
            type="MICROSOFT.SQL/managedinstances",
            tags={},
        )
        self.mock_clients["ResourceManagementClient"].resources.list = mock(
            return_value=async_generator(
                mockSqlManagedInstance,
                network1,
            )
        )
        self.mock_clients["SqlManagementClient"].managed_databases.list_by_instance = mock(
            return_value=async_generator(
                mock(
                    value=[
                        mock(id="/subscriptions/.../db1", name="db1", tags=None),
                        mock(id="/subscriptions/.../db2", name="db2", tags=None),
                    ]
                )
            )
        )

        async with ResourceClient(self.log, self.cred, [], sub_id1) as client:
            resources = await client.get_resources_per_region()
        self.assertEqual(
            resources,
            {
                SUPPORTED_REGION_1: {
                    mockSqlManagedInstance.id.lower(): included_metadata,
                    "/subscriptions/.../db2": included_metadata,
                    "/subscriptions/.../db1": included_metadata,
                    network1.id.lower(): included_metadata,
                }
            },
        )

    async def test_sql_servers_databases_collected(self):
        self.mock_clients["ResourceManagementClient"].resources.list = mock(
            return_value=async_generator(
                mock(
                    id="/subscriptions/WHATEVER/resourceGroups/my-rg/whatever/some-sql-server",
                    name="some-sql-server",
                    resource_group="my-rg",
                    location=SUPPORTED_REGION_1,
                    type="Microsoft.Sql/servers",
                    tags={"datadog": "true"},
                ),
                network1,
            )
        )
        self.mock_clients["SqlManagementClient"].databases.list_by_server = mock(
            return_value=async_generator(
                mock(
                    value=[
                        mock(id="/subscriptions/.../some-sql-server/databases/db1", name="db1"),
                        mock(id="/subscriptions/.../some-sql-server/databases/db2", name="db2"),
                    ]
                )
            )
        )

        async with ResourceClient(self.log, self.cred, [], sub_id1) as client:
            resources = await client.get_resources_per_region()

        self.assertEqual(
            resources,
            {
                SUPPORTED_REGION_1: {
                    "/subscriptions/.../some-sql-server/databases/db1": included_metadata,
                    "/subscriptions/.../some-sql-server/databases/db2": included_metadata,
                    network1.id.lower(): included_metadata,
                }
            },
        )

    async def test_functionapp_slots_collected(self):
        mock_function_app = mock(
            id="/subscriptions/WHATEVER/resourceGroups/my-rg/whatever/function-app",
            name="function-app",
            resource_group="my-rg",
            location=SUPPORTED_REGION_1,
            type="Microsoft.Web/sites",
            tags={"datadog": "true"},
        )
        self.mock_clients["ResourceManagementClient"].resources.list = mock(
            return_value=async_generator(mock_function_app)
        )
        self.mock_clients["WebSiteManagementClient"].web_apps.list_slots = mock(
            return_value=async_generator(
                mock(id="/subscriptions/.../function-app/slots/prod", name="prod"),
                mock(id="/subscriptions/.../function-app/slots/staging", name="staging"),
            )
        )

        async with ResourceClient(self.log, self.cred, [], sub_id1) as client:
            resources = await client.get_resources_per_region()

        self.assertEqual(
            resources,
            {
                SUPPORTED_REGION_1: {
                    mock_function_app.id.lower(): included_metadata,
                    "/subscriptions/.../function-app/slots/prod": included_metadata,
                    "/subscriptions/.../function-app/slots/staging": included_metadata,
                }
            },
        )

    async def test_control_plane_storage_account_included_with_include_false(self):
        self.mock_clients["ResourceManagementClient"].resources.list = mock(
            return_value=async_generator(
                mock(
                    id="/subscriptions/WHATEVER/whatever/lfostorage123",
                    name="lfostorage123",
                    location=SUPPORTED_REGION_1,
                    type="MICROSOFT.STORAGE/STORAGEACCOUNTS",
                    tags={},
                ),
                network1,
            )
        )

        async with ResourceClient(self.log, self.cred, [], sub_id1) as client:
            resources = await client.get_resources_per_region()

        self.assertEqual(
            resources,
            {
                SUPPORTED_REGION_1: {
                    "/subscriptions/whatever/whatever/lfostorage123/fileservices/default": ResourceMetadata(
                        include=False,
                    ),
                    "/subscriptions/whatever/whatever/lfostorage123/queueservices/default": ResourceMetadata(
                        include=False,
                    ),
                    "/subscriptions/whatever/whatever/lfostorage123/blobservices/default": ResourceMetadata(
                        include=False,
                    ),
                    "/subscriptions/whatever/whatever/lfostorage123/tableservices/default": ResourceMetadata(
                        include=False,
                    ),
                    "res1": included_metadata,
                }
            },
        )

    async def test_sub_resources_failed_doesnt_fail(self):
        expected_error = ResourceNotFoundError("meow")
        self.mock_clients["ResourceManagementClient"].resources.list = mock(
            return_value=async_generator(
                mock(
                    id="/subscriptions/WHATEVER/resourceGroups/my-rg/whatever/some-sql-server",
                    name="some-sql-server",
                    resource_group="my-rg",
                    location=SUPPORTED_REGION_1,
                    type="Microsoft.Sql/servers",
                    tags=None,
                ),
                expected_error,
            )
        )
        self.mock_clients["SqlManagementClient"].databases.list_by_server = mock(
            return_value=async_generator(
                mock(
                    value=[
                        mock(id="/subscriptions/.../some-sql-server/databases/db1", name="db1"),
                        mock(id="/subscriptions/.../some-sql-server/databases/db2", name="db2"),
                    ]
                ),
                ResourceNotFoundError(),
                mock(
                    value=[
                        mock(id="will never get this", name="nope"),
                    ]
                ),
            )
        )

        async with ResourceClient(self.log, self.cred, [], sub_id1) as client:
            resources = await client.get_resources_per_region()

        self.assertEqual(
            resources,
            {
                SUPPORTED_REGION_1: {
                    "/subscriptions/.../some-sql-server/databases/db1": included_metadata,
                    "/subscriptions/.../some-sql-server/databases/db2": included_metadata,
                }
            },
        )
