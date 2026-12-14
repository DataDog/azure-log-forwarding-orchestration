# Unless explicitly stated otherwise all files in this repository are licensed under the Apache-2 License.

# This product includes software developed at Datadog (https://www.datadoghq.com/) Copyright 2026 Datadog, Inc.

# stdlib
from unittest import TestCase

# 3p
from datadog_api_client import ApiClient, Configuration
from datadog_api_client.v2.api.logs_api import LogsApi

SITES = [
    "datadoghq.com",
    "us3.datadoghq.com",
    "us5.datadoghq.com",
    "ap1.datadoghq.com",
    "ap2.datadoghq.com",
    "uk1.datadoghq.com",
    "datadoghq.eu",
    "ddog-gov.com",
]


def configuration_for_site(site: str) -> Configuration:
    # Configuration() overwrites server_variables["site"] with DD_SITE from the environment,
    # so set the site afterwards to keep the test independent of the CI environment.
    configuration = Configuration()
    configuration.server_variables["site"] = site
    return configuration


class TestDatadogSiteSupport(TestCase):
    """The Datadog client accepts every site the control plane can be deployed against.

    The client reads DD_SITE into the "site" server variable and rejects any value outside its
    generated enum, which stops the control plane from submitting telemetry logs and events.
    """

    def test_default_servers_accept_site(self):
        for site in SITES:
            with self.subTest(site=site):
                configuration = configuration_for_site(site)

                self.assertIn(site, configuration.host)

    def test_submit_log_servers_accept_site(self):
        for site in SITES:
            with self.subTest(site=site):
                configuration = configuration_for_site(site)
                logs_api = LogsApi(ApiClient(configuration))
                servers = logs_api._submit_log_endpoint.settings["servers"]

                host = configuration.get_host_from_settings(
                    configuration.server_index, variables=configuration.server_variables, servers=servers
                )

                self.assertIn(site, host)
