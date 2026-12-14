// Unless explicitly stated otherwise all files in this repository are licensed under the Apache-2 License.
// This product includes software developed at Datadog (https://www.datadoghq.com/) Copyright 2026 Datadog, Inc.

package main

import (
	// stdlib
	"context"
	"testing"

	// 3p
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	// datadog
	"github.com/DataDog/datadog-api-client-go/v2/api/datadog"
)

// TestDatadogSiteSupport verifies the Datadog client accepts every site the forwarder can be deployed against.
// main() passes DD_SITE to the client as the "site" server variable, and the client rejects any value
// outside its generated enum, which stops the forwarder from sending logs.
func TestDatadogSiteSupport(t *testing.T) {
	sites := []string{
		"datadoghq.com",
		"us3.datadoghq.com",
		"us5.datadoghq.com",
		"ap1.datadoghq.com",
		"ap2.datadoghq.com",
		"uk1.datadoghq.com",
		"datadoghq.eu",
		"ddog-gov.com",
	}

	for _, site := range sites {
		t.Run(site, func(t *testing.T) {
			ctx := context.WithValue(
				context.Background(),
				datadog.ContextServerVariables,
				map[string]string{"site": site},
			)

			url, err := datadog.NewConfiguration().ServerURLWithContext(ctx, "v2.LogsApi.SubmitLog")

			require.NoError(t, err)
			assert.Contains(t, url, site)
		})
	}
}
