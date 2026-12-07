// Unless explicitly stated otherwise all files in this repository are licensed under the Apache-2 License.
// This product includes software developed at Datadog (https://www.datadoghq.com/) Copyright 2026 Datadog, Inc.

package main

import (
	"context"
	"fmt"
	"io"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.uber.org/mock/gomock"

	"github.com/DataDog/azure-log-forwarding-orchestration/forwarder/internal/logs"
	"github.com/DataDog/azure-log-forwarding-orchestration/forwarder/internal/storage"
)

// A blob with many lines that are not valid JSON must be processed in a single run. Previously the run ended at
// the first such line, so a blob with more bad lines than runs fell further behind with every run.
func TestParseLogsWithUnparseableLines(t *testing.T) {
	t.Parallel()

	const (
		totalLines = 6587
		badLines   = 96
		agwId      = "/subscriptions/0B62A232-B8DB-4380-9DA6-640F7272ED6D/resourceGroups/RG/providers/Microsoft.Network/applicationGateways/AGW1"
	)

	// GIVEN
	var builder strings.Builder
	badEvery := totalLines / badLines
	var wantBad int
	for i := range totalLines {
		if i%badEvery == badEvery-1 && wantBad < badLines {
			wantBad++
			// unquoted base64 properties
			fmt.Fprintf(&builder, `{"time":"2026-12-02T15:%02d:%02dZ","resourceId":"%s","category":"ApplicationGatewayAccessLog","properties":eyJodHRwU3RhdHVzIjo1MDB9}`+"\n", i/60%60, i%60, agwId)
			continue
		}
		fmt.Fprintf(&builder, `{"time":"2026-12-02T15:%02d:%02dZ","resourceId":"%s","category":"ApplicationGatewayAccessLog","properties":{"httpStatus":200}}`+"\n", i/60%60, i%60, agwId)
	}
	data := builder.String()
	require.Equal(t, badLines, wantBad)

	blob := storage.Blob{
		Name:         "resourceId=/SUBSCRIPTIONS/0B62A232-B8DB-4380-9DA6-640F7272ED6D/RESOURCEGROUPS/RG/PROVIDERS/MICROSOFT.NETWORK/APPLICATIONGATEWAYS/AGW1/y=2026/m=12/d=02/h=15/m=00/PT1H.json",
		Container:    storage.Container{Name: "insights-logs-applicationgatewayaccesslog"},
		LastModified: time.Date(2026, 12, 2, 15, 59, 0, 0, time.UTC),
	}
	ctrl := gomock.NewController(t)
	logsCh := make(chan *logs.Log, totalLines)

	// WHEN
	processedBytes, processedLogs, err := parseLogs(context.Background(), io.NopCloser(strings.NewReader(data)), blob, newMockPiiScrubber(ctrl), logsCh)
	close(logsCh)

	// THEN
	require.NoError(t, err)
	assert.Equal(t, int64(totalLines), processedLogs)
	assert.Equal(t, int64(len(data)), processedBytes, "cursor should reach the end of the blob in one run")
	var forwarded int
	for range logsCh {
		forwarded++
	}
	assert.Equal(t, totalLines, forwarded)
}
