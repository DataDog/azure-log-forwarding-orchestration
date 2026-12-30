// Unless explicitly stated otherwise all files in this repository are licensed under the Apache-2 License.

// This product includes software developed at Datadog (https://www.datadoghq.com/) Copyright 2025 Datadog, Inc.

package logs_test

import (
	// stdlib
	"context"
	"io"
	"net/http"
	"testing"
	"time"

	// 3p
	log "github.com/sirupsen/logrus"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.uber.org/mock/gomock"

	// datadog
	"github.com/DataDog/datadog-api-client-go/v2/api/datadog"
	"github.com/DataDog/datadog-api-client-go/v2/api/datadogV2"

	// project
	"github.com/DataDog/azure-log-forwarding-orchestration/forwarder/internal/logs"
	logmocks "github.com/DataDog/azure-log-forwarding-orchestration/forwarder/internal/logs/mocks"
)

func TestHook(t *testing.T) {
	t.Parallel()

	t.Run("logging sends a log to DD", func(t *testing.T) {
		// GIVEN
		ctrl := gomock.NewController(t)
		var submittedLogs []datadogV2.HTTPLogItem
		mockDDClient := logmocks.NewMockDatadogLogsSubmitter(ctrl)
		mockDDClient.EXPECT().SubmitLog(gomock.Any(), gomock.Any(), gomock.Any()).MaxTimes(2).DoAndReturn(func(ctx context.Context, body []datadogV2.HTTPLogItem, o ...datadogV2.SubmitLogOptionalParameters) (any, *http.Response, error) {
			submittedLogs = append(submittedLogs, body...)
			return nil, nil, nil
		})
		client := logs.NewClient(mockDDClient)

		nullLog := log.New()
		nullLog.SetOutput(io.Discard)

		nullLogger := log.NewEntry(nullLog)

		hookLog := log.New()
		hookLog.SetOutput(io.Discard)

		hookLog.AddHook(logs.NewHook(context.Background(), client, nullLogger))
		logger := log.NewEntry(hookLog)

		// WHEN
		logger.Info("test log")
		err := client.Flush(context.Background())
		require.NoError(t, err)

		// THEN
		assert.Equal(t, 1, len(submittedLogs))
	})

	t.Run("telemetry logs flush with the context carrying the API key", func(t *testing.T) {
		// GIVEN
		ctrl := gomock.NewController(t)
		var submitCtx context.Context
		mockDDClient := logmocks.NewMockDatadogLogsSubmitter(ctrl)
		mockDDClient.EXPECT().SubmitLog(gomock.Any(), gomock.Any(), gomock.Any()).MaxTimes(2).DoAndReturn(func(ctx context.Context, body []datadogV2.HTTPLogItem, o ...datadogV2.SubmitLogOptionalParameters) (any, *http.Response, error) {
			submitCtx = ctx
			return nil, nil, nil
		})
		client := logs.NewClient(mockDDClient)

		nullLog := log.New()
		nullLog.SetOutput(io.Discard)
		nullLogger := log.NewEntry(nullLog)

		// a context configured like the forwarder's main: API key and site set
		ctx := context.WithValue(
			context.Background(),
			datadog.ContextAPIKeys,
			map[string]datadog.APIKey{
				"apiKeyAuth": {Key: "test-api-key"},
			},
		)

		// fill the buffer so the log emitted through the hook triggers a flush
		emptyLog := datadogV2.HTTPLogItem{Message: "buffer fill"}
		for range logs.MaxPayloadAmount - 1 {
			require.NoError(t, client.AddRawLog(ctx, time.Now, nullLogger, emptyLog))
		}

		hookLog := log.New()
		hookLog.SetOutput(io.Discard)

		hookLog.AddHook(logs.NewHook(ctx, client, nullLogger))
		logger := log.NewEntry(hookLog)

		// WHEN
		logger.Info("test log")

		// THEN
		// the flush inside Fire must use the forwarder context carrying the API key
		require.NotNil(t, submitCtx)
		apiKeys, ok := submitCtx.Value(datadog.ContextAPIKeys).(map[string]datadog.APIKey)
		require.True(t, ok, "submitted context has no API keys")
		assert.Equal(t, "test-api-key", apiKeys["apiKeyAuth"].Key)
	})
}
