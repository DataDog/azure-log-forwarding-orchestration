// Unless explicitly stated otherwise all files in this repository are licensed under the Apache-2 License.

// This product includes software developed at Datadog (https://www.datadoghq.com/) Copyright 2025 Datadog, Inc.

package logs

import (
	// stdlib
	"context"
	"math"
	"strings"

	// 3p
	log "github.com/sirupsen/logrus"

	// datadog
	"github.com/DataDog/datadog-api-client-go/v2/api/datadogV2"

	// project
	"github.com/DataDog/azure-log-forwarding-orchestration/forwarder/internal/pointer"
	customtime "github.com/DataDog/azure-log-forwarding-orchestration/forwarder/internal/time"
)

const (
	azureService = "azure"

	// maxBufferSize is the maximum buffer to use for scanning logs.
	// Logs greater than this buffer will be dropped by bufio.Scanner.
	// The buffer is defaulted to the maximum value of an integer.
	maxBufferSize = math.MaxInt32

	// initialBufferSize is the initial buffer size to use for scanning logs.
	initialBufferSize = 1024 * 1024 * 5

	// newlineBytes is the number of bytes in a newline character in utf-8.
	newlineBytes = 1

	functionAppContainer = "insights-logs-functionapplogs"
	functionAppSource    = "azure.web"
)

// Client is a client for submitting logs to Datadog.
// It buffers logs and sends them in batches to the Datadog API.
// Client is not thread safe.
type Client struct {
	logsSubmitter DatadogLogsSubmitter
	logsBuffer    []datadogV2.HTTPLogItem
	currentSize   int64
	FailedLogs    []datadogV2.HTTPLogItem
}

// NewClient creates a new Client.
func NewClient(logsApi DatadogLogsSubmitter) *Client {
	return &Client{
		logsSubmitter: logsApi,
	}
}

// AddLog adds a log to the buffer for future submission.
func (c *Client) AddLog(ctx context.Context, now customtime.Now, logger *log.Entry, log *Log, controlPlaneId string) (err error) {
	if strings.Contains(strings.ToLower(log.ResourceId), "lfostorage"+strings.ToLower(controlPlaneId)) {
		// ignore logs originating from lfo's control plane storage account
		// this is a temporary workaround, TODO: https://datadoghq.atlassian.net/browse/AZINTS-4446
		return nil
	}

	if !log.Validate(now, logger) {
		return nil
	}
	if c.shouldFlush(log) {
		err = c.Flush(ctx)
	}
	newLog := newHTTPLogItem(log)
	c.logsBuffer = append(c.logsBuffer, newLog)
	c.currentSize += log.ScrubbedLength()

	if err != nil {
		return err
	}
	return nil
}

// AddRawLog adds a datadog log to the buffer for future submission.
func (c *Client) AddRawLog(ctx context.Context, now customtime.Now, logger *log.Entry, log datadogV2.HTTPLogItem) error {
	rawBytes, err := log.MarshalJSON()
	if err != nil {
		logger.WithError(err).Warning("Failed to marshal log")
		return err
	}
	logBytes := int64(len(rawBytes))
	if c.shouldFlushBytes(logBytes) {
		err = c.Flush(ctx)
	}

	// Buffer the log even if the flush failed. Flush only moves the logs that
	// were already buffered to FailedLogs, so returning early would lose this one.
	c.logsBuffer = append(c.logsBuffer, log)
	c.currentSize += logBytes
	return err
}

// Flush sends all buffered logs to the Datadog API.
func (c *Client) Flush(ctx context.Context) (err error) {
	if len(c.logsBuffer) > 0 {
		option := datadogV2.SubmitLogOptionalParameters{
			ContentEncoding: pointer.Get(datadogV2.CONTENTENCODING_GZIP),
		}
		_, _, err = c.logsSubmitter.SubmitLog(ctx, c.logsBuffer, option)

		if err != nil {
			c.FailedLogs = append(c.FailedLogs, c.logsBuffer...)
		}

		c.logsBuffer = c.logsBuffer[:0]
		c.currentSize = 0
	}

	return err
}

// shouldFlush checks if adding the current log to the buffer would result in an invalid payload.
func (c *Client) shouldFlush(log *Log) bool {
	return c.shouldFlushBytes(log.ScrubbedLength())
}

// shouldFlushBytes checks if adding a log with a given size to the buffer would result in an invalid payload.
func (c *Client) shouldFlushBytes(bytes int64) bool {
	return len(c.logsBuffer)+1 >= MaxPayloadAmount || c.currentSize+bytes >= MaxPayloadSize
}
