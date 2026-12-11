// Unless explicitly stated otherwise all files in this repository are licensed under the Apache-2 License.

// This product includes software developed at Datadog (https://www.datadoghq.com/) Copyright 2025 Datadog, Inc.

package main

import (
	// stdlib
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"slices"
	"strconv"
	"time"

	// 3p
	log "github.com/sirupsen/logrus"
	"golang.org/x/sync/errgroup"

	// datadog
	"github.com/DataDog/datadog-api-client-go/v2/api/datadog"
	"github.com/DataDog/datadog-api-client-go/v2/api/datadogV2"

	// project
	"github.com/DataDog/azure-log-forwarding-orchestration/forwarder/internal/cursor"
	"github.com/DataDog/azure-log-forwarding-orchestration/forwarder/internal/deadletterqueue"
	"github.com/DataDog/azure-log-forwarding-orchestration/forwarder/internal/environment"
	"github.com/DataDog/azure-log-forwarding-orchestration/forwarder/internal/logs"
	"github.com/DataDog/azure-log-forwarding-orchestration/forwarder/internal/metrics"
	"github.com/DataDog/azure-log-forwarding-orchestration/forwarder/internal/storage"
	customtime "github.com/DataDog/azure-log-forwarding-orchestration/forwarder/internal/time"
)

const (
	ForwarderMaxRuntime = 45 * time.Second
	EvpOriginHeader     = "dd-evp-origin"
	LfoValue            = "lfo"
)

// resourceBytes is a struct to hold the resource id and the number of bytes processed for that resource.
type resourceBytes struct {
	resourceId string
	bytes      int64
}

func getLogs(ctx context.Context, storageClient *storage.Client, cursors *cursor.Cursors, blob storage.Blob, piiScrubber logs.Scrubber, logsChannel chan<- *logs.Log) (err error) {
	cursorOffset := cursors.Get(blob.Container.Name, blob.Name)
	if cursorOffset == blob.ContentLength {
		// Cursor is at the end of the blob, no need to process
		return nil
	}
	if cursorOffset > blob.ContentLength {
		return fmt.Errorf("cursor is ahead of blob length for %s", blob.Name)
	}
	if (logs.FlowEventParser{}).Valid(blob) {
		// A successful flow-log pass checkpoints EOF. The current blob metadata
		// tells us whether Azure has appended anything since then, so avoid
		// downloading and decoding an unchanged completed snapshot.
		if cursorOffset == blob.ContentLength {
			return nil
		}
		return getFlowEventLogs(ctx, storageClient, cursors, blob, piiScrubber, logsChannel)
	}
	content, err := storageClient.DownloadSegment(ctx, blob, cursorOffset, blob.ContentLength)
	if err != nil {
		return fmt.Errorf("download range for %s: %w", blob.Name, err)
	}

	processedRawBytes, _, err := parseLogs(ctx, content.Reader, blob, piiScrubber, logsChannel)

	if processedRawBytes+cursorOffset > blob.ContentLength {
		// we have processed more bytes than expected
		// unsafe to save cursor
		return errors.Join(err, fmt.Errorf("processed more bytes than expected for %s", blob.Name))
	}

	// we have processed and submitted logs up to cursorOffset+processedRawBytes
	// whether the error is nil or not. processedRawBytes only covers complete
	// (newline-terminated) lines: a trailing line Azure is still appending is
	// re-read whole by the next run, so a partial line is never fragmented.
	cursors.Set(blob.Container.Name, blob.Name, cursorOffset+processedRawBytes)

	return err
}

// Flow-log block blobs grow inside a JSON array, rather than by appending whole
// JSON lines. Read the document from its beginning and persist only the boundary
// of a record successfully handed off for processing.
func getFlowEventLogs(ctx context.Context, storageClient *storage.Client, cursors *cursor.Cursors, blob storage.Blob, piiScrubber logs.Scrubber, logsChannel chan<- *logs.Log) error {
	checkpoint := cursors.Get(blob.Container.Name, blob.Name)
	content, err := storageClient.DownloadSegment(ctx, blob, 0, blob.ContentLength)
	if err != nil {
		return fmt.Errorf("download flow logs for %s: %w", blob.Name, err)
	}
	defer content.Reader.Close()
	for result := range logs.ParseFlowEvents(content.Reader, blob, piiScrubber, checkpoint) {
		if result.Err != nil {
			return fmt.Errorf("error parsing flow log: %w", result.Err)
		}
		for _, parsedLog := range result.ParsedLogs {
			if err := ctx.Err(); err != nil {
				return err
			}
			select {
			case logsChannel <- parsedLog:
			case <-ctx.Done():
				return ctx.Err()
			}
		}
		// A VNet record can become several Datadog logs. Advance the cursor only
		// after all of them have been handed off, so cancellation cannot discard
		// the remaining tuples from the record.
		cursors.Set(blob.Container.Name, blob.Name, result.EndOffset)
	}
	// Per-record checkpoints protect against parse errors and cancellation. Once
	// the entire snapshot succeeds, EOF lets the next scheduled run skip an
	// unchanged blob while still detecting an Azure append via ContentLength.
	cursors.Set(blob.Container.Name, blob.Name, blob.ContentLength)
	return nil
}

// parseLogs parses a downloaded range into logs. A line that fails to parse is
// isolated: it is skipped and the scan continues, so one malformed record can
// no longer stall the blob for a run or lose the records after it. The skipped
// line's bytes are newline-terminated, so the cursor still advances past it —
// re-reading would fail identically. A summary error is returned so the caller
// can warn about the dropped records.
func parseLogs(ctx context.Context, reader io.ReadCloser, blob storage.Blob, piiScrubber logs.Scrubber, logsChannel chan<- *logs.Log) (int64, int64, error) {
	var processedLogs int64
	var skippedLines int
	var firstSkipErr error

	var currLog *logs.Log

	parsedLogsIter, completeBytes, err := logs.Parse(reader, blob, piiScrubber)
	if err != nil {
		return 0, 0, fmt.Errorf("error parsing logs: %w", err)
	}

	for parsedLog := range parsedLogsIter {
		if parsedLog.Err != nil {
			skippedLines++
			if firstSkipErr == nil {
				firstSkipErr = parsedLog.Err
			}
			continue
		}
		currLog = parsedLog.ParsedLog

		select {
		case logsChannel <- currLog:
			processedLogs += 1
		case <-ctx.Done():
			return int64(*completeBytes), processedLogs, err
		}
	}
	if skippedLines > 0 {
		err = errors.Join(err, fmt.Errorf("skipped %d malformed lines in %s (first: %w)", skippedLines, blob.Name, firstSkipErr))
	}
	return int64(*completeBytes), processedLogs, err
}

func processLogs(ctx context.Context, logsClient *logs.Client, now customtime.Now, logger *log.Entry, logsCh <-chan *logs.Log, resourceIdCh chan<- string, resourceBytesCh chan<- resourceBytes) (err error) {
LogChannelLoop:
	for logItem := range logsCh {
		select {
		case resourceIdCh <- logItem.ResourceId:
		case <-ctx.Done():
			break LogChannelLoop
		}
		currErr := logsClient.AddLog(ctx, now, logger, logItem, environment.Get(environment.ControlPlaneId))
		err = errors.Join(err, currErr)
		select {
		case resourceBytesCh <- resourceBytes{resourceId: logItem.ResourceId, bytes: logItem.RawLength()}:
		case <-ctx.Done():
			break LogChannelLoop
		}
	}

	flushErr := logsClient.Flush(ctx)
	err = errors.Join(err, flushErr)
	return err
}

func getLogVolume(ctx context.Context, resourceIdCh <-chan string) map[string]int64 {
	var resourceVolumes = make(map[string]int64)
	for {
		select {
		case volume, ok := <-resourceIdCh:
			if !ok {
				return resourceVolumes
			}
			resourceVolumes[volume]++
		case <-ctx.Done():
			return resourceVolumes
		}
	}
}

func getLogBytes(ctx context.Context, resourceBytesCh <-chan resourceBytes) map[string]int64 {
	var resourceBytesMap = make(map[string]int64)
	for {
		select {
		case bytes, ok := <-resourceBytesCh:
			if !ok {
				return resourceBytesMap
			}
			if _, ok := resourceBytesMap[bytes.resourceId]; !ok {
				resourceBytesMap[bytes.resourceId] = bytes.bytes
				continue
			}
			resourceBytesMap[bytes.resourceId] += bytes.bytes
		case <-ctx.Done():
			return resourceBytesMap
		}
	}
}

func writeMetrics(ctx context.Context, storageClient *storage.Client, resourceVolumes map[string]int64, resourceBytes map[string]int64, startTime time.Time, versionTag string) (int, error) {
	if ctx.Err() != nil && ctx.Err() == context.DeadlineExceeded {
		// Always write metrics even if timeout occurred - use new context if so
		writeMetricCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		ctx = writeMetricCtx
	}

	metricBlob := metrics.MetricEntry{
		Timestamp:          time.Now().Unix(),
		RuntimeSeconds:     time.Since(startTime).Seconds(),
		ResourceLogVolumes: resourceVolumes,
		ResourceLogBytes:   resourceBytes,
		Version:            versionTag,
	}

	metricBuffer, err := metricBlob.ToBytes()
	if err != nil {
		return 0, fmt.Errorf("error while marshalling metrics: %w", err)
	}

	blobName := metrics.GetMetricFileName(time.Now())

	_ = storageClient.AppendBlob(ctx, storage.ForwarderContainer, blobName, metricBuffer)

	logCount := 0
	for _, v := range resourceVolumes {
		logCount += int(v)
	}

	return logCount, nil
}

func fetchAndProcessLogs(ctx context.Context, storageClient *storage.Client, logsClients []*logs.Client, logger *log.Entry, piiScrubber logs.Scrubber, now customtime.Now, versionTag string) error {
	start := now()

	var err error

	defer func() {
		for _, logsClient := range logsClients {
			flushErr := logsClient.Flush(ctx)
			if flushErr != nil {
				logger.Error(fmt.Errorf("error flushing logs: %w", flushErr))
				err = errors.Join(err, flushErr)
			}
		}
	}()

	// Download cursors
	cursors, err := cursor.Load(ctx, storageClient, logger)
	if err != nil {
		return err
	}

	channelSize := len(logsClients)
	var resourceVolumes map[string]int64
	logCh := make(chan *logs.Log, channelSize)
	resourceIdCh := make(chan string, channelSize)
	var resourceBytesMap map[string]int64
	resourceBytesCh := make(chan resourceBytes, channelSize)

	// Spawn log volume processing goroutine
	logVolumeEg, logVolumeCtx := errgroup.WithContext(ctx)
	logVolumeEg.Go(func() error {
		resourceVolumes = getLogVolume(logVolumeCtx, resourceIdCh)
		return nil
	})

	// Spawn log bytes processing goroutine
	logBytesEg, logBytesCtx := errgroup.WithContext(ctx)
	logBytesEg.Go(func() error {
		resourceBytesMap = getLogBytes(logBytesCtx, resourceBytesCh)
		return nil
	})

	// Spawn log processing goroutines
	logsEg, logsCtx := errgroup.WithContext(ctx)
	for _, logsClient := range logsClients {
		logsEg.Go(func() error {
			// TODO (AZINTS-3044): Limit failure modes where we return nil and drop data
			processLogsErr := processLogs(logsCtx, logsClient, now, logger, logCh, resourceIdCh, resourceBytesCh)
			if processLogsErr != nil {
				logger.Warning(fmt.Errorf("error processing logs: %w", processLogsErr))
			}
			return nil
		})
	}

	// Get all the containers
	containers := storageClient.GetLogContainers(ctx, logger)

	currNow := now()

	// Get all the blobs
	downloadEg, downloadCtx := errgroup.WithContext(ctx)
	downloadEg.SetLimit(channelSize)
	for c := range containers {
		blobs := storageClient.ListBlobs(ctx, c, logger)

		// Per blob spawn goroutine to download and transform
		for blob := range blobs {
			// Skip blobs that are not recent
			// Blobs may have old data that we don't want to process
			if !blob.IsCurrent(currNow) {
				cursors.Delete(blob.Container.Name, blob.Name)
				continue
			}
			downloadEg.Go(func() error {
				downloadErr := getLogs(downloadCtx, storageClient, cursors, blob, piiScrubber, logCh)
				if downloadErr != nil {
					logger.Warning(fmt.Errorf("error processing blob %s from container %s: %w", blob.Name, c.Name, downloadErr))
				}
				return nil
			})
		}
	}

	// Wait for all the goroutines to finish
	err = errors.Join(err, downloadEg.Wait())
	close(logCh)
	err = errors.Join(err, logsEg.Wait())
	close(resourceIdCh)
	err = errors.Join(err, logVolumeEg.Wait())
	close(resourceBytesCh)
	err = errors.Join(err, logBytesEg.Wait())

	// Save cursors
	cursorErr := cursors.Save(ctx, storageClient)
	err = errors.Join(err, cursorErr)

	// Write forwarder metrics
	logCount, metricErr := writeMetrics(ctx, storageClient, resourceVolumes, resourceBytesMap, start, versionTag)
	err = errors.Join(err, metricErr)

	logger.Info(fmt.Sprintf("Finished processing %d logs", logCount))
	return err
}

func processDeadLetterQueue(ctx context.Context, now customtime.Now, logger *log.Entry, storageClient *storage.Client, logsClient *logs.Client, flushedLogsClients []*logs.Client) error {
	loadAndSaveCtx, cancel := context.WithCancel(context.Background())
	defer cancel()

	dlq, err := deadletterqueue.Load(loadAndSaveCtx, storageClient, logsClient)
	if err != nil {
		return err
	}

	dlq.Process(ctx, now, logger)

	for _, client := range flushedLogsClients {
		dlq.Add(client.FailedLogs)
	}

	return dlq.Save(loadAndSaveCtx, storageClient, now, logger)
}

func run(ctx context.Context, logParent *log.Logger, goroutineCount int, datadogConfig *datadog.Configuration, azBlobClient storage.AzureBlobClient, piiScrubber logs.Scrubber, now customtime.Now, versionTag string) error {
	start := time.Now()

	datadogConfig.AddDefaultHeader(EvpOriginHeader, LfoValue)
	datadogConfig.RetryConfiguration.HTTPRetryTimeout = 90 * time.Second
	datadogClient := datadog.NewAPIClient(datadogConfig)
	datadogLogsClient := datadogV2.NewLogsApi(datadogClient)

	var hookClient *logs.Client
	if environment.Enabled(environment.TelemetryEnabled) {
		hookClient = logs.NewClient(datadogLogsClient)
		hookLogger := log.New()

		logParent.AddHook(logs.NewHook(hookClient, log.NewEntry(hookLogger)))
	}

	logger := logParent.WithField("run_id", start.Unix())
	logger.Info(fmt.Sprintf("Start time: %v", start.String()))

	storageClient := storage.NewClient(azBlobClient)

	var logsClients []*logs.Client
	for range goroutineCount {
		logsClients = append(logsClients, logs.NewClient(datadogLogsClient))
	}

	processErr := fetchAndProcessLogs(ctx, storageClient, logsClients, logger, piiScrubber, now, versionTag)

	dlqErr := processDeadLetterQueue(ctx, now, logger, storageClient, logs.NewClient(datadogLogsClient), logsClients)

	logger.Info(fmt.Sprintf("Run time: %v", time.Since(start).String()))
	logger.Info(fmt.Sprintf("Final time: %v", (time.Now()).String()))

	var flushErr error
	if hookClient != nil {
		flushErr = hookClient.Flush(ctx)
	}

	return errors.Join(processErr, dlqErr, flushErr)
}

func parsePiiScrubRules(piiConfigJSON string) (map[string]logs.ScrubberRuleConfig, error) {
	if len(piiConfigJSON) == 0 {
		return map[string]logs.ScrubberRuleConfig{}, nil
	}

	var piiScrubRules map[string]logs.ScrubberRuleConfig
	err := json.Unmarshal([]byte(piiConfigJSON), &piiScrubRules)

	return piiScrubRules, err
}

func main() {
	var err error

	ctx := datadog.NewDefaultContext(context.Background())

	// Set Datadog API Key
	ctx = context.WithValue(
		ctx,
		datadog.ContextAPIKeys,
		map[string]datadog.APIKey{
			"apiKeyAuth": {
				Key: environment.Get(environment.DdApiKey),
			},
		},
	)

	// Set Datadog site
	ddSite := environment.Get(environment.DdSite)
	if ddSite == "" {
		ddSite = "datadoghq.com"
	}
	ctx = context.WithValue(ctx,
		datadog.ContextServerVariables,
		map[string]string{
			"site": ddSite,
		})

	ctx, cancel := context.WithTimeout(ctx, ForwarderMaxRuntime)
	defer cancel()

	log.SetFormatter(&log.JSONFormatter{})
	logger := log.New()

	goroutineString := environment.Get(environment.NumGoroutines)
	if goroutineString == "" {
		goroutineString = "10"
	}
	goroutineCount, err := strconv.Atoi(goroutineString)
	if err != nil {
		logger.Fatal(fmt.Errorf("error parsing %s: %w", environment.NumGoroutines, err).Error())
	}

	// Initialize storage client
	azBlobClient, err := storage.NewAzureBlobClient(storage.AzureBlobConfigFromEnvironment())
	if err != nil {
		logger.Fatal(fmt.Errorf("error creating azure blob client: %w", err).Error())
		return
	}

	piiConfigJSON := environment.Get(environment.PiiScrubberRules)
	piiScrubRules, err := parsePiiScrubRules(piiConfigJSON)
	if err != nil {
		logger.Fatal(fmt.Errorf("error parsing PII scrubber rules: %w", err).Error())
	}

	piiScrubber := logs.NewPiiScrubber(piiScrubRules)

	versionTag := environment.Get(environment.VersionTag)
	if versionTag == "" {
		versionTag = "unknown"
	}

	datadogConfig := datadog.NewConfiguration()

	// Append staging site (datad0g.com) to SDK's server enum when telemetry is enabled for staging,
	// since the SDK doesn't include it by default and falls back to production incorrectly.
	if environment.Enabled(environment.TelemetryEnabled) && (ddSite == "" || ddSite == logs.DatadogStagingSite) {
		servers := datadogConfig.OperationServers["v2.LogsApi.SubmitLog"]
		if len(servers) > 0 {
			server := servers[0]
			siteVar := server.Variables["site"]
			enumValues := siteVar.EnumValues
			if len(enumValues) == 0 || !slices.Contains(enumValues, logs.DatadogStagingSite) {
				enumValues = append(enumValues, logs.DatadogStagingSite)
			}
			siteVar.EnumValues = enumValues
			server.Variables["site"] = siteVar
			servers[0] = server
			datadogConfig.OperationServers["v2.LogsApi.SubmitLog"] = servers
		}
	}

	err = run(ctx, logger, goroutineCount, datadogConfig, azBlobClient, piiScrubber, time.Now, versionTag)

	if err != nil {
		logger.Fatal(fmt.Errorf("error while running: %w", err).Error())
	}
}
