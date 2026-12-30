// Unless explicitly stated otherwise all files in this repository are licensed under the Apache-2 License.

// This product includes software developed at Datadog (https://www.datadoghq.com/) Copyright 2025 Datadog, Inc.

package main

import (
	// stdlib
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"strings"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	// 3p
	"github.com/Azure/azure-sdk-for-go/sdk/azcore/runtime"
	"github.com/Azure/azure-sdk-for-go/sdk/storage/azblob"
	"github.com/Azure/azure-sdk-for-go/sdk/storage/azblob/container"
	"github.com/Azure/azure-sdk-for-go/sdk/storage/azblob/service"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.uber.org/mock/gomock"

	// datadog
	"github.com/DataDog/datadog-api-client-go/v2/api/datadog"
	"github.com/DataDog/datadog-api-client-go/v2/api/datadogV2"

	// project
	"github.com/DataDog/azure-log-forwarding-orchestration/forwarder/internal/cursor"
	"github.com/DataDog/azure-log-forwarding-orchestration/forwarder/internal/deadletterqueue"
)

// maxTimeAfterTimeout is how long a run may take to finish once
// ForwarderMaxRuntime has passed.
//
// The forwarder job is scheduled every minute, and Azure starts the next job
// even if the previous one is still running. If both containers take about as
// long to start, the next run starts a minute after this one. By then this run
// has saved its cursors, which the next run loads first. This run may still be
// saving the DLQ for a few seconds, which the next run only loads after it has
// processed its logs.
//
// Saving the cursors, writing the metrics, loading the DLQ and saving the DLQ
// may each take 5 seconds.
const maxTimeAfterTimeout = 20 * time.Second

// maxCursorSaveTime is when the cursors must have been saved, or the attempt
// given up, so that the next run can load them.
const maxCursorSaveTime = time.Minute

// forever is longer than any time limit. The tests use a fake clock, so nothing
// really waits this long.
const forever = 24 * time.Hour

// Requests that slowServices can delay.
const (
	loadCursors     = "load cursors"
	listContainers  = "list containers"
	listBlobs       = "list blobs"
	downloadBlob    = "download blob"
	readBlob        = "read blob"
	submitLogs      = "submit logs"
	createContainer = "create container"
	saveCursors     = "save cursors"
	loadMetrics     = "load metrics"
	saveMetrics     = "save metrics"
	loadDLQ         = "load DLQ"
	saveDLQ         = "save DLQ"
)

// slowServices is a fake Azure storage account and Datadog API. Each request
// takes as long as its entry in delays, unless its context ends first.
type slowServices struct {
	delays  map[string]time.Duration
	blob    *container.BlobItem
	content string
	dlq     string

	mu       sync.Mutex
	uploads  map[string][]byte
	requests map[string]int
	// cursorsDone is when the last request to save the cursors ended.
	cursorsDone time.Time
}

func (s *slowServices) wait(ctx context.Context, request string) error {
	s.mu.Lock()
	s.requests[request]++
	s.mu.Unlock()
	if err := ctx.Err(); err != nil {
		return err
	}
	delay := s.delays[request]
	if delay == 0 {
		return nil
	}
	select {
	case <-time.After(delay):
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

func (s *slowServices) NewListContainersPager(*azblob.ListContainersOptions) *runtime.Pager[azblob.ListContainersResponse] {
	return runtime.NewPager(runtime.PagingHandler[azblob.ListContainersResponse]{
		More: func(azblob.ListContainersResponse) bool { return false },
		Fetcher: func(ctx context.Context, _ *azblob.ListContainersResponse) (azblob.ListContainersResponse, error) {
			return getListContainersResponse([]*service.ContainerItem{newContainerItem("insights-logs-test")}), s.wait(ctx, listContainers)
		},
	})
}

func (s *slowServices) NewListBlobsFlatPager(string, *azblob.ListBlobsFlatOptions) *runtime.Pager[azblob.ListBlobsFlatResponse] {
	return runtime.NewPager(runtime.PagingHandler[azblob.ListBlobsFlatResponse]{
		More: func(azblob.ListBlobsFlatResponse) bool { return false },
		Fetcher: func(ctx context.Context, _ *azblob.ListBlobsFlatResponse) (azblob.ListBlobsFlatResponse, error) {
			return getListBlobsFlatResponse([]*container.BlobItem{s.blob}), s.wait(ctx, listBlobs)
		},
	})
}

func (s *slowServices) CreateContainer(ctx context.Context, _ string, _ *azblob.CreateContainerOptions) (azblob.CreateContainerResponse, error) {
	return azblob.CreateContainerResponse{}, s.wait(ctx, createContainer)
}

func (s *slowServices) DownloadStream(ctx context.Context, _ string, blobName string, _ *azblob.DownloadStreamOptions) (azblob.DownloadStreamResponse, error) {
	request, body := downloadBlob, io.Reader(&slowReader{ctx: ctx, services: s, Reader: strings.NewReader(s.content)})
	switch {
	case blobName == cursor.BlobName:
		request, body = loadCursors, strings.NewReader("{}")
	case blobName == deadletterqueue.BlobName:
		request, body = loadDLQ, strings.NewReader(s.dlq)
	case strings.HasPrefix(blobName, "metrics_"):
		request, body = loadMetrics, strings.NewReader("")
	}
	resp := azblob.DownloadStreamResponse{}
	resp.Body = io.NopCloser(body)
	return resp, s.wait(ctx, request)
}

func (s *slowServices) UploadBuffer(ctx context.Context, _ string, blobName string, content []byte, _ *azblob.UploadBufferOptions) (azblob.UploadBufferResponse, error) {
	request := saveMetrics
	switch blobName {
	case cursor.BlobName:
		request = saveCursors
	case deadletterqueue.BlobName:
		request = saveDLQ
	}
	err := s.wait(ctx, request)
	s.mu.Lock()
	defer s.mu.Unlock()
	if request == saveCursors {
		s.cursorsDone = time.Now()
	}
	if err != nil {
		return azblob.UploadBufferResponse{}, err
	}
	s.uploads[blobName] = content
	return azblob.UploadBufferResponse{}, nil
}

// RoundTrip receives the logs submitted to Datadog.
func (s *slowServices) RoundTrip(req *http.Request) (*http.Response, error) {
	if err := s.wait(req.Context(), submitLogs); err != nil {
		return nil, err
	}
	return &http.Response{StatusCode: http.StatusAccepted, Body: io.NopCloser(strings.NewReader("{}"))}, nil
}

// slowReader is a blob's content. As in the Azure SDK, reading it fails once the
// context of the download ends.
type slowReader struct {
	io.Reader
	ctx      context.Context
	services *slowServices
}

func (r *slowReader) Read(p []byte) (int, error) {
	if err := r.services.wait(r.ctx, readBlob); err != nil {
		return 0, err
	}
	return r.Reader.Read(p)
}

// runWithDelays runs the forwarder with its default timeout on one log from
// storage and one log in the DLQ, and returns how long the run took. It must be
// called in a synctest bubble.
func runWithDelays(t *testing.T, delays map[string]time.Duration) (*slowServices, time.Duration) {
	t.Helper()
	start := time.Now()
	content := fmt.Sprintf(`{"time":"%s","resourceId":"%s","category":"a","name":"new"}`+"\n", azureTimestamp(start), resourceId)
	services := &slowServices{
		delays:   delays,
		blob:     newBlobItem("run-time-test", int64(len(content)), start),
		content:  content,
		dlq:      fmt.Sprintf(`[{"message":"{\"time\":\"%s\",\"name\":\"queued\"}","ddsource":"azure","ddtags":"","service":"azure","time":"%s"}]`, azureTimestamp(start), azureTimestamp(start)),
		uploads:  map[string][]byte{},
		requests: map[string]int{},
	}
	datadogConfig := datadog.NewConfiguration()
	datadogConfig.HTTPClient = &http.Client{Transport: services}

	ctx, cancel := context.WithTimeout(context.Background(), ForwarderMaxRuntime)
	defer cancel()
	_ = run(ctx, nullLogger(), 1, datadogConfig, services, newMockPiiScrubber(gomock.NewController(t)), time.Now, versionTag)
	return services, time.Since(start)
}

func savedDLQMessages(t *testing.T, services *slowServices) []string {
	t.Helper()
	content, saved := services.uploads[deadletterqueue.BlobName]
	require.True(t, saved, "the DLQ must be saved")
	var queue []datadogV2.HTTPLogItem
	require.NoError(t, json.Unmarshal(content, &queue))
	messages := make([]string, 0, len(queue))
	for _, item := range queue {
		messages = append(messages, item.Message)
	}
	return messages
}

func TestRunEndsBeforeNextRunLoadsItsState(t *testing.T) {
	t.Parallel()

	tests := map[string]map[string]time.Duration{
		"nothing is slow": {},
		"everything after the timeout hangs": {
			submitLogs: forever, saveCursors: forever, loadMetrics: forever, loadDLQ: forever,
		},
		"everything after the timeout hangs, but the DLQ loads slowly": {
			submitLogs: forever, saveCursors: forever, saveMetrics: forever, loadDLQ: 4 * time.Second, saveDLQ: forever,
		},
	}
	for _, request := range []string{
		loadCursors, listContainers, listBlobs, downloadBlob, readBlob, submitLogs,
		createContainer, saveCursors, loadMetrics, saveMetrics, loadDLQ, saveDLQ,
	} {
		tests[request+" hangs"] = map[string]time.Duration{request: forever}
	}

	for name, delays := range tests {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			synctest.Test(t, func(t *testing.T) {
				// WHEN
				start := time.Now()
				services, elapsed := runWithDelays(t, delays)

				// THEN
				assert.LessOrEqual(t, elapsed, ForwarderMaxRuntime+maxTimeAfterTimeout)
				if !services.cursorsDone.IsZero() {
					assert.Less(t, services.cursorsDone.Sub(start), maxCursorSaveTime)
				}
				for request, delay := range delays {
					if delay == forever {
						assert.NotZero(t, services.requests[request], "the run must reach %q", request)
					}
				}
			})
		})
	}
}

func TestDLQSavedAfterTimeout(t *testing.T) {
	t.Parallel()

	t.Run("when saving the cursors and metrics hangs", func(t *testing.T) {
		t.Parallel()
		synctest.Test(t, func(t *testing.T) {
			// WHEN
			services, _ := runWithDelays(t, map[string]time.Duration{submitLogs: forever, saveCursors: forever, saveMetrics: forever})

			// THEN
			messages := savedDLQMessages(t, services)
			require.Len(t, messages, 2)
			assert.Contains(t, messages[0], "queued")
			assert.Contains(t, messages[1], "new")
		})
	})

	t.Run("when loading the DLQ is slow", func(t *testing.T) {
		t.Parallel()
		synctest.Test(t, func(t *testing.T) {
			// WHEN
			services, _ := runWithDelays(t, map[string]time.Duration{submitLogs: forever, loadDLQ: 4 * time.Second, saveDLQ: 4 * time.Second})

			// THEN
			assert.Len(t, savedDLQMessages(t, services), 2)
		})
	})

	t.Run("when resending the DLQ takes longer than the time to save it", func(t *testing.T) {
		t.Parallel()
		synctest.Test(t, func(t *testing.T) {
			// GIVEN - the new log is submitted after 30 seconds, so resending the
			// queued log is cut off by the timeout 15 seconds later

			// WHEN
			services, elapsed := runWithDelays(t, map[string]time.Duration{submitLogs: 30 * time.Second})

			// THEN
			assert.Equal(t, ForwarderMaxRuntime, elapsed)
			messages := savedDLQMessages(t, services)
			require.Len(t, messages, 1)
			assert.Contains(t, messages[0], "queued")
		})
	})
}
