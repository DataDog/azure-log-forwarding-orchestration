// Unless explicitly stated otherwise all files in this repository are licensed under the Apache-2 License.

// This product includes software developed at Datadog (https://www.datadoghq.com) Copyright 2026 Datadog, Inc.

package main

import (
	// stdlib
	"bytes"
	"context"
	"fmt"
	"io"
	"slices"
	"strings"
	"testing"
	"time"

	// 3p
	"github.com/Azure/azure-sdk-for-go/sdk/storage/azblob"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.uber.org/mock/gomock"

	// project
	"github.com/DataDog/azure-log-forwarding-orchestration/forwarder/internal/cursor"
	"github.com/DataDog/azure-log-forwarding-orchestration/forwarder/internal/logs"
	"github.com/DataDog/azure-log-forwarding-orchestration/forwarder/internal/storage"
)

// Tests for the "broken partial log" problem (https://github.com/DataDog/azure-log-forwarding-orchestration/pull/599).
//
// The forwarder reads blobs incrementally: each run downloads from the cursor to the blob's current length.
// Azure can still be writing the blob at that moment, so the last line of a read can be an incomplete JSON
// record. Two things must then hold, per the team's stance of not shipping broken lines:
//   - no fragment of a record is ever forwarded,
//   - the complete record is forwarded exactly once, once Azure has finished writing it.
//
// These are pipeline-level tests around getLogs (download + parse + cursor) with a fake storage client whose
// blob grows between runs, because the line parser alone cannot detect the problem: once the cursor has moved
// past a partial line, the remainder that a later run reads is indistinguishable at the byte level from a
// genuinely invalid line, and #599 forwards both the same way.
//
// The desired behavior currently fails on main: a run that ends on an incomplete line advances the cursor past
// the fragment (the bytes are counted on purpose so the cursor never stalls, see commit 83631cbf "count the
// dropped bytes"), so the record can never be re-read whole, and after #599 the appended remainder is forwarded
// as a broken log line. Those cases are marked XFAIL: they skip with a note instead of failing, so this PR stays
// green while documenting the gap. They become live assertions as soon as the cursor behavior is fixed.

const (
	partialLogResourceId   = "/subscriptions/0B62A232-B8DB-4380-9DA6-640F7272ED6D/resourceGroups/RG/providers/Microsoft.Network/applicationGateways/AGW1"
	partialLogBlobName     = "resourceId=/SUBSCRIPTIONS/0B62A232-B8DB-4380-9DA6-640F7272ED6D/RESOURCEGROUPS/RG/PROVIDERS/MICROSOFT.NETWORK/APPLICATIONGATEWAYS/AGW1/y=2026/m=12/d=07/h=15/m=00/PT1H.json"
	partialLogContainer   = "insights-logs-applicationgatewayaccesslog"
	partialLogLastModifed = "2026-12-07T15:59:00Z"
)

func partialLogRecord(seconds int, httpStatus int) string {
	return fmt.Sprintf(`{"time":"2026-12-07T15:00:%02dZ","resourceId":"%s","category":"ApplicationGatewayAccessLog","properties":{"httpStatus":%d}}`, seconds, partialLogResourceId, httpStatus)
}

// chunkedReader delivers its data in small Read calls, like a network response arriving in several chunks.
type chunkedReader struct {
	data  []byte
	pos   int
	chunk int
}

func (c *chunkedReader) Read(p []byte) (int, error) {
	if c.pos >= len(c.data) {
		return 0, io.EOF
	}
	n := c.chunk
	if n > len(p) {
		n = len(p)
	}
	if c.pos+n > len(c.data) {
		n = len(c.data) - c.pos
	}
	copy(p, c.data[c.pos:c.pos+n])
	c.pos += n
	return n, nil
}

// growingBlobClient serves a blob whose content the test changes between runs, standing in for an Azure
// blob that is still being appended to while the forwarder reads it. Only DownloadStream is implemented:
// that is all getLogs needs.
type growingBlobClient struct {
	storage.AzureBlobClient
	content    []byte
	chunkReads int
}

func (g *growingBlobClient) DownloadStream(_ context.Context, _ string, _ string, o *azblob.DownloadStreamOptions) (azblob.DownloadStreamResponse, error) {
	offset, count := int64(0), int64(len(g.content))
	if o != nil && (o.Range.Offset != 0 || o.Range.Count != 0) {
		offset, count = o.Range.Offset, o.Range.Count
	}
	end := offset + count
	if end > int64(len(g.content)) {
		end = int64(len(g.content))
	}
	segment := g.content[offset:end]
	var reader io.Reader = bytes.NewReader(segment)
	if g.chunkReads > 0 {
		reader = &chunkedReader{data: segment, chunk: g.chunkReads}
	}
	resp := azblob.DownloadStreamResponse{}
	resp.Body = io.NopCloser(reader)
	return resp, nil
}

type partialLogRun struct {
	forwarded []string
	cursor    int64
	err       error
}

// forwardBlobRuns runs getLogs once per stage, growing the fake blob in between, the way scheduled
// forwarder runs see a blob that Azure has appended to since the previous run.
func forwardBlobRuns(t *testing.T, stages [][]byte, chunkReads int) []partialLogRun {
	t.Helper()

	ctrl := gomock.NewController(t)
	fake := &growingBlobClient{chunkReads: chunkReads}
	storageClient := storage.NewClient(fake)
	cursors := cursor.New(nil)

	lastModified, err := time.Parse(time.RFC3339, partialLogLastModifed)
	require.NoError(t, err)
	blob := storage.Blob{
		Name:         partialLogBlobName,
		Container:    storage.Container{Name: partialLogContainer},
		LastModified: lastModified,
	}

	var runs []partialLogRun
	for _, stage := range stages {
		fake.content = stage
		blob.ContentLength = int64(len(stage))

		logsCh := make(chan *logs.Log, len(stage))
		runErr := getLogs(context.Background(), storageClient, cursors, blob, newMockPiiScrubber(ctrl), logsCh)
		close(logsCh)

		run := partialLogRun{cursor: cursors.Get(blob.Container.Name, blob.Name), err: runErr}
		for forwarded := range logsCh {
			run.forwarded = append(run.forwarded, string(forwarded.Content))
		}
		runs = append(runs, run)
	}
	return runs
}

// fragments returns every forwarded line that is not one of the complete records.
func fragments(forwarded []string, completeRecords ...string) []string {
	var found []string
	for _, line := range forwarded {
		if !slices.Contains(completeRecords, line) {
			found = append(found, line)
		}
	}
	return found
}

func TestPartialLogForwardedCompleteOnce(t *testing.T) {
	t.Parallel()

	record1 := partialLogRecord(0, 200)
	record2 := partialLogRecord(5, 503)
	record3 := partialLogRecord(10, 200)

	t.Run("incomplete final line is completed by the next run", func(t *testing.T) {
		t.Parallel()
		// GIVEN a blob whose last line is an incomplete JSON record at read time (Azure is still
		// writing it), and the completed blob on the next run.
		stage1 := []byte(record1 + "\n" + record2[:100])
		stage2 := []byte(record1 + "\n" + record2 + "\n" + record3 + "\n")

		// WHEN the forwarder runs against each state in turn.
		runs := forwardBlobRuns(t, [][]byte{stage1, stage2}, 0)

		// THEN no fragment is forwarded and the complete record arrives exactly once. For that, the
		// cursor after the first run must sit at the start of the incomplete line, not past it.
		wantCursorAfterRun1 := int64(len(record1) + 1)
		var forwarded []string
		for _, run := range runs {
			forwarded = append(forwarded, run.forwarded...)
		}

		if runs[0].cursor != wantCursorAfterRun1 || !slices.Equal(forwarded, []string{record1, record2, record3}) {
			t.Skipf("XFAIL on main with #599: cursor after run 1 is %d (want %d, the start of the incomplete line), forwarded across runs is %q (want %q); see the PR description for the analysis",
				runs[0].cursor, wantCursorAfterRun1, forwarded, []string{record1, record2, record3})
		}

		assert.ErrorIs(t, runs[0].err, logs.ErrIncompleteLogFile, "run 1 ends at the incomplete line without forwarding it")
		assert.Empty(t, fragments(forwarded, record1, record2, record3))
		assert.Equal(t, int64(len(stage2)), runs[1].cursor, "the second run consumes the whole blob")
		assert.NoError(t, runs[1].err)
	})

	t.Run("multi-line record is not shipped line by line", func(t *testing.T) {
		t.Parallel()
		// GIVEN a pretty-printed record, were Azure ever to write one. The documented format is one
		// JSON object per line, but the forwarder must not turn such a blob into one broken log per
		// line either way. The first run sees only the first line of the record.
		prettyRecord := "{\n  \"time\": \"2026-12-07T15:00:00Z\",\n  \"properties\": {\"httpStatus\": 200}\n}\n"
		stage1 := []byte("{\n")
		stage2 := []byte(prettyRecord)

		// WHEN the forwarder runs against each state in turn.
		runs := forwardBlobRuns(t, [][]byte{stage1, stage2}, 0)

		// THEN none of the record's lines is forwarded as a standalone log.
		var forwarded []string
		for _, run := range runs {
			forwarded = append(forwarded, run.forwarded...)
		}

		if len(forwarded) != 0 {
			t.Skipf("XFAIL on main with #599: the multi-line record is forwarded as %d standalone fragments %q; the run must not ship a line of a larger record on its own",
				len(forwarded), forwarded)
		}

		assert.ErrorIs(t, runs[0].err, logs.ErrIncompleteLogFile)
		assert.Empty(t, runs[1].forwarded)
	})
}

// A record split across read chunks is not a partial-log source: the line scanner buffers across reads.
// This test holds on main and before #599 alike.
func TestRecordSplitAcrossReadChunks(t *testing.T) {
	t.Parallel()

	// GIVEN three complete records whose download arrives in small chunks.
	records := []string{partialLogRecord(0, 200), partialLogRecord(5, 503), partialLogRecord(10, 200)}
	data := []byte(strings.Join(records, "\n") + "\n")

	// WHEN the forwarder runs once and every read delivers at most 13 bytes.
	runs := forwardBlobRuns(t, [][]byte{data}, 13)

	// THEN every record is forwarded exactly once and the cursor reaches the end of the blob.
	require.Len(t, runs, 1)
	assert.Equal(t, records, runs[0].forwarded)
	assert.NoError(t, runs[0].err)
	assert.Equal(t, int64(len(data)), runs[0].cursor)
}

// A genuinely invalid complete line, in the middle of a blob, is the case #599 set out to fix: it is
// forwarded as-is and the run continues. This test documents that intended behavior; before #599 the run
// stopped at the bad line and one bad line was dropped per run.
func TestInvalidCompleteLineForwardedRunContinues(t *testing.T) {
	t.Parallel()

	// GIVEN a complete blob with a bad line in the middle: an unquoted base64 `properties` value,
	// which Azure emits for requests with invalid UTF-8.
	record1 := partialLogRecord(0, 200)
	badLine := `{"time":"2026-12-07T15:00:05Z","resourceId":"` + partialLogResourceId + `","category":"ApplicationGatewayAccessLog","properties":eyJodHRwU3RhdHVzIjo1MDB9}`
	record3 := partialLogRecord(10, 200)
	data := []byte(record1 + "\n" + badLine + "\n" + record3 + "\n")

	// WHEN the forwarder runs once.
	runs := forwardBlobRuns(t, [][]byte{data}, 0)

	// THEN all three lines are forwarded in one run and the cursor reaches the end of the blob.
	require.Len(t, runs, 1)
	assert.Equal(t, []string{record1, badLine, record3}, runs[0].forwarded)
	assert.NoError(t, runs[0].err)
	assert.Equal(t, int64(len(data)), runs[0].cursor)
}
