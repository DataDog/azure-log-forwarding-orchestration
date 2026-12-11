// Unless explicitly stated otherwise all files in this repository are licensed under the Apache-2 License.
// This product includes software developed at Datadog (https://www.datadoghq.com/) Copyright 2026 Datadog, Inc.

package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"regexp"
	"sort"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/Azure/azure-sdk-for-go/sdk/storage/azblob"
	"github.com/DataDog/datadog-api-client-go/v2/api/datadogV2"
	log "github.com/sirupsen/logrus"
	"github.com/stretchr/testify/require"
	"go.uber.org/mock/gomock"

	"github.com/DataDog/azure-log-forwarding-orchestration/forwarder/internal/cursor"
	"github.com/DataDog/azure-log-forwarding-orchestration/forwarder/internal/environment"
	"github.com/DataDog/azure-log-forwarding-orchestration/forwarder/internal/logs"
	"github.com/DataDog/azure-log-forwarding-orchestration/forwarder/internal/storage"
	storagemocks "github.com/DataDog/azure-log-forwarding-orchestration/forwarder/internal/storage/mocks"
)

type integrityFamily string

const (
	integrityAzure    integrityFamily = "Azure"
	integrityFunction integrityFamily = "FunctionApp"
	integrityAD       integrityFamily = "ActiveDirectory"
	integrityVNet     integrityFamily = "VNet"
	integrityNSG      integrityFamily = "NSG"
)

type integrityCase struct {
	name      string
	family    integrityFamily
	container string
	seed      []byte
	clock     time.Time
	split     bool
}

func (c integrityCase) flow() bool { return c.family == integrityVNet || c.family == integrityNSG }

func integrityFixture(t *testing.T, path string) []byte {
	t.Helper()
	data, err := os.ReadFile(filepath.Join("../../internal/logs/fixtures", path))
	require.NoError(t, err)
	return data
}

var integrityTime = regexp.MustCompile(`"time"\s*:\s*"([^"]+)"`)

func integrityRecordTime(t *testing.T, data []byte) time.Time {
	t.Helper()
	match := integrityTime.FindSubmatch(data)
	require.Len(t, match, 2, "fixture time")
	for _, layout := range []string{time.RFC3339Nano, "01/02/2006 15:04:05", "1/2/2006 3:04:05 PM"} {
		if parsed, err := time.Parse(layout, string(match[1])); err == nil {
			return parsed
		}
	}
	t.Fatalf("unsupported fixture time %q", match[1])
	return time.Time{}
}

func integrityLineCases(t *testing.T) []integrityCase {
	t.Helper()
	var cases []integrityCase
	add := func(family integrityFamily, name, container, fixture string, selectLine func([]byte) bool) {
		for _, line := range bytes.Split(integrityFixture(t, fixture), []byte{'\n'}) {
			line = bytes.TrimSpace(line)
			if len(line) == 0 || (selectLine != nil && !selectLine(line)) {
				continue
			}
			c := integrityCase{name: name, family: family, container: container, seed: bytes.Clone(line)}
			if name == "LAW" {
				c.clock = time.Date(2026, 12, 7, 12, 5, 0, 0, time.UTC)
			} else {
				c.clock = integrityRecordTime(t, line).Add(5 * time.Minute)
			}
			cases = append(cases, c)
			return
		}
		t.Fatalf("no matching complete seed: %s/%s in %s", family, name, fixture)
	}
	azure := "insights-logs-kube-audit"
	add(integrityAzure, "AKS", azure, "aks_logs.json", nil)
	add(integrityAzure, "LAW", azure, "law_logs.json", nil)
	add(integrityAzure, "WorkflowRuntime", azure, "workflowruntime_logs.json", nil)
	for _, category := range []string{"ContainerAppConsoleLogs", "ContainerAppSystemLogs"} {
		add(integrityAzure, category, azure, "container_app_logs.json", func(b []byte) bool {
			var record struct{ Category string }
			require.NoError(t, json.Unmarshal(b, &record))
			return record.Category == category
		})
	}
	for _, kind := range []string{"string", "integer"} {
		add(integrityAzure, "level-"+kind, azure, "logs_with_level_as_int_or_string.json", func(b []byte) bool {
			var m map[string]json.RawMessage
			require.NoError(t, json.Unmarshal(b, &m))
			value, exists := m["level"]
			if !exists || bytes.Equal(value, []byte("null")) {
				return false
			}
			if kind == "string" {
				var level string
				return json.Unmarshal(value, &level) == nil
			}
			var level int64
			return json.Unmarshal(value, &level) == nil
		})
	}
	for _, variant := range []struct{ name, fixture string }{
		{"JavaScript", "function_app_logs.json"}, {"US-short-time", "function_app_logs_with_usa_short_timestamp.json"},
	} {
		add(integrityFunction, variant.name, "insights-logs-functionapplogs", variant.fixture, nil)
	}
	for _, row := range []struct{ container, fixture string }{
		{"auditlogs", "audit_logs"}, {"signinlogs", "sign_in_logs"}, {"noninteractiveusersigninlogs", "non_interactive_user_sign_in_logs"},
		{"serviceprincipalsigninlogs", "service_principal_sign_in_logs"}, {"microsoftserviceprincipalsigninlogs", "microsoft_service_principal_sign_in_logs"},
		{"managedidentitysigninlogs", "managed_identity_sign_in_logs"}, {"riskyusers", "risky_users_logs"}, {"userriskevents", "user_risk_event_logs"},
		{"microsoftgraphactivitylogs", "ms_graph_activity_logs"},
	} {
		add(integrityAD, row.container, "insights-logs-"+row.container, "activedirectory/"+row.fixture+".json", nil)
	}
	cases = append(cases, integrityCase{name: "ApplicationGateway", family: integrityAzure, container: azure,
		seed:  []byte(`{"time":"2026-12-07T12:00:00Z","resourceId":"/subscriptions/00000000-0000-0000-0000-000000000000/resourceGroups/test/providers/Microsoft.Network/applicationGateways/test","category":"ApplicationGatewayAccessLog","properties":"eyJodHRwU3RhdHVzIjo1MDB9"}`),
		clock: time.Date(2026, 12, 7, 12, 5, 0, 0, time.UTC)})
	return cases
}

func integrityFlowCases(t *testing.T) []integrityCase {
	t.Helper()
	var cases []integrityCase
	for _, row := range []struct {
		family             integrityFamily
		container, fixture string
	}{
		{integrityVNet, logs.VnetFlowEventContainer, "vnetflowevent_logs.json"},
		{integrityNSG, logs.NetworkSecurityGroupFlowEventContainer, "networksecuritygroupflowevent_logs.json"},
	} {
		records := flowRecords(t, string(integrityFixture(t, "flowevent/"+row.fixture)))
		require.GreaterOrEqual(t, len(records), 2)
		expected := []int{22, 26}
		if row.family == integrityNSG {
			expected = []int{23, 21}
		}
		for i := 0; i < 2; i++ {
			require.Equal(t, expected[i], integrityTupleCount(t, records[i]))
		}
		var compact bytes.Buffer
		require.NoError(t, json.Compact(&compact, records[0]))
		seed := compact.Bytes()
		for _, split := range []bool{false, true} {
			mode := "bundled"
			if split {
				mode = "split"
			}
			c := integrityCase{name: mode, family: row.family, container: row.container, seed: bytes.Clone(seed), clock: integrityRecordTime(t, seed).Add(5 * time.Minute), split: split}
			cases = append(cases, c)
			if row.family == integrityNSG {
				c.name = "v1-" + mode
				c.seed = integrityNSGVersionOne(t, seed)
				cases = append(cases, c)
			}
		}
	}
	return cases
}

func integrityTupleCount(t *testing.T, data []byte) int {
	t.Helper()
	var value any
	require.NoError(t, json.Unmarshal(data, &value))
	count := 0
	var visit func(any)
	visit = func(v any) {
		switch v := v.(type) {
		case map[string]any:
			for key, child := range v {
				if key == "flowTuples" {
					count += len(child.([]any))
				} else {
					visit(child)
				}
			}
		case []any:
			for _, child := range v {
				visit(child)
			}
		}
	}
	visit(value)
	require.Positive(t, count)
	return count
}

func integrityNSGVersionOne(t *testing.T, seed []byte) []byte {
	t.Helper()
	var record map[string]any
	require.NoError(t, json.Unmarshal(seed, &record))
	properties := record["properties"].(map[string]any)
	properties["Version"] = 1
	for _, group := range properties["flows"].([]any) {
		for _, nic := range group.(map[string]any)["flows"].([]any) {
			tuples := nic.(map[string]any)["flowTuples"].([]any)
			for i, tuple := range tuples {
				parts := strings.Split(tuple.(string), ",")
				require.GreaterOrEqual(t, len(parts), 8)
				tuples[i] = strings.Join(parts[:8], ",")
			}
		}
	}
	return integrityJSON(t, record)
}

func integrityJSON(t *testing.T, value any) []byte {
	t.Helper()
	b, err := json.Marshal(value)
	require.NoError(t, err)
	return b
}

func (c integrityCase) setup(t *testing.T) {
	t.Helper()
	t.Setenv(environment.ControlPlaneId, "integrity-control-plane")
	t.Setenv(environment.SplitVnetFlowTuples, strconv.FormatBool(c.split))
	t.Setenv(environment.SplitNSGFlowTuples, strconv.FormatBool(c.split))
}

func (c integrityCase) blob() storage.Blob {
	b := newBlob("integrity", c.container)
	b.LastModified = c.clock.Add(-5 * time.Minute)
	return b
}

func (c integrityCase) marked(t *testing.T, marker string, minutes int) []byte {
	t.Helper()
	if c.flow() {
		tm := integrityRecordTime(t, c.seed).Add(time.Duration(minutes) * time.Minute)
		return integrityTime.ReplaceAll(c.seed, []byte(`"time":"`+tm.Format(time.RFC3339Nano)+`"`))
	}
	require.Equal(t, byte('{'), c.seed[0])
	require.Equal(t, byte('}'), c.seed[len(c.seed)-1])
	return []byte(string(c.seed[:len(c.seed)-1]) + `,"integrityMarker":"` + marker + `"}`)
}

func (c integrityCase) document(t *testing.T, records ...[]byte) []byte {
	t.Helper()
	if !c.flow() {
		// Like real line-oriented blobs, every record is newline-terminated.
		return append(bytes.Join(records, []byte{'\n'}), '\n')
	}
	// Deliberately concatenate here: malformed records cannot pass json.Marshal.
	return []byte(`{"records":[` + string(bytes.Join(records, []byte{','})) + `]}`)
}

func (c integrityCase) expectedCount(t *testing.T) int {
	if c.flow() && c.split {
		return integrityTupleCount(t, c.seed)
	}
	return 1
}

type integritySubmitter struct{ messages []string }

var errIntegrityProducerExited = errors.New("integrity producer exited before getLogs returned")

func (s *integritySubmitter) SubmitLog(_ context.Context, body []datadogV2.HTTPLogItem, _ ...datadogV2.SubmitLogOptionalParameters) (any, *http.Response, error) {
	for _, item := range body {
		s.messages = append(s.messages, strings.Clone(item.Message))
	}
	return nil, &http.Response{StatusCode: http.StatusAccepted}, nil
}

func integrityFunctionPreflight(t *testing.T, data []byte, blob storage.Blob) {
	t.Helper()
	defer func() {
		if p := recover(); p != nil {
			t.Fatalf("FunctionApp panic-safety preflight: %v; input %s", p, data)
		}
	}()
	reader := io.NopCloser(bytes.NewReader(data))
	defer reader.Close()
	seq, _, err := logs.Parse(reader, blob, newMockPiiScrubber(gomock.NewController(t)))
	require.NoError(t, err)
	for result := range seq {
		t.Logf("FunctionApp preflight: parsed=%t err=%v", result.ParsedLog != nil, result.Err)
	}
}

type integrityChunkReader struct {
	reader        io.Reader
	limit         int
	positiveReads int
	maxRead       int
	totalBytes    int
}

func (r *integrityChunkReader) Read(p []byte) (int, error) {
	if len(p) > r.limit {
		p = p[:r.limit]
	}
	n, err := r.reader.Read(p)
	if n > 0 {
		r.positiveReads++
		r.maxRead = max(r.maxRead, n)
		r.totalBytes += n
	}
	return n, err
}

func forwardIntegrityBlob(t *testing.T, c integrityCase, data []byte, checkpoints *cursor.Cursors, start int64, blob storage.Blob, chunkSize ...int) ([]string, error) {
	t.Helper()
	require.Less(t, len(data), logs.MaxLogSize)
	require.GreaterOrEqual(t, start, int64(0))
	require.LessOrEqual(t, start, int64(len(data)))
	readLimit := 0
	if len(chunkSize) > 0 {
		readLimit = chunkSize[0]
		require.Positive(t, readLimit)
	}
	if !strings.HasSuffix(blob.Name, ".txt") {
		require.True(t, strings.HasSuffix(blob.Name, ".json"))
	}
	// Match the client's "lfostorage" + control-plane ID exclusion prefix.
	require.NotContains(t, strings.ToLower(blob.ResourceId()), "lfostorageintegrity-control-plane")
	blob.ContentLength = int64(len(data))
	if c.family == integrityFunction {
		integrityFunctionPreflight(t, data[start:], blob)
	}
	ctrl := gomock.NewController(t)
	client := storagemocks.NewMockAzureBlobClient(ctrl)
	var chunked *integrityChunkReader
	client.EXPECT().DownloadStream(gomock.Any(), blob.Container.Name, blob.Name, gomock.Any()).DoAndReturn(
		func(_ context.Context, _, _ string, options *azblob.DownloadStreamOptions) (azblob.DownloadStreamResponse, error) {
			begin := options.Range.Offset
			end := begin + options.Range.Count
			expectedStart := start
			if c.flow() {
				expectedStart = 0
			}
			if begin < 0 || end < begin || end > int64(len(data)) || end != blob.ContentLength || begin != expectedStart {
				t.Errorf("invalid download range: [%d,%d), expected [%d,%d)", begin, end, expectedStart, blob.ContentLength)
				return azblob.DownloadStreamResponse{}, fmt.Errorf("invalid integrity download range")
			}
			var body io.Reader = bytes.NewReader(data[begin:end])
			if readLimit > 0 {
				chunked = &integrityChunkReader{reader: body, limit: readLimit}
				body = chunked
			}
			reader := io.NopCloser(body)
			t.Cleanup(func() { require.NoError(t, reader.Close()) })
			response := azblob.DownloadStreamResponse{}
			response.Body = reader
			return response, nil
		})
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	out := make(chan *logs.Log)
	done := make(chan error, 1)
	go func() {
		producerErr := errIntegrityProducerExited
		defer func() {
			done <- producerErr
			close(out)
		}()
		producerErr = getLogs(ctx, storage.NewClient(client), checkpoints, blob, newMockPiiScrubber(ctrl), out)
	}()
	var collected []*logs.Log
	for item := range out {
		collected = append(collected, item)
	}
	producerErr := <-done
	// gomock may call Goexit in the worker after an unexpected storage call.
	// Its deferred result must still let this goroutine finish the named row.
	require.False(t, errors.Is(producerErr, errIntegrityProducerExited), "%v", producerErr)
	input := make(chan *logs.Log, len(collected))
	for _, item := range collected {
		input <- item
	}
	close(input)
	submitter := &integritySubmitter{}
	require.NoError(t, processLogs(ctx, logs.NewClient(submitter), func() time.Time { return c.clock }, log.NewEntry(nullLogger()), input, make(chan string, len(collected)), make(chan resourceBytes, len(collected))))
	require.NoError(t, ctx.Err(), "integrity pipeline deadline")
	if readLimit > 0 {
		require.NotNil(t, chunked, "chunked download must execute")
		require.Greater(t, chunked.positiveReads, 1, "EOF reads do not establish chunking")
		require.LessOrEqual(t, chunked.maxRead, readLimit)
		expectedBytes := len(data) - int(start)
		if c.flow() {
			expectedBytes = len(data)
		}
		if chunked.totalBytes != expectedBytes {
			t.Errorf("chunked download read %d bytes, expected %d", chunked.totalBytes, expectedBytes)
		}
	}
	return submitter.messages, producerErr
}

// Expected content comes from the input specimen, independently of the production
// converters. JavaScript fixture strings are normalized independently; flow projections
// describe the accepted fixture formats, including the original tuple bytes.
func integrityExpectedMessages(t *testing.T, c integrityCase, record []byte) []string {
	t.Helper()
	if c.family == integrityFunction {
		// These specimens use quoted keys and JSON-compatible string escapes.
		// Match double-quoted strings too, so apostrophes inside them stay intact.
		quoted := regexp.MustCompile(`"(?:\\.|[^"\\])*"|'(?:\\.|[^'\\])*'`)
		expected := quoted.ReplaceAllFunc(record, func(token []byte) []byte {
			if token[0] == '"' {
				return token
			}
			normalized := []byte{'"'}
			for i := 1; i < len(token)-1; i++ {
				switch token[i] {
				case '\\':
					i++
					require.Less(t, i, len(token)-1, "fixture string escape %s", token)
					if token[i] != '\'' {
						normalized = append(normalized, '\\')
					}
					normalized = append(normalized, token[i])
				case '"':
					normalized = append(normalized, '\\', '"')
				default:
					normalized = append(normalized, token[i])
				}
			}
			normalized = append(normalized, '"')
			var value string
			require.NoError(t, json.Unmarshal(normalized, &value), "fixture string literal %s", token)
			return integrityJSON(t, value)
		})
		require.True(t, json.Valid(expected), "fixture quote normalization: %s", expected)
		return []string{string(expected)}
	}
	if !c.flow() || !c.split {
		return []string{string(record)}
	}
	var parent map[string]any
	require.NoError(t, json.Unmarshal(record, &parent))
	common := []string{"time", "macAddress", "category", "operationName"}
	if c.family == integrityVNet {
		common = append(common, "flowLogGUID", "flowLogResourceID", "targetResourceID", "flowLogVersion")
	} else {
		common = append(common, "systemId", "resourceId")
	}
	var expected []string
	add := func(group map[string]any, acl, mac any, version any) {
		for _, raw := range group["flowTuples"].([]any) {
			fields := []string{"time", "sourceIp", "destinationIp", "sourcePort", "destinationPort", "protocol", "direction"}
			if c.family == integrityVNet {
				fields = append(fields, "state", "encryption")
			} else {
				fields = append(fields, "decision")
				if version == float64(2) {
					fields = append(fields, "state")
				}
			}
			if len(fields) == 9 {
				fields = append(fields, "packetsOut", "bytesOut", "packetsIn", "bytesIn")
			}
			parts := strings.Split(raw.(string), ",")
			require.Len(t, parts, len(fields))
			tuple := map[string]any{"raw": raw}
			for i, key := range fields {
				if i >= 9 && parts[i] == "" {
					continue
				}
				if key == "state" && c.family == integrityNSG && parts[i] == "" {
					continue
				}
				if key == "time" || key == "sourcePort" || key == "destinationPort" || i >= 9 || (key == "protocol" && c.family == integrityVNet) {
					number, err := strconv.ParseInt(parts[i], 10, 64)
					require.NoError(t, err)
					tuple[key] = number
				} else {
					tuple[key] = parts[i]
				}
			}
			item := map[string]any{"flow": tuple, "rule": group["rule"]}
			for _, key := range common {
				value, ok := parent[key]
				require.True(t, ok, "fixture field %s", key)
				item[key] = value
			}
			if c.family == integrityVNet {
				item["aclID"] = acl
			} else {
				item["macAddress"] = mac
				item["flowLogVersion"] = version
			}
			expected = append(expected, string(integrityJSON(t, item)))
		}
	}
	if c.family == integrityVNet {
		for _, flow := range parent["flowRecords"].(map[string]any)["flows"].([]any) {
			flow := flow.(map[string]any)
			for _, group := range flow["flowGroups"].([]any) {
				add(group.(map[string]any), flow["aclID"], nil, nil)
			}
		}
	} else {
		properties := parent["properties"].(map[string]any)
		for _, flow := range properties["flows"].([]any) {
			flow := flow.(map[string]any)
			for _, nic := range flow["flows"].([]any) {
				nic := nic.(map[string]any)
				add(map[string]any{"rule": flow["rule"], "flowTuples": nic["flowTuples"]}, nil, nic["mac"], properties["Version"])
			}
		}
	}
	require.Len(t, expected, integrityTupleCount(t, record))
	return expected
}

func assertIntegrityControl(t *testing.T, c integrityCase, record []byte, messages []string) {
	t.Helper()
	require.Len(t, messages, c.expectedCount(t))
	expected := integrityExpectedMessages(t, c, record)
	assertIntegrityMessages(t, messages, expected, expected)
}

func integrityCanonical(t *testing.T, message string) string {
	t.Helper()
	decoder := json.NewDecoder(strings.NewReader(message))
	decoder.UseNumber()
	var v any
	if decoder.Decode(&v) == nil && decoder.Decode(new(any)) == io.EOF {
		b, err := json.Marshal(v)
		require.NoError(t, err)
		return string(b)
	}
	return message
}

func integrityMultiset(t *testing.T, messages []string) map[string]int {
	t.Helper()
	out := map[string]int{}
	for _, message := range messages {
		out[integrityCanonical(t, message)]++
	}
	return out
}

func assertIntegrityMessages(t *testing.T, actual, lower, upper []string) {
	t.Helper()
	got, minimum, maximum := integrityMultiset(t, actual), integrityMultiset(t, lower), integrityMultiset(t, upper)
	var mismatches []string
	excerpt := func(message string) string {
		if len(message) > 1024 {
			return message[:512] + fmt.Sprintf(" ... (%d bytes omitted) ... ", len(message)-1024) + message[len(message)-512:]
		}
		return message
	}
	for message, count := range got {
		if count > maximum[message] {
			mismatches = append(mismatches, fmt.Sprintf("message outside valid multiset (got %d, allowed %d): %s", count, maximum[message], excerpt(message)))
		}
	}
	for message, count := range minimum {
		if got[message] < count {
			mismatches = append(mismatches, fmt.Sprintf("missing expected message (got %d, need %d): %s", got[message], count, excerpt(message)))
		}
	}
	sort.Strings(mismatches)
	for _, mismatch := range mismatches {
		t.Error(mismatch)
	}
}

func integrityDisjoint(t *testing.T, twin, controls []string) {
	t.Helper()
	valid := integrityMultiset(t, controls)
	for message := range integrityMultiset(t, twin) {
		require.Zero(t, valid[message], "bad-record twin must differ from valid controls: %s", message)
	}
}

func integrityParse(t *testing.T, c integrityCase, data []byte, stream bool, checkpoint int64) ([]string, error, int64) {
	t.Helper()
	blob := c.blob()
	scrubber := newMockPiiScrubber(gomock.NewController(t))
	var messages []string
	var parseErr error
	var end int64
	collect := func(item *logs.Log) {
		require.NotNil(t, item)
		require.False(t, item.Time.Before(c.clock.Add(-logs.MaxLogAge)))
		require.False(t, item.Time.After(c.clock))
		require.Less(t, item.ScrubbedByteSize, int64(logs.MaxLogSize))
		if c.name == "LAW" {
			require.Equal(t, blob.LastModified, item.Time)
		}
		messages = append(messages, string(item.Content))
	}
	if stream {
		for result := range logs.ParseFlowEvents(bytes.NewReader(data), blob, scrubber, checkpoint) {
			if result.Err != nil {
				require.Empty(t, result.ParsedLogs, "error response contains logs")
				parseErr = errors.Join(parseErr, result.Err)
			}
			for _, item := range result.ParsedLogs {
				collect(item)
			}
			if result.EndOffset > 0 {
				end = result.EndOffset
			}
		}
	} else {
		if c.family == integrityFunction {
			integrityFunctionPreflight(t, data, blob)
		}
		reader := io.NopCloser(bytes.NewReader(data))
		defer reader.Close()
		seq, _, err := logs.Parse(reader, blob, scrubber)
		require.NoError(t, err)
		for result := range seq {
			if result.Err != nil {
				require.Nil(t, result.ParsedLog, "error response contains log")
				parseErr = errors.Join(parseErr, result.Err)
			}
			if result.ParsedLog != nil {
				collect(result.ParsedLog)
			}
		}
	}
	return messages, parseErr, end
}

type integrityCorruption struct {
	name        string
	bad         []byte
	missingHead bool
	incomplete  bool
	cutAtEOF    bool
	// repaired marks the known Azure writer bug (unquoted base64 properties,
	// CLOUDS-9154) that the parser repairs: the record is forwarded like its
	// valid twin instead of being rejected.
	repaired bool
}

func integrityCorruptions(t *testing.T, c integrityCase, twin []byte) []integrityCorruption {
	t.Helper()
	result := []integrityCorruption{
		{name: "malformed", bad: append([]byte(`{"broken":!,`), twin[1:]...)},
		{name: "truncated-quoted-value", bad: append(bytes.Clone(twin[:len(twin)-1]), []byte(`,"cut":"unterminated`)...), incomplete: c.family == integrityAzure, cutAtEOF: true},
	}
	if !c.flow() {
		result = append(result, integrityCorruption{name: "missing-head", bad: bytes.Clone(twin[1:]), missingHead: true})
	}
	replace := func(key string, value any) []byte {
		if c.family == integrityFunction {
			pattern := regexp.MustCompile(`"` + key + `"\s*:\s*"[^"]*"`)
			require.True(t, pattern.Match(twin))
			return pattern.ReplaceAll(twin, []byte(`"`+key+`":`+string(integrityJSON(t, value))))
		}
		var m map[string]json.RawMessage
		require.NoError(t, json.Unmarshal(twin, &m))
		m[key] = integrityJSON(t, value)
		return integrityJSON(t, m)
	}
	if c.family == integrityAzure || c.family == integrityFunction {
		result = append(result, integrityCorruption{name: "category-number", bad: replace("category", 42)})
		// LAW intentionally has no decoder-recognized time, so retain its untouched control.
		if c.name != "LAW" {
			result = append(result, integrityCorruption{name: "invalid-timestamp", bad: replace("time", "invalid-time")})
		}
	}
	if c.family == integrityAzure {
		for _, cut := range []struct{ name, value string }{{"literal", "tru"}, {"number", "1e"}, {"escape", `"bad\`}} {
			result = append(result, integrityCorruption{name: "cut-" + cut.name, bad: []byte(string(twin[:len(twin)-1]) + `,"cut":` + cut.value)})
		}
		result = append(result, integrityCorruption{name: "trailing-garbage", bad: append(bytes.Clone(twin), []byte(" garbage")...)})
		if c.name == "ApplicationGateway" {
			bad := bytes.Replace(twin, []byte(`"eyJodHRwU3RhdHVzIjo1MDB9"`), []byte(`eyJodHRwU3RhdHVzIjo1MDB9`), 1)
			require.NotEqual(t, string(twin), string(bad))
			result = append(result, integrityCorruption{name: "historical-unquoted-properties", bad: bad, repaired: true})
		}
	}
	if c.family == integrityAD {
		for _, key := range []string{"time", "category", "resourceId"} {
			var m map[string]json.RawMessage
			require.NoError(t, json.Unmarshal(twin, &m))
			delete(m, key)
			result = append(result, integrityCorruption{name: "missing-" + key, bad: integrityJSON(t, m)})
		}
		result = append(result, integrityCorruption{name: "invalid-resourceId", bad: replace("resourceId", "/subscriptions/wrong-scope")}, integrityCorruption{name: "invalid-timestamp", bad: replace("time", "invalid-time")})
	}
	if c.flow() {
		result = append(result, integrityCorruption{name: "invalid-time-type", bad: replace("time", 42)})
	}
	return result
}

// Positive controls and negative inputs share the catalog, including their real dispatch metadata.
func integrityCases(t *testing.T) []integrityCase {
	return append(integrityLineCases(t), integrityFlowCases(t)...)
}

func TestLogIntegritySubmission(t *testing.T) {
	for _, c := range integrityCases(t) {
		t.Run(string(c.family)+"/"+c.name, func(t *testing.T) {
			c.setup(t)
			prefix, twin, suffix := c.marked(t, "prefix", 0), c.marked(t, "BAD_SENTINEL", 1), c.marked(t, "suffix", 2)
			submit := func(t *testing.T, data []byte, start int64) []string {
				checkpoints := cursor.New(nil)
				blob := c.blob()
				checkpoints.Set(blob.Container.Name, blob.Name, start)
				// Parser rejection is asserted in TestLogIntegrityParsers; this test checks submitted content.
				messages, _ := forwardIntegrityBlob(t, c, data, checkpoints, start, blob)
				return messages
			}
			control := func(record []byte) []string {
				messages := submit(t, c.document(t, record), 0)
				assertIntegrityControl(t, c, record, messages)
				return messages
			}
			prefixMessages, twinMessages, suffixMessages := control(prefix), control(twin), control(suffix)
			allowed := append(append([]string{}, prefixMessages...), suffixMessages...)
			integrityDisjoint(t, twinMessages, allowed)
			for _, bad := range integrityCorruptions(t, c, twin) {
				t.Run(bad.name, func(t *testing.T) {
					for _, arrangement := range []string{"bad-only", "prefix-bad", "prefix-bad-suffix"} {
						t.Run(arrangement, func(t *testing.T) {
							records := [][]byte{bad.bad}
							var lower, upper []string
							if arrangement != "bad-only" {
								records = append([][]byte{prefix}, records...)
								lower = prefixMessages
								upper = prefixMessages
							}
							if arrangement == "prefix-bad-suffix" {
								records = append(records, suffix)
								upper = allowed
							}
							data := c.document(t, records...)
							// A final truncated record has no envelope or newline added after the cut.
							if c.flow() && bad.cutAtEOF && arrangement != "prefix-bad-suffix" {
								data = data[:len(data)-2]
							}
							messages := submit(t, data, 0)
							if bad.repaired {
								// The repaired record is submitted exactly like its valid twin.
								expected := append(append([]string{}, lower...), twinMessages...)
								if arrangement == "prefix-bad-suffix" {
									expected = append(expected, suffixMessages...)
								}
								assertIntegrityMessages(t, messages, expected, expected)
							} else {
								assertIntegrityMessages(t, messages, lower, upper)
							}
						})
					}
					if bad.missingHead {
						t.Run("mid-line-cursor", func(t *testing.T) { assertIntegrityMessages(t, submit(t, twin, 1), nil, nil) })
					}
				})
			}
		})
	}
}

func TestLogIntegrityParsers(t *testing.T) {
	for _, c := range integrityCases(t) {
		t.Run(string(c.family)+"/"+c.name, func(t *testing.T) {
			c.setup(t)
			prefix, twin, suffix := c.marked(t, "prefix", 0), c.marked(t, "BAD_SENTINEL", 1), c.marked(t, "suffix", 2)
			apis := []bool{false}
			if c.flow() {
				apis = append(apis, true)
			}
			for _, stream := range apis {
				name := "scanner"
				if stream {
					name = "stream"
				}
				t.Run(name, func(t *testing.T) {
					control := func(record []byte) []string {
						messages, err, _ := integrityParse(t, c, c.document(t, record), stream, 0)
						require.NoError(t, err)
						assertIntegrityControl(t, c, record, messages)
						return messages
					}
					p, b, s := control(prefix), control(twin), control(suffix)
					allowed := append(append([]string{}, p...), s...)
					integrityDisjoint(t, b, allowed)
					for _, bad := range integrityCorruptions(t, c, twin) {
						t.Run(bad.name, func(t *testing.T) {
							for _, arrangement := range []string{"bad-only", "prefix-bad", "prefix-bad-suffix"} {
								t.Run(arrangement, func(t *testing.T) {
									data := c.document(t, bad.bad)
									var lower, upper []string
									if arrangement != "bad-only" {
										lower = p
										upper = p
										if c.flow() && stream {
											data = c.document(t, prefix, bad.bad)
										} else if c.flow() {
											// Flow documents are not newline-terminated; join the snapshots on a newline.
											data = append(append(c.document(t, prefix), '\n'), data...)
										} else {
											data = append(c.document(t, prefix), data...)
										}
									}
									if arrangement == "prefix-bad-suffix" {
										upper = allowed
										if c.flow() && stream {
											data = c.document(t, prefix, bad.bad, suffix)
										} else if c.flow() {
											data = append(append(data, '\n'), c.document(t, suffix)...)
										} else {
											data = append(data, c.document(t, suffix)...)
										}
									}
									if c.flow() && bad.cutAtEOF && arrangement != "prefix-bad-suffix" {
										data = data[:len(data)-2]
									}
									messages, err, _ := integrityParse(t, c, data, stream, 0)
									if bad.repaired {
										// The repaired record is delivered exactly like its valid twin.
										expected := append(append([]string{}, lower...), b...)
										if arrangement == "prefix-bad-suffix" {
											expected = append(expected, s...)
										}
										assertIntegrityMessages(t, messages, expected, expected)
										require.NoError(t, err)
									} else {
										assertIntegrityMessages(t, messages, lower, upper)
										require.Error(t, err, "bad record must be rejected")
										if bad.incomplete {
											require.ErrorIs(t, err, logs.ErrIncompleteLogFile)
										}
									}
								})
							}
						})
					}
					if stream {
						for _, bad := range []string{`{}`, `{"records":{}}`, `[]`} {
							messages, err, _ := integrityParse(t, c, []byte(bad), true, 0)
							assertIntegrityMessages(t, messages, nil, nil)
							require.Error(t, err)
						}
					}
				})
			}
		})
	}
}

func TestLogIntegrityCompatibility(t *testing.T) {
	// All fixture-backed accepted variants also run as positive controls in the shared catalog.
	for _, c := range integrityLineCases(t) {
		t.Run(string(c.family)+"/"+c.name, func(t *testing.T) {
			c.setup(t)
			expected, err, _ := integrityParse(t, c, c.seed, false, 0)
			require.NoError(t, err)
			assertIntegrityControl(t, c, c.seed, expected)
			got, err := forwardIntegrityBlob(t, c, c.seed, cursor.New(nil), 0, c.blob())
			require.NoError(t, err)
			assertIntegrityMessages(t, got, expected, expected)
		})
	}
	t.Run("Azure/raw-text", func(t *testing.T) {
		c := integrityLineCases(t)[0]
		c.setup(t)
		for _, newline := range []bool{false, true} {
			t.Run(strconv.FormatBool(newline), func(t *testing.T) {
				data := []byte("accepted plain text")
				if newline {
					data = append(data, '\n')
				}
				blob := c.blob()
				blob.Name = strings.TrimSuffix(blob.Name, ".json") + ".txt"
				messages, err := forwardIntegrityBlob(t, c, data, cursor.New(nil), 0, blob)
				require.NoError(t, err)
				require.Equal(t, []string{"accepted plain text"}, messages)
			})
		}
	})
	t.Run("FunctionApp/value-kinds", func(t *testing.T) {
		c := integrityCase{name: "value-kinds", family: integrityFunction, container: "insights-logs-functionapplogs", clock: time.Date(2026, 12, 7, 12, 5, 0, 0, time.UTC)}
		c.setup(t)
		data := []byte(`{"time":"2026-12-07T12:00:00Z","category":"FunctionAppLogs","properties":{'nested':{'value':'ok'},'array':[1,'two',true,null],'string':'ok','number':42,'boolean':true,'null':null}}`)
		messages, err := forwardIntegrityBlob(t, c, data, cursor.New(nil), 0, c.blob())
		require.NoError(t, err)
		require.Len(t, messages, 1)
		var got map[string]any
		require.NoError(t, json.Unmarshal([]byte(messages[0]), &got))
		require.Equal(t, map[string]any{"nested": map[string]any{"value": "ok"}, "array": []any{float64(1), "two", true, nil}, "string": "ok", "number": float64(42), "boolean": true, "null": nil}, got["properties"])
	})
	for _, c := range integrityFlowCases(t) {
		if !c.split {
			continue
		}
		t.Run(string(c.family)+"/"+c.name+"/bundled-fallback", func(t *testing.T) {
			c.setup(t)
			var value map[string]any
			require.NoError(t, json.Unmarshal(c.seed, &value))
			// Keep just one valid tuple followed by a bad optional tuple. A partial split
			// and the required bundled fallback have equal counts but different content.
			if c.family == integrityVNet {
				flows := value["flowRecords"].(map[string]any)["flows"].([]any)
				require.NotEmpty(t, flows, "fixture flowRecords.flows")
				groups := flows[0].(map[string]any)["flowGroups"].([]any)
				require.NotEmpty(t, groups, "fixture flowRecords.flows[0].flowGroups")
				group := groups[0].(map[string]any)
				tuples := group["flowTuples"].([]any)
				require.NotEmpty(t, tuples, "fixture flowRecords.flows[0].flowGroups[0].flowTuples")
				group["flowTuples"] = []any{tuples[0], "invalid-optional-tuple"}
				flows[0].(map[string]any)["flowGroups"] = []any{group}
				value["flowRecords"].(map[string]any)["flows"] = flows[:1]
			} else {
				properties := value["properties"].(map[string]any)
				flows := properties["flows"].([]any)
				require.NotEmpty(t, flows, "fixture properties.flows")
				nics := flows[0].(map[string]any)["flows"].([]any)
				require.NotEmpty(t, nics, "fixture properties.flows[0].flows")
				nic := nics[0].(map[string]any)
				tuples := nic["flowTuples"].([]any)
				require.NotEmpty(t, tuples, "fixture properties.flows[0].flows[0].flowTuples")
				nic["flowTuples"] = []any{tuples[0], "invalid-optional-tuple"}
				flows[0].(map[string]any)["flows"] = []any{nic}
				properties["flows"] = flows[:1]
			}
			raw := integrityJSON(t, value)
			require.Equal(t, 2, integrityTupleCount(t, raw))
			data := c.document(t, raw)
			messages, err := forwardIntegrityBlob(t, c, data, cursor.New(nil), 0, c.blob())
			require.NoError(t, err)
			assertIntegrityMessages(t, messages, []string{string(raw)}, []string{string(raw)})
		})
	}
}

func TestLogIntegrityFlowRetry(t *testing.T) {
	for _, c := range integrityFlowCases(t) {
		t.Run(string(c.family)+"/"+c.name, func(t *testing.T) {
			c.setup(t)
			first, second := c.marked(t, "prefix", 0), c.marked(t, "BAD_SENTINEL", 1)
			full := c.document(t, first, second)
			// Independently measure record one's boundary in the exact bytes used for both snapshots.
			decoder := json.NewDecoder(bytes.NewReader(full))
			for _, expected := range []any{json.Delim('{'), "records", json.Delim('[')} {
				token, err := decoder.Token()
				require.NoError(t, err)
				require.Equal(t, expected, token)
			}
			var record json.RawMessage
			require.NoError(t, decoder.Decode(&record))
			boundary := decoder.InputOffset()
			broken := full[:boundary+int64(len(second)/2)]
			require.True(t, bytes.HasPrefix(full, broken))
			p, err, _ := integrityParse(t, c, c.document(t, first), true, 0)
			require.NoError(t, err)
			assertIntegrityControl(t, c, first, p)
			s, err, _ := integrityParse(t, c, c.document(t, second), true, 0)
			require.NoError(t, err)
			assertIntegrityControl(t, c, second, s)
			integrityDisjoint(t, s, p)
			t.Run("submission", func(t *testing.T) {
				checkpoints := cursor.New(nil)
				blob := c.blob()
				messages, err := forwardIntegrityBlob(t, c, broken, checkpoints, 0, blob)
				assertIntegrityMessages(t, messages, p, p)
				require.Error(t, err)
				require.Equal(t, boundary, checkpoints.Get(blob.Container.Name, blob.Name))
				messages, err = forwardIntegrityBlob(t, c, full, checkpoints, boundary, blob)
				assertIntegrityMessages(t, messages, s, s)
				require.NoError(t, err)
				require.Equal(t, int64(len(full)), checkpoints.Get(blob.Container.Name, blob.Name))
			})
			t.Run("stream", func(t *testing.T) {
				messages, err, checkpoint := integrityParse(t, c, broken, true, 0)
				assertIntegrityMessages(t, messages, p, p)
				require.Error(t, err)
				require.Equal(t, boundary, checkpoint)
				messages, err, _ = integrityParse(t, c, full, true, checkpoint)
				assertIntegrityMessages(t, messages, s, s)
				require.NoError(t, err)
			})
		})
	}
}

func TestLogIntegrityReadChunks(t *testing.T) {
	for _, c := range integrityCases(t) {
		t.Run(string(c.family)+"/"+c.name, func(t *testing.T) {
			c.setup(t)
			records := [][]byte{c.marked(t, "prefix", 0), c.marked(t, "middle", 1), c.marked(t, "suffix", 2)}
			var expected []string
			for _, record := range records {
				expected = append(expected, integrityExpectedMessages(t, c, record)...)
			}
			require.Len(t, expected, 3*c.expectedCount(t))
			data := c.document(t, records...)
			checkpoints := cursor.New(nil)
			blob := c.blob()
			messages, err := forwardIntegrityBlob(t, c, data, checkpoints, 0, blob, 13)
			assertIntegrityMessages(t, messages, expected, expected)
			require.NoError(t, err)
			require.Equal(t, int64(len(data)), checkpoints.Get(blob.Container.Name, blob.Name))
			if c.family == integrityAzure && c.name == "ApplicationGateway" {
				ordered := make([]string, len(messages))
				for i, message := range messages {
					ordered[i] = integrityCanonical(t, message)
				}
				for i := range expected {
					expected[i] = integrityCanonical(t, expected[i])
				}
				require.Equal(t, expected, ordered, "download chunks must preserve record order")
			}
		})
	}
}

func TestLogIntegrityGrowingLineBlobs(t *testing.T) {
	var cases []integrityCase
	for _, c := range integrityLineCases(t) {
		if (c.family == integrityAzure && c.name == "ApplicationGateway") ||
			(c.family == integrityFunction && c.name == "JavaScript") ||
			(c.family == integrityAD && c.name == "auditlogs") {
			cases = append(cases, c)
		}
	}
	require.Len(t, cases, 3, "all representative line parser families must execute")
	for _, c := range cases {
		t.Run(string(c.family)+"/"+c.name, func(t *testing.T) {
			c.setup(t)
			prefix, twin, suffix := c.marked(t, "prefix", 0), c.marked(t, "middle", 1), c.marked(t, "suffix", 2)
			control := func(record []byte) []string {
				messages, err := forwardIntegrityBlob(t, c, record, cursor.New(nil), 0, c.blob())
				assertIntegrityControl(t, c, record, messages)
				require.NoError(t, err)
				return messages
			}
			p, m, s := control(prefix), control(twin), control(suffix)
			integrityDisjoint(t, m, append(append([]string{}, p...), s...))

			t.Run("partial-append", func(t *testing.T) {
				full := c.document(t, prefix, twin, suffix)
				cut := 100
				if c.family == integrityFunction {
					// The missing-opening-brace suffix has an ordinary conversion error,
					// unlike arbitrary JavaScript fragments that may panic in goja conversion.
					cut = 1
				}
				require.Less(t, cut, len(twin))
				partial := full[:len(prefix)+1+cut]
				require.True(t, bytes.HasPrefix(full, partial), "snapshots must preserve every original byte")
				checkpoints := cursor.New(nil)
				blob := c.blob()
				first, err := forwardIntegrityBlob(t, c, partial, checkpoints, 0, blob)
				assertIntegrityMessages(t, first, p, p)
				require.NoError(t, err, "a held-back partial line must not error the run")
				start := checkpoints.Get(blob.Container.Name, blob.Name)
				// The cursor must hold at the start of the incomplete line, never
				// inside it, so the next run re-reads the line whole.
				require.Equal(t, int64(len(prefix))+1, start, "cursor must hold at the incomplete line's first byte")
				t.Run("appended-remainder", func(t *testing.T) {
					second, err := forwardIntegrityBlob(t, c, full, checkpoints, start, blob)
					require.NoError(t, err)
					expected := append(append([]string{}, m...), s...)
					assertIntegrityMessages(t, second, expected, expected)
					all := append(append([]string{}, first...), second...)
					assertIntegrityMessages(t, all, append(append([]string{}, p...), expected...), append(append([]string{}, p...), expected...))
					// Fragment safety: once Azure completes the line, the record is
					// delivered whole, exactly once, with no partial fragments and no
					// duplicates of the prefix.
				})
			})

			if c.family == integrityAzure {
				t.Run("pretty-printed", func(t *testing.T) {
					var formatted bytes.Buffer
					require.NoError(t, json.Indent(&formatted, twin, "", "  "))
					full := append(formatted.Bytes(), '\n')
					require.True(t, bytes.HasPrefix(full, []byte("{\n")))
					checkpoints := cursor.New(nil)
					blob := c.blob()
					first, err := forwardIntegrityBlob(t, c, full[:2], checkpoints, 0, blob)
					assertIntegrityMessages(t, first, nil, nil)
					require.ErrorIs(t, err, logs.ErrIncompleteLogFile)
					start := checkpoints.Get(blob.Container.Name, blob.Name)
					t.Run("continuation", func(t *testing.T) {
						second, _ := forwardIntegrityBlob(t, c, full, checkpoints, start, blob)
						assertIntegrityMessages(t, second, nil, nil)
					})
				})
			}
		})
	}
}
