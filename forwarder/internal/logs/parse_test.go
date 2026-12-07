// Unless explicitly stated otherwise all files in this repository are licensed under the Apache-2 License.

// This product includes software developed at Datadog (https://www.datadoghq.com/) Copyright 2025 Datadog, Inc.

package logs_test

import (
	// stdlib
	"bytes"
	_ "embed"
	"encoding/json"
	"io"
	"strconv"
	"strings"
	"testing"
	"time"

	// 3p
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	// project
	"github.com/DataDog/azure-log-forwarding-orchestration/forwarder/internal/environment"
	"github.com/DataDog/azure-log-forwarding-orchestration/forwarder/internal/logs"
)

func vnetFlowTupleCount(t *testing.T, data []byte) int {
	t.Helper()
	var document struct {
		Records []struct {
			FlowRecords struct {
				Flows []struct {
					FlowGroups []struct {
						FlowTuples []string `json:"flowTuples"`
					} `json:"flowGroups"`
				} `json:"flows"`
			} `json:"flowRecords"`
		} `json:"records"`
	}
	require.NoError(t, json.Unmarshal(data, &document))

	var count int
	for _, record := range document.Records {
		for _, flow := range record.FlowRecords.Flows {
			for _, group := range flow.FlowGroups {
				count += len(group.FlowTuples)
			}
		}
	}
	return count
}

var (
	//go:embed fixtures/activedirectory/audit_logs.json
	adAuditLogData []byte

	//go:embed fixtures/activedirectory/managed_identity_sign_in_logs.json
	adManagedIdentitySignInLogData []byte

	//go:embed fixtures/activedirectory/ms_graph_activity_logs.json
	adMicrosoftGraphActivityLogData []byte

	//go:embed fixtures/activedirectory/non_interactive_user_sign_in_logs.json
	adNonInteractiveUserSignInLogData []byte

	//go:embed fixtures/activedirectory/risky_users_logs.json
	adRiskyUsersLogData []byte

	//go:embed fixtures/activedirectory/service_principal_sign_in_logs.json
	adServicePrincipalSignInLogData []byte

	//go:embed fixtures/activedirectory/microsoft_service_principal_sign_in_logs.json
	adMicrosoftServicePrincipalSignInLogData []byte

	//go:embed fixtures/activedirectory/sign_in_logs.json
	adSignInLogData []byte

	//go:embed fixtures/activedirectory/user_risk_event_logs.json
	adUserRiskEventLogData []byte

	//go:embed fixtures/aks_logs.json
	aksLogData []byte

	//go:embed fixtures/function_app_logs.json
	functionAppLogData []byte

	//go:embed fixtures/function_app_logs_with_usa_short_timestamp.json
	usaShortTimestampLogData []byte

	//go:embed fixtures/flowevent/networksecuritygroupflowevent_logs.json
	networkSecurityGroupFlowEventLogData []byte

	//go:embed fixtures/flowevent/vnetflowevent_logs.json
	vnetFlowLogData []byte

	//go:embed fixtures/workflowruntime_logs.json
	workflowRuntimeLogData []byte

	//go:embed fixtures/logs_with_level_as_int_or_string.json
	logsWithLevelAsIntOrStringData []byte

	//go:embed fixtures/large_logs_buffer_test.json
	largeLogsBufferTestData []byte

	//go:embed fixtures/law_logs.json
	lawLogData []byte

	//go:embed fixtures/container_app_logs.json
	containerAppLogData []byte
)

func TestParseLogs(t *testing.T) {
	t.Parallel()

	t.Run("can parse aks logs", func(t *testing.T) {
		t.Parallel()
		// GIVEN
		reader := bytes.NewReader(aksLogData)
		closer := io.NopCloser(reader)

		var got int

		// WHEN
		parsedLogsIter, totalBytes, _ := logs.Parse(closer, newBlob(resourceId, "insights-logs-kube-audit"), MockScrubber(t, aksLogData))
		for parsedLog := range parsedLogsIter {
			currLog := parsedLog.ParsedLog
			require.NoError(t, parsedLog.Err)
			require.NotEqual(t, "", currLog.Category)
			require.NotEqual(t, resourceId, currLog.ResourceId)
			require.False(t, currLog.Time.IsZero())
			got += 1
		}

		// THEN
		assert.Equal(t, 21, got)
		assert.Equal(t, len(aksLogData), *totalBytes)
	})

	t.Run("can parse function app logs", func(t *testing.T) {
		t.Parallel()
		// GIVEN
		reader := bytes.NewReader(functionAppLogData)
		closer := io.NopCloser(reader)

		var got int

		// WHEN
		parsedLogsIter, totalBytes, _ := logs.Parse(closer, newBlob("bad-resource-id", functionAppContainer), MockScrubber(t, functionAppLogData))
		for parsedLog := range parsedLogsIter {
			require.NoError(t, parsedLog.Err)
			currLog := parsedLog.ParsedLog
			require.NotEqual(t, "", currLog.Category)
			require.NotEqual(t, resourceId, currLog.ResourceId)
			assert.Equal(t, "azure.web", parsedLog.ParsedLog.Source)
			assert.Contains(t, parsedLog.ParsedLog.Tags, "source:azure.web")
			require.False(t, currLog.Time.IsZero())
			got += 1
		}

		// THEN
		assert.Equal(t, 20, got)
		assert.Equal(t, len(functionAppLogData), *totalBytes)
	})

	t.Run("can parse function app logs with short timestamps", func(t *testing.T) {
		t.Parallel()
		// GIVEN
		reader := bytes.NewReader(usaShortTimestampLogData)
		closer := io.NopCloser(reader)

		var got int

		// WHEN
		parsedLogsIter, totalBytes, _ := logs.Parse(closer, newBlob(resourceId, functionAppContainer), MockScrubber(t, usaShortTimestampLogData))
		for parsedLog := range parsedLogsIter {
			require.NoError(t, parsedLog.Err)
			currLog := parsedLog.ParsedLog
			require.NotEqual(t, "", currLog.Category)
			require.NotEqual(t, resourceId, currLog.ResourceId)
			require.False(t, currLog.Time.IsZero())
			got += 1
		}

		// THEN
		assert.Equal(t, 5, got)
		assert.Equal(t, len(usaShortTimestampLogData), *totalBytes)
	})

	t.Run("can parse logs with level as integer", func(t *testing.T) {
		t.Parallel()
		// GIVEN
		reader := bytes.NewReader(logsWithLevelAsIntOrStringData)
		closer := io.NopCloser(reader)

		var got int

		// WHEN
		parsedLogsIter, totalBytes, _ := logs.Parse(closer, newBlob(resourceId, workflowRuntimeContainer), MockScrubber(t, logsWithLevelAsIntOrStringData))
		for parsedLog := range parsedLogsIter {
			require.NoError(t, parsedLog.Err)
			got += 1
		}

		// THEN
		assert.Equal(t, 7, got)
		assert.Equal(t, len(logsWithLevelAsIntOrStringData), *totalBytes)
	})

	t.Run("can parse workflow runtime logs", func(t *testing.T) {
		t.Parallel()
		// GIVEN
		reader := bytes.NewReader(workflowRuntimeLogData)
		closer := io.NopCloser(reader)

		var got int

		// WHEN
		parsedLogsIter, totalBytes, _ := logs.Parse(closer, newBlob(resourceId, workflowRuntimeContainer), MockScrubber(t, workflowRuntimeLogData))
		for parsedLog := range parsedLogsIter {
			require.NoError(t, parsedLog.Err)
			currLog := parsedLog.ParsedLog
			require.Equal(t, "WorkflowRuntime", currLog.Category)
			require.NotEqual(t, resourceId, currLog.ResourceId) // resource id is overridden in the log
			require.False(t, currLog.Time.IsZero())
			got += 1
		}

		// THEN
		assert.Equal(t, 7, got)
		assert.Equal(t, len(workflowRuntimeLogData), *totalBytes)
	})
}

func TestParseVnetFlowLogs(t *testing.T) {
	t.Setenv(environment.SplitVnetFlowTuples, "true")

	tests := map[string]struct {
		categoryName     string
		containerName    string
		resourceId       string
		logData          []byte
		expectedLogCount int
	}{
		"can parse vnet security group event logs": {
			categoryName:     "NetworkSecurityGroupFlowEvent",
			containerName:    logs.NetworkSecurityGroupFlowEventContainer,
			resourceId:       "/SUBSCRIPTIONS/0B62A232-B8DB-4380-9DA6-640F7272ED6D/RESOURCEGROUPS/CRONK-VM-2_GROUP/PROVIDERS/MICROSOFT.NETWORK/NETWORKSECURITYGROUPS/CRONK-VM-2-NSG",
			logData:          networkSecurityGroupFlowEventLogData,
			expectedLogCount: 2,
		},
		"can parse vnet flow event logs": {
			categoryName:     "FlowLogFlowEvent",
			containerName:    logs.VnetFlowEventContainer,
			resourceId:       "/SUBSCRIPTIONS/0B62A232-B8DB-4380-9DA6-640F7272ED6D/RESOURCEGROUPS/NETWORKWATCHERRG/PROVIDERS/MICROSOFT.NETWORK/NETWORKWATCHERS/NETWORKWATCHER_EASTUS/FLOWLOGS/CRONK-VM-2-VNET-CRONK-VM-2_GROUP-FLOWLOG",
			logData:          vnetFlowLogData,
			expectedLogCount: vnetFlowTupleCount(t, vnetFlowLogData),
		},
	}

	for name, testData := range tests {
		t.Run(name, func(t *testing.T) {

			// GIVEN
			reader := bytes.NewReader(testData.logData)
			closer := io.NopCloser(reader)

			var numLogsParsed int
			var rawBytes, scrubbedBytes int64

			// WHEN
			parsedLogsIter, totalBytes, err := logs.Parse(closer, newBlob(testData.resourceId, testData.containerName), MockScrubber(t, testData.logData))
			require.NoError(t, err)

			for parsedLog := range parsedLogsIter {
				require.NoError(t, parsedLog.Err)
				currLog := parsedLog.ParsedLog
				require.Equal(t, testData.categoryName, currLog.Category)
				require.Equal(t, testData.containerName, currLog.Container)
				require.True(t, strings.EqualFold(testData.resourceId, currLog.ResourceId))
				require.False(t, currLog.Time.IsZero())
				if testData.containerName == logs.VnetFlowEventContainer {
					var flattened struct {
						AclID string `json:"aclID"`
						Rule  string `json:"rule"`
						Flow  struct {
							SourceIP        string `json:"sourceIp"`
							DestinationIP   string `json:"destinationIp"`
							SourcePort      int64  `json:"sourcePort"`
							DestinationPort int64  `json:"destinationPort"`
							Protocol        int64  `json:"protocol"`
							Direction       string `json:"direction"`
							State           string `json:"state"`
						} `json:"flow"`
					}
					require.NoError(t, json.Unmarshal(currLog.Content, &flattened))
					require.NotEmpty(t, flattened.AclID)
					require.NotEmpty(t, flattened.Rule)
					require.NotEmpty(t, flattened.Flow.SourceIP)
					require.NotEmpty(t, flattened.Flow.DestinationIP)
					require.NotZero(t, flattened.Flow.SourcePort)
					require.NotZero(t, flattened.Flow.DestinationPort)
					require.NotZero(t, flattened.Flow.Protocol)
					require.NotEmpty(t, flattened.Flow.Direction)
					require.NotEmpty(t, flattened.Flow.State)
				}
				rawBytes += currLog.RawLength()
				scrubbedBytes += currLog.ScrubbedLength()
				numLogsParsed += 1
			}

			// THEN
			assert.Equal(t, len(testData.logData), *totalBytes)
			assert.Equal(t, testData.expectedLogCount, numLogsParsed)
			// The scanner's cursor count includes a trailing newline, while the
			// raw payload does not. Splitting a record must preserve that existing
			// accounting behavior across all derived logs.
			expectedPayloadBytes := int64(len(bytes.TrimSuffix(testData.logData, []byte("\n"))))
			assert.Equal(t, expectedPayloadBytes, rawBytes)
			assert.Equal(t, expectedPayloadBytes, scrubbedBytes)
		})
	}
}

func TestVnetFlowLogsRemainBundledWithoutTupleSplitting(t *testing.T) {
	t.Setenv(environment.SplitVnetFlowTuples, "false")

	closer := io.NopCloser(bytes.NewReader(vnetFlowLogData))
	parsedLogsIter, totalBytes, err := logs.Parse(closer, newBlob("/SUBSCRIPTIONS/0B62A232-B8DB-4380-9DA6-640F7272ED6D/RESOURCEGROUPS/NETWORKWATCHERRG/PROVIDERS/MICROSOFT.NETWORK/NETWORKWATCHERS/NETWORKWATCHER_EASTUS/FLOWLOGS/CRONK-VM-2-VNET-CRONK-VM-2_GROUP-FLOWLOG", logs.VnetFlowEventContainer), MockScrubber(t, vnetFlowLogData))
	require.NoError(t, err)

	var got int
	for parsedLog := range parsedLogsIter {
		require.NoError(t, parsedLog.Err)
		assert.Contains(t, string(parsedLog.ParsedLog.Content), "\"flowRecords\"")
		got++
	}

	assert.Equal(t, 6, got)
	assert.Equal(t, len(vnetFlowLogData), *totalBytes)
}

func TestParseActiveDirectoryLogs(t *testing.T) {
	t.Parallel()
	adResourceId := "/tenants/4d3bac44-0230-4732-9e70-cc00736f0a97/providers/Microsoft.aadiam"
	tests := map[string]struct {
		categoryName     string
		containerName    string
		logData          []byte
		expectedLogCount int
	}{
		"can parse audit logs": {
			categoryName:     "AuditLogs",
			containerName:    "insights-logs-auditlogs",
			logData:          adAuditLogData,
			expectedLogCount: 22,
		},
		"can parse managed identity sign in logs": {
			categoryName:     "ManagedIdentitySignInLogs",
			containerName:    "insights-logs-managedidentitysigninlogs",
			logData:          adManagedIdentitySignInLogData,
			expectedLogCount: 24,
		},
		"can parse microsoft graph activity logs": {
			categoryName:     "MicrosoftGraphActivityLogs",
			containerName:    "insights-logs-microsoftgraphactivitylogs",
			logData:          adMicrosoftGraphActivityLogData,
			expectedLogCount: 25,
		},
		"can parse non interactive user sign in logs": {
			categoryName:     "NonInteractiveUserSignInLogs",
			containerName:    "insights-logs-noninteractiveusersigninlogs",
			logData:          adNonInteractiveUserSignInLogData,
			expectedLogCount: 14,
		},
		"can parse risky users logs": {
			categoryName:     "RiskyUsers",
			containerName:    "insights-logs-riskyusers",
			logData:          adRiskyUsersLogData,
			expectedLogCount: 1,
		},
		"can parse service principal sign in logs": {
			categoryName:     "ServicePrincipalSignInLogs",
			containerName:    "insights-logs-serviceprincipalsigninlogs",
			logData:          adServicePrincipalSignInLogData,
			expectedLogCount: 25,
		},
		"can parse microsoft service principal sign in logs": {
			categoryName:     "MicrosoftServicePrincipalSignInLogs",
			containerName:    "insights-logs-microsoftserviceprincipalsigninlogs",
			logData:          adMicrosoftServicePrincipalSignInLogData,
			expectedLogCount: 3,
		},
		"can parse sign in logs": {
			categoryName:     "SignInLogs",
			containerName:    "insights-logs-signinlogs",
			logData:          adSignInLogData,
			expectedLogCount: 5,
		},
		"can parse user risk event logs": {
			categoryName:     "UserRiskEvents",
			containerName:    "insights-logs-userriskevents",
			logData:          adUserRiskEventLogData,
			expectedLogCount: 1,
		},
	}

	for name, testData := range tests {
		t.Run(name, func(t *testing.T) {
			t.Parallel()

			// GIVEN
			reader := bytes.NewReader(testData.logData)
			closer := io.NopCloser(reader)

			var numLogsParsed int

			// WHEN
			parsedLogsIter, totalBytes, err := logs.Parse(closer, newBlob(resourceId, testData.containerName), MockScrubber(t, testData.logData))
			require.NoError(t, err)

			for parsedLog := range parsedLogsIter {
				require.NoError(t, parsedLog.Err)
				require.Equal(t, testData.categoryName, parsedLog.ParsedLog.Category)
				require.Equal(t, testData.containerName, parsedLog.ParsedLog.Container)
				require.True(t, strings.EqualFold(adResourceId, parsedLog.ParsedLog.ResourceId))
				require.False(t, parsedLog.ParsedLog.Time.IsZero())
				numLogsParsed += 1
			}

			// THEN
			assert.Equal(t, len(testData.logData), *totalBytes)
			assert.Equal(t, testData.expectedLogCount, numLogsParsed)
		})
	}
}

func TestParseLAWLogs(t *testing.T) {
	t.Parallel()

	// GIVEN: real Log Analytics Workspace logs using _ResourceId (LAW convention)
	lawResourceId := "/subscriptions/0b62a232-b8db-4380-9da6-640f7272ed6d/resourceGroups/lfonealpowellvmrg/providers/Microsoft.Compute/virtualMachines/lfonealpowellvm"
	reader := bytes.NewReader(lawLogData)
	closer := io.NopCloser(reader)

	var got int

	// WHEN
	parsedLogsIter, totalBytes, err := logs.Parse(closer, newBlob(resourceId, "am-syslog"), MockScrubber(t, lawLogData))
	require.NoError(t, err)

	for parsedLog := range parsedLogsIter {
		require.NoError(t, parsedLog.Err)
		currLog := parsedLog.ParsedLog
		require.True(t, strings.EqualFold(lawResourceId, currLog.ResourceId),
			"expected _ResourceId to be resolved, got: %s", currLog.ResourceId)
		got += 1
	}

	// THEN
	assert.Equal(t, 2, got)
	assert.Equal(t, len(lawLogData), *totalBytes)
}

// Regression [CLOUDS-7233]: Because of a shared reference to the internal scanner buffer,
// memory corruption would trigger under a particular set of circumstances
func TestParseLargeLogsBufferReuse(t *testing.T) {
	t.Parallel()

	// GIVEN: The set of circumstances triggering the bug:
	// - logs large enough to force buffer overwriting
	// - pii scrubber rules are not set
	reader := bytes.NewReader(largeLogsBufferTestData)
	closer := io.NopCloser(reader)
	blob := newBlob("/SUBSCRIPTIONS/TEST-SUB/RESOURCEGROUPS/TEST-RG/PROVIDERS/MICROSOFT.TEST/TEST", "insights-logs-test")
	scrubber := logs.NewPiiScrubber(nil)

	// WHEN: Parsed via logs.Parse()
	parsedLogsIter, _, err := logs.Parse(closer, blob, scrubber)
	require.NoError(t, err)

	var collectedLogs []*logs.Log
	for response := range parsedLogsIter {
		require.NoError(t, response.Err)
		collectedLogs = append(collectedLogs, response.ParsedLog)
	}

	// THEN: Make sure logs aren't corrupted/malformed
	firstLogContent := string(collectedLogs[0].Content)
	assert.Contains(t, firstLogContent, "FIRST_LOG_MARKER", "First log Content should contain FIRST_LOG_MARKER")
	assert.NotContains(t, firstLogContent, "SECOND_LOG_MARKER", "First log Content should NOT contain SECOND_LOG_MARKER (buffer reuse corruption)")

	secondLogContent := string(collectedLogs[1].Content)
	assert.Contains(t, secondLogContent, "SECOND_LOG_MARKER", "Second log Content should contain SECOND_LOG_MARKER")
}

func TestParseContainerAppLogs(t *testing.T) {
	t.Parallel()

	// GIVEN: Container App logs are emitted on the managed environment resource;
	// the per-app identity lives only in properties.ContainerAppName.
	const managedEnvId = "/SUBSCRIPTIONS/0B62A232-B8DB-4380-9DA6-640F7272ED6D/RESOURCEGROUPS/RUNDECK-RG/PROVIDERS/MICROSOFT.APP/MANAGEDENVIRONMENTS/MANAGEDENVIRONMENT-RUNDECKDEFAULTR-A15D"
	reader := bytes.NewReader(containerAppLogData)
	closer := io.NopCloser(reader)

	// Expected resource_id tags, matching serverless-init's format:
	// /subscriptions/{sub}/resourcegroups/{rg}/providers/microsoft.app/containerapps/{lowercased app}
	const rundeckResourceId = "resource_id:/subscriptions/0B62A232-B8DB-4380-9DA6-640F7272ED6D/resourcegroups/RUNDECK-RG/providers/microsoft.app/containerapps/rundeck"
	const workerResourceId = "resource_id:/subscriptions/0B62A232-B8DB-4380-9DA6-640F7272ED6D/resourcegroups/RUNDECK-RG/providers/microsoft.app/containerapps/worker"

	// WHEN
	parsedLogsIter, _, err := logs.Parse(closer, newBlob(managedEnvId, "insights-logs-containerappconsolelogs"), MockScrubber(t, containerAppLogData))
	require.NoError(t, err)

	var resourceIdTags []string
	var got int
	for parsedLog := range parsedLogsIter {
		require.NoError(t, parsedLog.Err)
		currLog := parsedLog.ParsedLog

		// The existing env-scoped tags must be untouched (additive change only).
		// ARM parser preserves input casing, so the managed environment resource type is uppercase.
		assert.Contains(t, currLog.Tags, "resource_type:MICROSOFT.APP/MANAGEDENVIRONMENTS")
		assert.Contains(t, currLog.Tags, "subscription_id:0B62A232-B8DB-4380-9DA6-640F7272ED6D")

		for _, tag := range currLog.Tags {
			if strings.HasPrefix(tag, "resource_id:") {
				resourceIdTags = append(resourceIdTags, tag)
			}
		}
		got++
	}

	// THEN
	assert.Equal(t, 3, got)
	// Two console records get per-app resource_id; the system record (no ContainerAppName) gets none.
	assert.ElementsMatch(t, []string{rundeckResourceId, workerResourceId}, resourceIdTags)
}

func TestParseUnparseableLogs(t *testing.T) {
	t.Parallel()

	const (
		agwResourceId = "/subscriptions/0B62A232-B8DB-4380-9DA6-640F7272ED6D/resourceGroups/RG/providers/Microsoft.Network/applicationGateways/AGW1"
		agwContainer  = "insights-logs-applicationgatewayaccesslog"
	)
	validLog := func(second int, status int) string {
		return `{"time":"2026-12-02T15:00:0` + strconv.Itoa(second) + `Z","resourceId":"` + agwResourceId + `","category":"ApplicationGatewayAccessLog","properties":{"httpStatus":` + strconv.Itoa(status) + `}}`
	}
	// Azure writes properties as an unquoted base64 value when a request has invalid UTF-8.
	unquotedPropertiesLog := `{"time":"2026-12-02T15:00:05Z","resourceId":"` + agwResourceId + `","category":"ApplicationGatewayAccessLog","properties":eyJodHRwU3RhdHVzIjo1MDB9}`
	wholeLineBase64 := "eyJ0aW1lIjoiMjAyNi0xMi0wMlQxNTowMDowM1oifQ=="

	t.Run("keeps parsing past lines that are not valid JSON and forwards them", func(t *testing.T) {
		t.Parallel()
		// GIVEN
		lines := []string{validLog(1, 200), unquotedPropertiesLog, validLog(2, 200), wholeLineBase64, validLog(3, 200)}
		data := []byte(strings.Join(lines, "\n") + "\n")
		blob := newBlob(agwResourceId, agwContainer)
		blob.LastModified = time.Date(2026, 12, 2, 15, 59, 0, 0, time.UTC)

		// WHEN
		parsedLogsIter, totalBytes, err := logs.Parse(io.NopCloser(bytes.NewReader(data)), blob, MockScrubber(t, data))
		require.NoError(t, err)

		var got []*logs.Log
		for parsedLog := range parsedLogsIter {
			require.NoError(t, parsedLog.Err)
			got = append(got, parsedLog.ParsedLog)
		}

		// THEN
		require.Len(t, got, len(lines))
		assert.Equal(t, len(data), *totalBytes)
		for i, line := range lines {
			assert.Equal(t, line, string(got[i].Content))
			assert.Equal(t, int64(len(line)), got[i].RawByteSize)
			assert.Equal(t, int64(len(line)+1), got[i].ScrubbedByteSize)
		}

		// The unparseable line keeps its own timestamp, and the resource comes from the blob name.
		unquoted := got[1]
		assert.Equal(t, time.Date(2026, 12, 2, 15, 0, 5, 0, time.UTC), unquoted.Time)
		assert.NotEmpty(t, unquoted.ResourceId)
		assert.Equal(t, "Informational", unquoted.Level)

		// A whole-line base64 record has no timestamp to read, so it falls back to the blob's last modified time.
		wholeLine := got[3]
		assert.True(t, wholeLine.Time.Equal(blob.LastModified))
		assert.NotEmpty(t, wholeLine.ResourceId)
	})

	t.Run("still reports a truncated final line as an incomplete log file", func(t *testing.T) {
		t.Parallel()
		// GIVEN
		data := []byte(validLog(1, 200) + "\n" + `{"time":"2026-12-02T15:00:05Z",`)

		// WHEN
		parsedLogsIter, _, err := logs.Parse(io.NopCloser(bytes.NewReader(data)), newBlob(agwResourceId, agwContainer), MockScrubber(t, data))
		require.NoError(t, err)

		var got int
		var parseErr error
		for parsedLog := range parsedLogsIter {
			if parsedLog.Err != nil {
				parseErr = parsedLog.Err
				break
			}
			got++
		}

		// THEN
		assert.Equal(t, 1, got)
		assert.ErrorIs(t, parseErr, logs.ErrIncompleteLogFile)
	})

	// Up to Go 1.26 a cut inside a number, escape or literal is reported as an invalid character at the end of the
	// input rather than "unexpected end of JSON input"; both are truncation.
	for _, cut := range []string{`{"n":-`, `{"n":1e+`, `{"s":"\u00`, `{"s":"\`, `{"b":tr`, `{"a":1,`, `{"a":1` + "\r"} {
		t.Run("reports a line cut off at "+strconv.Quote(cut)+" as an incomplete log file", func(t *testing.T) {
			t.Parallel()
			// GIVEN
			data := []byte(validLog(1, 200) + "\n" + cut)

			// WHEN
			parsedLogsIter, _, err := logs.Parse(io.NopCloser(bytes.NewReader(data)), newBlob(agwResourceId, agwContainer), MockScrubber(t, data))
			require.NoError(t, err)

			var got int
			var parseErr error
			for parsedLog := range parsedLogsIter {
				if parsedLog.Err != nil {
					parseErr = parsedLog.Err
					break
				}
				got++
			}

			// THEN
			assert.Equal(t, 1, got)
			assert.ErrorIs(t, parseErr, logs.ErrIncompleteLogFile)
		})
	}

	t.Run("forwards a line whose last character is invalid rather than missing", func(t *testing.T) {
		t.Parallel()
		// GIVEN
		data := []byte(validLog(1, 200) + "\n" + `{"time":"2026-12-02T15:00:05Z","properties":x`)

		// WHEN
		parsedLogsIter, _, err := logs.Parse(io.NopCloser(bytes.NewReader(data)), newBlob(agwResourceId, agwContainer), MockScrubber(t, data))
		require.NoError(t, err)

		var got int
		for parsedLog := range parsedLogsIter {
			require.NoError(t, parsedLog.Err)
			got++
		}

		// THEN
		assert.Equal(t, 2, got)
	})
}

func TestParseUnparseableLogEdgeCases(t *testing.T) {
	t.Parallel()

	const (
		agwResourceId = "/subscriptions/0B62A232-B8DB-4380-9DA6-640F7272ED6D/resourceGroups/RG/providers/Microsoft.Network/applicationGateways/AGW1"
		agwContainer  = "insights-logs-applicationgatewayaccesslog"
		agwPrefix     = `{"time":"2026-12-02T15:00:00Z","resourceId":"` + agwResourceId + `","category":"ApplicationGatewayAccessLog"`
	)
	blobLastModified := time.Date(2026, 12, 2, 15, 59, 0, 0, time.UTC)
	validLine := agwPrefix + `,"properties":{"httpStatus":200}}`
	// Azure writes properties as an unquoted base64 value when a request has invalid UTF-8.
	unquotedPropertiesLine := agwPrefix + `,"properties":eyJodHRwU3RhdHVzIjo1MDB9}`

	parse := func(t *testing.T, lines []string, scrubber logs.Scrubber) (parsedLogs []*logs.Log, totalBytes int, dataLength int) {
		t.Helper()
		data := []byte(strings.Join(lines, "\n") + "\n")
		blob := newBlob(agwResourceId, agwContainer)
		blob.LastModified = blobLastModified
		if scrubber == nil {
			scrubber = MockScrubber(t, data)
		}

		parsedLogsIter, totalBytesPtr, err := logs.Parse(io.NopCloser(bytes.NewReader(data)), blob, scrubber)
		require.NoError(t, err)
		for parsedLog := range parsedLogsIter {
			require.NoError(t, parsedLog.Err)
			parsedLogs = append(parsedLogs, parsedLog.ParsedLog)
		}
		return parsedLogs, *totalBytesPtr, len(data)
	}

	t.Run("keeps the fields that decoded when a field has an unexpected type", func(t *testing.T) {
		t.Parallel()
		// GIVEN
		// category is a string, so a number is a type error. Decoding carries on with the fields after it.
		wrongCategoryType := `{"time":"2026-12-02T15:00:00Z","category":5,"level":"Error","resourceId":"` + agwResourceId + `"}`

		// WHEN
		got, totalBytes, dataLength := parse(t, []string{wrongCategoryType}, nil)

		// THEN
		require.Len(t, got, 1)
		assert.Equal(t, dataLength, totalBytes)
		assert.Equal(t, wrongCategoryType, string(got[0].Content))
		assert.Equal(t, time.Date(2026, 12, 2, 15, 0, 0, 0, time.UTC), got[0].Time)
		assert.Equal(t, "Error", got[0].Level)
		assert.Equal(t, "", got[0].Category)
	})

	t.Run("forwards a line whose timestamp cannot be parsed with the blob's time", func(t *testing.T) {
		t.Parallel()
		// GIVEN
		timeWithoutZone := `{"time":"2026-12-02T15:00:02.1234567","category":"ApplicationGatewayAccessLog","level":"Error"}`

		// WHEN
		got, totalBytes, dataLength := parse(t, []string{timeWithoutZone}, nil)

		// THEN
		// Which of the fields after the time are kept depends on the Go version, since decoding stops at a failing
		// custom unmarshaler up to Go 1.26, so only the time and content are checked.
		require.Len(t, got, 1)
		assert.Equal(t, dataLength, totalBytes)
		assert.Equal(t, timeWithoutZone, string(got[0].Content))
		assert.True(t, got[0].Time.Equal(blobLastModified))
	})

	t.Run("skips blank lines without stopping", func(t *testing.T) {
		t.Parallel()
		// WHEN
		got, totalBytes, dataLength := parse(t, []string{validLine, "", "   ", validLine}, nil)

		// THEN
		assert.Len(t, got, 2)
		assert.Equal(t, dataLength, totalBytes, "blank lines still count towards the cursor")
	})

	t.Run("scrubs lines that are not valid JSON", func(t *testing.T) {
		t.Parallel()
		// GIVEN
		scrubber := logs.NewPiiScrubber(map[string]logs.ScrubberRuleConfig{
			"base64": {Pattern: `eyJ[A-Za-z0-9]+`, Replacement: "[REDACTED]"},
		})

		// WHEN
		got, _, _ := parse(t, []string{unquotedPropertiesLine}, scrubber)

		// THEN
		require.Len(t, got, 1)
		assert.Contains(t, string(got[0].Content), `"properties":[REDACTED]}`)
		assert.NotContains(t, string(got[0].Content), "eyJ")
		assert.Equal(t, int64(len(got[0].Content)+1), got[0].ScrubbedByteSize)
		assert.Equal(t, int64(len(unquotedPropertiesLine)), got[0].RawByteSize)
	})

	t.Run("only trusts a time that is the first key", func(t *testing.T) {
		t.Parallel()
		// GIVEN
		timeNotFirst := `{"properties":eyJ,"time":"2020-01-01T00:00:00Z"}`

		// WHEN
		got, _, _ := parse(t, []string{timeNotFirst}, nil)

		// THEN
		require.Len(t, got, 1)
		assert.True(t, got[0].Time.Equal(blobLastModified))
	})

	t.Run("applies the age check to the timestamp read from the line", func(t *testing.T) {
		t.Parallel()
		// WHEN
		got, _, _ := parse(t, []string{unquotedPropertiesLine}, nil)
		require.Len(t, got, 1)
		logger, _ := MockLogger()

		// THEN
		assert.True(t, got[0].Validate(func() time.Time { return time.Date(2026, 12, 2, 16, 0, 0, 0, time.UTC) }, logger))
		assert.False(t, got[0].Validate(func() time.Time { return time.Date(2026, 12, 4, 0, 0, 0, 0, time.UTC) }, logger))
	})
}
