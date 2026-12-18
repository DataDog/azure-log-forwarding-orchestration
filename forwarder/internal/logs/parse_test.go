// Unless explicitly stated otherwise all files in this repository are licensed under the Apache-2 License.

// This product includes software developed at Datadog (https://www.datadoghq.com/) Copyright 2025 Datadog, Inc.

package logs_test

import (
	// stdlib
	"bytes"
	_ "embed"
	"encoding/json"
	"io"
	"strings"
	"testing"

	// 3p
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	// project
	"github.com/DataDog/azure-log-forwarding-orchestration/forwarder/internal/environment"
	"github.com/DataDog/azure-log-forwarding-orchestration/forwarder/internal/logs"
	"github.com/DataDog/azure-log-forwarding-orchestration/forwarder/internal/storage"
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

	//go:embed fixtures/intune/audit_logs.json
	intuneAuditLogData []byte

	//go:embed fixtures/intune/mixed_audit_logs.json
	intuneMixedAuditLogData []byte

	//go:embed fixtures/intune/operational_logs.json
	intuneOperationalLogData []byte

	//go:embed fixtures/intune/devices_logs.json
	intuneDevicesLogData []byte

	//go:embed fixtures/intune/device_compliance_org_logs.json
	intuneDeviceComplianceOrgLogData []byte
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

const (
	intuneTenantId    = "11111111-1111-4111-8111-111111111111"
	intuneSource      = "azure.intune"
	intuneTenantIdTag = "tenant_id:" + intuneTenantId
)

// Intune exports tenant-scoped blobs, named by tenant rather than by resource ID.
func newIntuneBlob(containerName string) storage.Blob {
	return storage.Blob{
		Name:      "tenantId=" + intuneTenantId + "/y=2026/m=12/d=18/h=01/m=00/PT1H.json",
		Container: storage.Container{Name: containerName},
	}
}

func parseAll(t *testing.T, data []byte, blob storage.Blob) []logs.ParsedLogResponse {
	t.Helper()
	parsedLogsIter, _, err := logs.Parse(io.NopCloser(bytes.NewReader(data)), blob, MockScrubber(t, data))
	require.NoError(t, err)
	var responses []logs.ParsedLogResponse
	for response := range parsedLogsIter {
		responses = append(responses, response)
	}
	return responses
}

// firstRecordWith returns the first JSON line of data after applying mutate to it.
func firstRecordWith(t *testing.T, data []byte, mutate func(record map[string]any)) []byte {
	t.Helper()
	line, _, _ := bytes.Cut(data, []byte("\n"))
	var record map[string]any
	require.NoError(t, json.Unmarshal(line, &record))
	mutate(record)
	mutated, err := json.Marshal(record)
	require.NoError(t, err)
	return append(mutated, '\n')
}

func requireIntuneLog(t *testing.T, response logs.ParsedLogResponse, category string, containerName string) {
	t.Helper()
	require.NoError(t, response.Err)
	currLog := response.ParsedLog
	assert.Equal(t, intuneSource, currLog.Source)
	assert.Contains(t, currLog.Tags, "source:"+intuneSource)
	assert.Contains(t, currLog.Tags, intuneTenantIdTag)
	assert.Equal(t, category, currLog.Category)
	assert.Equal(t, containerName, currLog.Container)
	assert.Empty(t, currLog.ResourceId)
	assert.False(t, currLog.Time.IsZero())
	assert.Contains(t, string(currLog.Content), intuneTenantId)
}

func requireNotIntuneLog(t *testing.T, currLog *logs.Log) {
	t.Helper()
	assert.NotEqual(t, intuneSource, currLog.Source)
	assert.NotContains(t, currLog.Tags, "source:"+intuneSource)
	assert.NotContains(t, currLog.Tags, intuneTenantIdTag)
}

func TestParseIntuneLogs(t *testing.T) {
	t.Parallel()

	tests := map[string]struct {
		logData          []byte
		containerName    string
		categoryName     string
		expectedLogCount int
	}{
		"labels audit logs": {
			logData:          intuneAuditLogData,
			containerName:    "insights-logs-auditlogs",
			categoryName:     "AuditLogs",
			expectedLogCount: 3,
		},
		"labels operational logs": {
			logData:          intuneOperationalLogData,
			containerName:    "insights-logs-operationallogs",
			categoryName:     "OperationalLogs",
			expectedLogCount: 1,
		},
		"labels device inventory logs, including the batch summary record": {
			logData:          intuneDevicesLogData,
			containerName:    "insights-logs-devices",
			categoryName:     "Devices",
			expectedLogCount: 2,
		},
		"labels device compliance logs, including the batch summary record": {
			logData:          intuneDeviceComplianceOrgLogData,
			containerName:    "insights-logs-devicecomplianceorg",
			categoryName:     "DeviceComplianceOrg",
			expectedLogCount: 3,
		},
	}

	for name, testData := range tests {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			// WHEN
			responses := parseAll(t, testData.logData, newIntuneBlob(testData.containerName))

			// THEN
			require.Len(t, responses, testData.expectedLogCount)
			for _, response := range responses {
				requireIntuneLog(t, response, testData.categoryName, testData.containerName)
			}
		})
	}

	t.Run("labels Entra ID and Intune records in the same audit blob", func(t *testing.T) {
		t.Parallel()
		// WHEN
		responses := parseAll(t, intuneMixedAuditLogData, newIntuneBlob("insights-logs-auditlogs"))

		// THEN
		require.Len(t, responses, 2)
		require.NoError(t, responses[0].Err)
		assert.Equal(t, "azure.activedirectory", responses[0].ParsedLog.Source)
		requireNotIntuneLog(t, responses[0].ParsedLog)
		requireIntuneLog(t, responses[1], "AuditLogs", "insights-logs-auditlogs")
	})
}

func TestParseIntuneLogsFailClosed(t *testing.T) {
	t.Parallel()

	t.Run("audit records without an Intune signature keep the missing resourceId error", func(t *testing.T) {
		t.Parallel()
		mutations := map[string]func(record map[string]any){
			"no AuditEventId": func(record map[string]any) {
				delete(record["properties"].(map[string]any), "AuditEventId")
			},
			"no Actor": func(record map[string]any) {
				delete(record["properties"].(map[string]any), "Actor")
			},
			"Actor is not an object": func(record map[string]any) {
				record["properties"].(map[string]any)["Actor"] = "user@example.com"
			},
			"no tenantId": func(record map[string]any) {
				delete(record, "tenantId")
			},
			"non-audit category": func(record map[string]any) {
				record["category"] = "SignInLogs"
			},
		}
		for name, mutate := range mutations {
			t.Run(name, func(t *testing.T) {
				t.Parallel()
				data := firstRecordWith(t, intuneAuditLogData, mutate)

				responses := parseAll(t, data, newIntuneBlob("insights-logs-auditlogs"))

				require.Len(t, responses, 1)
				require.ErrorContains(t, responses[0].Err, "'resourceId' key is missing")
			})
		}
	})

	t.Run("audit-shaped Intune records outside the audit container are not labeled", func(t *testing.T) {
		t.Parallel()
		responses := parseAll(t, intuneAuditLogData, newIntuneBlob("insights-logs-signinlogs"))

		require.NotEmpty(t, responses)
		for _, response := range responses {
			require.ErrorContains(t, response.Err, "'resourceId' key is missing")
		}
	})

	t.Run("operational records are labeled only when they have an Intune signature", func(t *testing.T) {
		t.Parallel()
		mutations := map[string]func(record map[string]any){
			"no IntuneAccountId": func(record map[string]any) {
				delete(record["properties"].(map[string]any), "IntuneAccountId")
			},
			"no tenantId": func(record map[string]any) {
				delete(record, "tenantId")
			},
			"unparseable resourceId": func(record map[string]any) {
				record["resourceId"] = "/tenants/" + intuneTenantId + "/providers/Microsoft.Intune"
			},
			"category does not match the container": func(record map[string]any) {
				record["category"] = "AuditLogs"
			},
		}
		for name, mutate := range mutations {
			t.Run(name, func(t *testing.T) {
				t.Parallel()
				data := firstRecordWith(t, intuneOperationalLogData, mutate)

				responses := parseAll(t, data, newIntuneBlob("insights-logs-operationallogs"))

				require.Len(t, responses, 1)
				require.NoError(t, responses[0].Err)
				requireNotIntuneLog(t, responses[0].ParsedLog)
			})
		}
	})

	t.Run("device records are not labeled when the category does not match the container", func(t *testing.T) {
		t.Parallel()
		data := firstRecordWith(t, intuneDevicesLogData, func(record map[string]any) {
			record["category"] = "DeviceComplianceOrg"
		})

		responses := parseAll(t, data, newIntuneBlob("insights-logs-devices"))

		require.Len(t, responses, 1)
		require.NoError(t, responses[0].Err)
		requireNotIntuneLog(t, responses[0].ParsedLog)
	})

	t.Run("operational logs with a resource ID keep their resource source", func(t *testing.T) {
		t.Parallel()
		// Service Bus exports an OperationalLogs category to the same container as Intune.
		const serviceBusResourceId = "/SUBSCRIPTIONS/0B62A232-B8DB-4380-9DA6-640F7272ED6D/RESOURCEGROUPS/TEST-RG/PROVIDERS/MICROSOFT.SERVICEBUS/NAMESPACES/TEST-NAMESPACE"
		data := []byte(`{"time": "2026-12-18T01:00:00.0000000Z", "resourceId": "` + serviceBusResourceId + `", "category": "OperationalLogs", "operationName": "Create Queue", "tenantId": "` + intuneTenantId + `", "properties": {"IntuneAccountId": "00000000-0000-4000-8000-000000000001"}}` + "\n")

		responses := parseAll(t, data, newBlob(serviceBusResourceId, "insights-logs-operationallogs"))

		require.Len(t, responses, 1)
		require.NoError(t, responses[0].Err)
		assert.Equal(t, "azure.servicebus", responses[0].ParsedLog.Source)
		requireNotIntuneLog(t, responses[0].ParsedLog)
	})
}

func TestParseExistingFixturesAreNotLabeledIntune(t *testing.T) {
	t.Parallel()

	fixtures := map[string]struct {
		logData       []byte
		containerName string
	}{
		"ad audit logs":                     {adAuditLogData, "insights-logs-auditlogs"},
		"ad managed identity sign in logs":  {adManagedIdentitySignInLogData, "insights-logs-managedidentitysigninlogs"},
		"ad graph activity logs":            {adMicrosoftGraphActivityLogData, "insights-logs-microsoftgraphactivitylogs"},
		"ad non interactive sign in logs":   {adNonInteractiveUserSignInLogData, "insights-logs-noninteractiveusersigninlogs"},
		"ad risky users logs":               {adRiskyUsersLogData, "insights-logs-riskyusers"},
		"ad service principal sign in logs": {adServicePrincipalSignInLogData, "insights-logs-serviceprincipalsigninlogs"},
		"ad microsoft service principal sign in logs": {
			adMicrosoftServicePrincipalSignInLogData, "insights-logs-microsoftserviceprincipalsigninlogs",
		},
		"ad sign in logs":                   {adSignInLogData, "insights-logs-signinlogs"},
		"ad user risk event logs":           {adUserRiskEventLogData, "insights-logs-userriskevents"},
		"aks logs":                          {aksLogData, "insights-logs-kube-audit"},
		"function app logs":                 {functionAppLogData, functionAppContainer},
		"workflow runtime logs":             {workflowRuntimeLogData, "insights-logs-workflowruntime"},
		"logs with level as int or string":  {logsWithLevelAsIntOrStringData, "insights-logs-operationallogs"},
		"log analytics workspace logs":      {lawLogData, "insights-logs-operationallogs"},
		"container app logs":                {containerAppLogData, "insights-logs-containerappconsolelogs"},
		"container app logs in operational": {containerAppLogData, "insights-logs-operationallogs"},
	}

	for name, fixture := range fixtures {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			responses := parseAll(t, fixture.logData, newBlob(resourceId, fixture.containerName))

			require.NotEmpty(t, responses)
			for _, response := range responses {
				if response.Err != nil {
					continue
				}
				requireNotIntuneLog(t, response.ParsedLog)
			}
		})
	}
}
