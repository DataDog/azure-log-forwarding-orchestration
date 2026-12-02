// Unless explicitly stated otherwise all files in this repository are licensed under the Apache-2 License.
// This product includes software developed at Datadog (https://www.datadoghq.com/) Copyright 2026 Datadog, Inc.

package logs

import (
	"encoding/json"
	"strings"
	"testing"

	"github.com/DataDog/azure-log-forwarding-orchestration/forwarder/internal/environment"
	"github.com/DataDog/azure-log-forwarding-orchestration/forwarder/internal/storage"
	"github.com/stretchr/testify/require"
)

func TestSplitFlowContractAndOptionalCounters(t *testing.T) {
	t.Setenv(environment.SplitVnetFlowTuples, "true")
	raw := []byte(`{"time":"2026-11-25T20:28:14Z","category":"FlowLogFlowEvent","flowRecords":{"flows":[{"aclID":"acl","flowGroups":[{"rule":"rule","flowTuples":["1795638432014,162.216.150.222,172.16.0.4,57318,32398,6,I,B,NX,,,,","1795638433068,178.20.210.152,172.16.0.4,57972,1723,6,I,D,NX,0,0,0,0"]}]}]}}`)
	blob := storage.Blob{Container: storage.Container{Name: VnetFlowEventContainer}}
	logs, err := parseFlowEventRecord(raw, blob, NewPiiScrubber(nil))
	require.NoError(t, err)
	require.Len(t, logs, 2)
	require.Contains(t, logs[0].Tags, "vnet_flow_split:true")
	var first, second map[string]any
	require.NoError(t, json.Unmarshal(logs[0].Content, &first))
	require.NoError(t, json.Unmarshal(logs[1].Content, &second))
	flow := first["flow"].(map[string]any)
	require.Contains(t, flow["raw"], "162.216.150.222")
	require.NotContains(t, flow, "bytesOut")
	require.EqualValues(t, 0, second["flow"].(map[string]any)["bytesOut"])
}

func TestSplitFlowFallsBackWithoutLeakingScrubbedData(t *testing.T) {
	t.Setenv(environment.SplitVnetFlowTuples, "true")
	raw := []byte(`{"time":"2026-11-25T20:28:14Z","category":"FlowLogFlowEvent","flowRecords":{"flows":[{"flowGroups":[{"flowTuples":["1795638432014,162.216.150.222,172.16.0.4,57318,32398,6,I,D,NX,0,0,0,0"]}]}]}}`)
	scrubber := NewPiiScrubber(map[string]ScrubberRuleConfig{
		"mask": {Pattern: "57318", Replacement: "MASKED"},
	})
	blob := storage.Blob{Container: storage.Container{Name: VnetFlowEventContainer}}
	logs, err := parseFlowEventRecord(raw, blob, scrubber)
	require.NoError(t, err)
	require.Len(t, logs, 1)
	require.NotContains(t, logs[0].Tags, "vnet_flow_split:true")
	require.Contains(t, string(logs[0].Content), "MASKED")
	require.False(t, strings.Contains(string(logs[0].Content), "57318"))
	require.EqualValues(t, len(raw), logs[0].RawLength())
}

func TestSplitRawTupleIsScrubbed(t *testing.T) {
	t.Setenv(environment.SplitVnetFlowTuples, "true")
	raw := []byte(`{"time":"2026-11-25T20:28:14Z","category":"FlowLogFlowEvent","flowRecords":{"flows":[{"flowGroups":[{"flowTuples":["1795638432014,162.216.150.222,172.16.0.4,57318,32398,6,I,D,NX,0,0,0,0"]}]}]}}`)
	scrubber := NewPiiScrubber(map[string]ScrubberRuleConfig{
		"mask": {Pattern: "162\\.216\\.150\\.222", Replacement: "REDACTED"},
	})
	blob := storage.Blob{Container: storage.Container{Name: VnetFlowEventContainer}}
	logs, err := parseFlowEventRecord(raw, blob, scrubber)
	require.NoError(t, err)
	require.Len(t, logs, 1)
	require.Contains(t, logs[0].Tags, "vnet_flow_split:true")
	require.Contains(t, string(logs[0].Content), "REDACTED")
	require.NotContains(t, string(logs[0].Content), "162.216.150.222")
}

func TestSplitEmptyRecordPreservesParent(t *testing.T) {
	t.Setenv(environment.SplitVnetFlowTuples, "true")
	raw := []byte(`{"time":"2026-11-25T20:28:14Z","category":"FlowLogFlowEvent","flowRecords":{"flows":[]}}`)
	blob := storage.Blob{Container: storage.Container{Name: VnetFlowEventContainer}}
	logs, err := parseFlowEventRecord(raw, blob, NewPiiScrubber(nil))
	require.NoError(t, err)
	require.Len(t, logs, 1)
	require.NotContains(t, logs[0].Tags, "vnet_flow_split:true")
	require.EqualValues(t, len(raw), logs[0].RawLength())
}

func TestNSGFlowSplitVersionOneAndTwo(t *testing.T) {
	t.Setenv(environment.SplitNSGFlowTuples, "true")
	for _, tc := range []struct {
		name, record, state string
		version             int
	}{
		{"v1", "1742590773,10.0.0.1,10.0.0.2,44838,443,T,O,A", "", 1},
		{"v2-begin", "1742590773,10.0.0.1,10.0.0.2,44838,443,T,O,A,B,,,,", "B", 2},
		{"v2-end", "1742590773,10.0.0.1,10.0.0.2,44838,443,T,O,A,E,1,2,3,4", "E", 2},
	} {
		t.Run(tc.name, func(t *testing.T) {
			tuple, err := parseNSGFlowTuple(tc.record, tc.version)
			require.NoError(t, err)
			require.Equal(t, tc.record, tuple.Raw)
			require.Equal(t, "T", tuple.Protocol)
			require.Equal(t, "A", tuple.Decision)
			require.Equal(t, tc.state, tuple.State)
			if tc.state == "E" {
				require.EqualValues(t, 2, *tuple.BytesOut)
			} else {
				require.Nil(t, tuple.BytesOut)
			}
		})
	}
	raw := []byte(`{"time":"2026-11-25T20:28:14Z","category":"NetworkSecurityGroupFlowEvent","properties":{"Version":1,"flows":[{"rule":"r","flows":[{"mac":"abc","flowTuples":["1742590773,10.0.0.1,10.0.0.2,44838,443,T,O,A","1742590774,10.0.0.3,10.0.0.2,44839,443,T,O,D"]}]}]}}`)
	blob := storage.Blob{Container: storage.Container{Name: NetworkSecurityGroupFlowEventContainer}}
	logs, err := parseFlowEventRecord(raw, blob, NewPiiScrubber(nil))
	require.NoError(t, err)
	require.Len(t, logs, 2)
	require.Contains(t, logs[0].Tags, "nsg_flow_split:true")
	var first map[string]any
	require.NoError(t, json.Unmarshal(logs[0].Content, &first))
	require.Equal(t, "r", first["rule"])
	require.Equal(t, "abc", first["macAddress"])
	require.Equal(t, "A", first["flow"].(map[string]any)["decision"])
}

func TestNSGFlowSplitDisabledAndUnsupportedFallback(t *testing.T) {
	raw := []byte(`{"time":"2026-11-25T20:28:14Z","category":"NetworkSecurityGroupFlowEvent","properties":{"Version":1,"flows":[{"rule":"r","flows":[{"flowTuples":["bad"]}]}]}}`)
	blob := storage.Blob{Container: storage.Container{Name: NetworkSecurityGroupFlowEventContainer}}
	for _, enabled := range []string{"false", "true"} {
		t.Setenv(environment.SplitNSGFlowTuples, enabled)
		logs, err := parseFlowEventRecord(raw, blob, NewPiiScrubber(nil))
		require.NoError(t, err)
		require.Len(t, logs, 1)
		require.NotContains(t, logs[0].Tags, "nsg_flow_split:true")
		require.Contains(t, string(logs[0].Content), "flowTuples")
	}
}
