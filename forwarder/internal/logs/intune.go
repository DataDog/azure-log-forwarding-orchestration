// Unless explicitly stated otherwise all files in this repository are licensed under the Apache-2 License.

// This product includes software developed at Datadog (https://www.datadoghq.com/) Copyright 2025 Datadog, Inc.

package logs

import (
	// stdlib
	"encoding/json"
	"time"

	// project
	"github.com/DataDog/azure-log-forwarding-orchestration/forwarder/internal/storage"
)

// Intune is a tenant-scoped service: its diagnostic logs have no resource ID, so they are
// recognized by container, category, and Intune-only fields instead.
const (
	intuneSource                   = "azure.intune"
	intuneAuditLogsContainer       = "insights-logs-auditlogs"
	intuneAuditLogsCategory        = "AuditLogs"
	intuneOperationalLogsContainer = "insights-logs-operationallogs"
)

// intuneContainerCategories maps each Intune container handled by the generic parser to its category.
var intuneContainerCategories = map[string]string{
	"insights-logs-devices":             "Devices",
	"insights-logs-devicecomplianceorg": "DeviceComplianceOrg",
	intuneOperationalLogsContainer:      "OperationalLogs",
}

func intuneTags(tenantId string) []string {
	return []string{"source:" + intuneSource, "tenant_id:" + tenantId}
}

// isIntune reports whether a generic Azure log with no parseable resource ID is an Intune log.
func (l *azureLog) isIntune() bool {
	category, ok := intuneContainerCategories[l.Container]
	if !ok || l.Category != category || l.TenantId == "" {
		return false
	}
	if l.ResourceIdLower != "" || l.ResourceIdUpper != "" || l.ResourceIdUnderscore != "" {
		return false
	}
	// Other services, such as Service Bus and Event Hubs, also export an OperationalLogs category.
	if l.Container == intuneOperationalLogsContainer {
		return l.Properties.IntuneAccountId != ""
	}
	return true
}

// intuneAuditTenantId returns the tenant ID of an Intune audit log in the audit container shared with Entra ID.
func (adl *activeDirectoryLog) intuneAuditTenantId(blob storage.Blob, category string) (string, bool) {
	if blob.Container.Name != intuneAuditLogsContainer || category != intuneAuditLogsCategory {
		return "", false
	}
	for _, key := range []string{"resourceId", "ResourceId", "_ResourceId"} {
		if _, ok := (*adl)[key]; ok {
			return "", false
		}
	}

	var tenantId string
	if err := json.Unmarshal((*adl)["tenantId"], &tenantId); err != nil || tenantId == "" {
		return "", false
	}

	var properties struct {
		AuditEventId string         `json:"AuditEventId"`
		Actor        map[string]any `json:"Actor"`
	}
	if err := json.Unmarshal((*adl)["properties"], &properties); err != nil {
		return "", false
	}
	if properties.AuditEventId == "" || properties.Actor == nil {
		return "", false
	}
	return tenantId, true
}

func newIntuneLog(content []byte, logTime time.Time, category string, tenantId string, blob storage.Blob) *Log {
	return &Log{
		Time:      logTime,
		Category:  category,
		Service:   azureService,
		Source:    intuneSource,
		Content:   content,
		Container: blob.Container.Name,
		Blob:      blob.Name,
		Level:     "Informational",
		Tags:      append(append([]string(nil), DefaultTags...), intuneTags(tenantId)...),
	}
}
