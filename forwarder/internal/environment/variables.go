// Unless explicitly stated otherwise all files in this repository are licensed under the Apache-2 License.

// This product includes software developed at Datadog (https://www.datadoghq.com/) Copyright 2025 Datadog, Inc.

package environment

import (
	"os"
)

// Environment variable names
const (
	ApmEnabled                        = "DD_APM_ENABLED"
	AzureFederatedTokenFile           = "AZURE_FEDERATED_TOKEN_FILE"
	AzureWebJobsStorage               = "AzureWebJobsStorage"
	AzureWebJobsStorageAccountName    = "AzureWebJobsStorage__accountName"
	AzureWebJobsStorageBlobServiceURI = "AzureWebJobsStorage__blobServiceUri"
	AzureWebJobsStorageClientID       = "AzureWebJobsStorage__clientId"
	AzureWebJobsStorageCredential     = "AzureWebJobsStorage__credential"
	ControlPlaneId                    = "CONTROL_PLANE_ID"
	ConfigId                          = "CONFIG_ID"
	DdApiKey                          = "DD_API_KEY"
	ForceProfile                      = "DD_FORCE_PROFILE"
	DdSite                            = "DD_SITE"
	TelemetryEnabled                  = "DD_TELEMETRY"
	NumGoroutines                     = "NUM_GOROUTINES"
	PiiScrubberRules                  = "PII_SCRUBBER_RULES"
	VersionTag                        = "VERSION_TAG"
	SplitVnetFlowTuples               = "SPLIT_VNET_FLOW_TUPLES"
	SplitNSGFlowTuples                = "SPLIT_NSG_FLOW_TUPLES"
)

func Get(envVar string) string {
	return os.Getenv(envVar)
}

func Enabled(environmentVariable string) bool {
	return Get(environmentVariable) == "true"
}

func APMEnabled() bool {
	return Enabled(ApmEnabled)
}
