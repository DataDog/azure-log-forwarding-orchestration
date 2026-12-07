// Unless explicitly stated otherwise all files in this repository are licensed under the Apache-2 License.

// This product includes software developed at Datadog (https://www.datadoghq.com/) Copyright 2025 Datadog, Inc.

package logs

import (
	// stdlib
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"strconv"
	"strings"
	"time"

	// 3p
	"github.com/Azure/azure-sdk-for-go/sdk/azcore/arm"
	log "github.com/sirupsen/logrus"

	// project
	"github.com/DataDog/azure-log-forwarding-orchestration/forwarder/internal/environment"
	"github.com/DataDog/azure-log-forwarding-orchestration/forwarder/internal/storage"
	customtime "github.com/DataDog/azure-log-forwarding-orchestration/forwarder/internal/time"
)

const (
	managedEnvironmentsType = "Microsoft.App/managedEnvironments"
)

// containerAppResourceId builds the ARM resource ID of a container app from its managed
// environment's ARM ID and the app name. Azure diagnostic settings can only be configured
// on the managed environment, so forwarded ContainerApp* logs have the resource id of the
// managed environment; per-app identity is available in properties in the log.
// The format mirrors what serverless-init emits so both produce the same resource_id tag.
// This keeps the serverless UI consistent across agent & log forwarder setups.
func containerAppResourceId(env *arm.ResourceID, appName string) string {
	return fmt.Sprintf(
		"/subscriptions/%s/resourcegroups/%s/providers/microsoft.app/containerapps/%s",
		env.SubscriptionID,
		env.ResourceGroupName,
		strings.ToLower(appName),
	)
}

var (
	supportedTimeLayouts = []string{
		time.RFC3339,          // ISO 8601 format with timezone offset
		"01/02/2006 15:04:05", // USA short timestamp format
		"1/2/2006 3:04:05 PM", // USA short timestamp format with AM/PM
	}
)

func parseTime(timeString string) (time.Time, error) {
	timeString = strings.TrimSpace(timeString) // Trim leading and trailing whitespace
	timeString = strings.Trim(timeString, `"`)

	if timeString == "" {
		return time.Time{}, nil
	}

	var errs []error
	for _, layout := range supportedTimeLayouts {
		parsed, err := time.Parse(layout, timeString)
		if err == nil {
			return parsed, nil
		}

		errs = append(errs, err)
	}

	return time.Time{}, errors.Join(errs...)
}

// Log represents a log to send to Datadog.
type Log struct {
	Content          []byte
	RawByteSize      int64
	ScrubbedByteSize int64
	Tags             []string
	Category         string
	Container        string
	Blob             string
	ResourceId       string
	Service          string
	Source           string
	Time             time.Time
	Level            string
}

// NewLog creates a new Log from the given log bytes.
func NewLog(logBytes []byte, blob storage.Blob, scrubber Scrubber, originalSize int64) (*Log, error) {
	var currLog azureLog

	if blob.IsJson() {
		err := json.Unmarshal(logBytes, &currLog)
		if err != nil {
			if isTruncatedJSON(err, logBytes) {
				return nil, ErrIncompleteLogFile
			}
			// Azure occasionally emits a line that is not valid JSON, for example an unquoted base64
			// `properties` value. Returning the error would end the run at this line and drop it, so
			// forward the line as-is, using its own timestamp when it can be read.
			log.WithError(err).WithField("blob", blob.Name).Warn("Unable to parse log as JSON; forwarding it unparsed")
			var syntaxErr *json.SyntaxError
			if errors.As(err, &syntaxErr) {
				// Nothing was decoded, so read what we can from the text.
				currLog = salvageAzureLog(logBytes)
			}
			// Otherwise the line is valid JSON with a field of an unexpected type, and the fields that did
			// decode are kept.
		}
	}

	if currLog.Time.AsTime().IsZero() {
		// If the time field is not set, use the blob's last modified time
		currLog.Time = AzureLogTime(blob.LastModified)
	}

	blobNameResourceId := blob.ResourceId()
	currLog.blobResourceId = blobNameResourceId
	currLog.byteSize = originalSize
	currLog.raw = slices.Clone(logBytes)
	currLog.Container = blob.Container.Name
	currLog.Blob = blob.Name

	return currLog.ToLog(scrubber)
}

// isTruncatedJSON reports whether the line ended before the JSON value was complete. Besides "unexpected end of JSON
// input", up to Go 1.26 a cut inside a number, escape or literal is reported as an invalid character at the end of the input.
func isTruncatedJSON(err error, logBytes []byte) bool {
	if err.Error() == "unexpected end of JSON input" {
		return true
	}
	var syntaxErr *json.SyntaxError
	return errors.As(err, &syntaxErr) &&
		strings.HasPrefix(err.Error(), "invalid character ' '") &&
		syntaxErr.Offset >= int64(len(bytes.TrimRight(logBytes, " \t\r\n")))
}

// salvageAzureLog reads the timestamp from a line that is not valid JSON. Only a `time` that is the first key is
// used, so a nested `time` is never picked up. If it is missing or unparseable the time is left zero, and NewLog
// falls back to the blob's last modified time. The resource ID comes from the blob name, which is the same resource.
func salvageAzureLog(logBytes []byte) azureLog {
	var salvaged azureLog
	// Token reads one token at a time without validating the rest of the line.
	decoder := json.NewDecoder(bytes.NewReader(logBytes))
	if token, err := decoder.Token(); err != nil || token != json.Delim('{') {
		return salvaged
	}
	if key, err := decoder.Token(); err != nil || key != "time" {
		return salvaged
	}
	value, err := decoder.Token()
	if err != nil {
		return salvaged
	}
	if timeText, ok := value.(string); ok {
		if parsed, err := parseTime(timeText); err == nil {
			salvaged.Time = AzureLogTime(parsed)
		}
	}
	return salvaged
}

// RawLength returns the length of the original Azure log content.
func (l *Log) RawLength() int64 {
	return l.RawByteSize
}

// ScrubbedLength returns the length of the log content after it has been scrubbed for PII.
func (l *Log) ScrubbedLength() int64 {
	return l.ScrubbedByteSize
}

// Validate checks if the log is valid to send to Datadog.
func (l *Log) Validate(now customtime.Now, logger *log.Entry) bool {
	return validateLog(l.ResourceId, l.ScrubbedByteSize, l.Time, now, logger)
}

type AzureLogTime time.Time

func (t *AzureLogTime) UnmarshalJSON(data []byte) error {
	parsedTime, err := parseTime(string(data))
	if err != nil {
		return err
	}

	*t = AzureLogTime(parsedTime)
	return nil
}

func (t AzureLogTime) AsTime() time.Time {
	return time.Time(t)
}

type azureLogLevel string

func (l *azureLogLevel) UnmarshalJSON(data []byte) error {
	var err error
	var s string
	err = json.Unmarshal(data, &s)
	if err == nil {
		*l = azureLogLevel(s)
		return nil
	}
	// In some cases, log level is an integer.
	var i int
	err = json.Unmarshal(data, &i)
	if err == nil {
		*l = azureLogLevel(strconv.Itoa(i))
		return nil
	}
	return err
}

type azureLog struct {
	raw                  []byte
	byteSize             int64
	Category             string `json:"category"`
	Container            string `json:"container"`
	Blob                 string `json:"blob"`
	ResourceIdLower      string `json:"resourceId,omitempty"`
	ResourceIdUpper      string `json:"ResourceId,omitempty"`
	ResourceIdUnderscore string `json:"_ResourceId,omitempty"`
	// resource ID from blob name, used as a backup
	blobResourceId string
	Time           AzureLogTime       `json:"time"`
	Level          azureLogLevel      `json:"level,omitempty"`
	Properties     azureLogProperties `json:"properties,omitempty"`
}

// azureLogProperties holds optional per-record fields. Azure sometimes emits
// properties as a JSON string rather than an object, so UnmarshalJSON ignores
// non-object values instead of returning an error.
type azureLogProperties struct {
	ContainerAppName string `json:"ContainerAppName,omitempty"`
}

func (p *azureLogProperties) UnmarshalJSON(data []byte) error {
	// Some log categories (e.g. FunctionApp) encode properties as a plain string.
	if len(data) > 0 && data[0] != '{' {
		return nil
	}
	type plain azureLogProperties
	return json.Unmarshal(data, (*plain)(p))
}

func (l *azureLog) ResourceId() *arm.ResourceID {
	for _, resourceId := range []string{l.ResourceIdLower, l.ResourceIdUpper, l.ResourceIdUnderscore, l.blobResourceId} {
		if r, err := arm.ParseResourceID(resourceId); err == nil {
			return r
		}
	}
	return nil
}

func (l *azureLog) ToLog(scrubber Scrubber) (*Log, error) {
	tags := append([]string(nil), DefaultTags...)

	var logSource string
	var resourceId string

	// Try to add additional tags, source, and resource ID
	if parsedId := l.ResourceId(); parsedId != nil {
		logSource = sourceTag(parsedId.ResourceType.String())
		resourceId = parsedId.String()
		tags = append(tags, tagsFromResourceId(parsedId)...)

		// Container App logs are emitted on the managed environment resource, so they
		// lack a per-app resource ID. Synthesize a per-app resource_id tag from log properties.
		// The format mirrors what serverless-init emits so both produce the same resource_id tag.
		// This keeps the serverless UI consistent across agent & log forwarder setups.
		if strings.EqualFold(parsedId.ResourceType.String(), managedEnvironmentsType) && l.Properties.ContainerAppName != "" {
			tags = append(tags, "resource_id:"+containerAppResourceId(parsedId, l.Properties.ContainerAppName))
		}
	}

	if l.Level == "" {
		l.Level = "Informational"
	}

	scrubbedLog := scrubber.Scrub(l.raw)
	scrubbedByteSize := len(scrubbedLog) + newlineBytes // need to account for scrubed and raw log size so cursors remain accurate

	return &Log{
		Content:          scrubbedLog,
		RawByteSize:      l.byteSize,
		ScrubbedByteSize: int64(scrubbedByteSize),
		Category:         l.Category,
		ResourceId:       resourceId,
		Service:          azureService,
		Source:           logSource,
		Time:             l.Time.AsTime(),
		Level:            string(l.Level),
		Tags:             tags,
		Container:        l.Container,
		Blob:             l.Blob,
	}, nil
}

// Active Directory (AD) logs are made up of numerous log categories,
// so parse out a few key fields and submit rest as generic JSON
type activeDirectoryLog map[string]json.RawMessage

const (
	azureActiveDirectorySource = "azure.activedirectory"
	userRiskEventsLogContainer = "insights-logs-userriskevents"
	riskyUsersLogContainer     = "insights-logs-riskyusers"
)

// These AD log containers have a `time` field that is not in standard RFC3339 format
var usaShortTimestampLogContainers = []string{userRiskEventsLogContainer, riskyUsersLogContainer}

func (adl *activeDirectoryLog) Bytes() ([]byte, error) {
	return json.Marshal(adl)
}

func (adl *activeDirectoryLog) ToLog(blob storage.Blob) (*Log, error) {
	logBytes, err := adl.Bytes()
	if err != nil {
		return nil, err
	}

	var logTime time.Time
	if slices.Contains(usaShortTimestampLogContainers, blob.Container.Name) {
		var timeString string
		value, ok := (*adl)["time"]
		if !ok {
			return nil, errors.New("'time' key is missing")
		}
		timeString = strings.Trim(string(value), "\"")

		logTime, err = parseTime(timeString)
		if err != nil {
			return nil, err
		}
	} else {
		err = json.Unmarshal((*adl)["time"], &logTime)
		if err != nil {
			return nil, err
		}
	}

	var category string
	value, ok := (*adl)["category"]
	if !ok {
		return nil, errors.New("'category' key is missing")
	}
	category = strings.Trim(string(value), "\"")

	var resourceId string
	value, ok = (*adl)["resourceId"]
	if !ok {
		return nil, errors.New("'resourceId' key is missing")
	}
	resourceId = strings.Trim(string(value), "\"")

	tenantIdFromResourceId := func(adResourceId string) (string, error) {
		// Sample active directory resource ID: /tenants/00000000-0000-0000-0000-000000000000/providers/Microsoft.aadiam
		// Don't use arm.ParseResourceID here because active directory is not an ARM resource

		trimmed := strings.Trim(adResourceId, "/")
		parts := strings.Split(trimmed, "/")

		if len(parts) < 2 {
			return "", errors.New("unable to get tenant ID from AD resource ID")
		}

		if !strings.EqualFold(parts[0], "tenants") {
			return "", errors.New("unexpected resource ID - ID is tenant-scoped")
		}

		return parts[1], nil
	}

	tags := append([]string{"source:" + azureActiveDirectorySource}, DefaultTags...)
	tenantId, err := tenantIdFromResourceId(resourceId)
	if err != nil {
		return nil, err
	}

	tags = append(tags, "tenant_id:"+tenantId)

	return &Log{
		Time:       logTime,
		Category:   category,
		ResourceId: resourceId,
		Service:    azureService,
		Source:     azureActiveDirectorySource,
		Content:    logBytes,
		Container:  blob.Container.Name,
		Blob:       blob.Name,
		Level:      "Informational",
		Tags:       tags,
	}, nil
}

type flowEventRecord interface {
	ToLogs(blob storage.Blob) ([]*Log, error)
}

type flowEventRecords[T any] struct {
	Records []T `json:"records"`
}

type networkSecurityGroupFlowLog struct {
	Time          time.Time `json:"time"`
	SystemID      string    `json:"systemId"`
	MacAddress    string    `json:"macAddress"`
	Category      string    `json:"category"`
	ResourceID    string    `json:"resourceId"`
	OperationName string    `json:"operationName"`
	Properties    struct {
		Version int `json:"Version"`
		Flows   []struct {
			Rule  string `json:"rule"`
			Flows []struct {
				Mac        string   `json:"mac"`
				FlowTuples []string `json:"flowTuples"`
			} `json:"flows"`
		} `json:"flows"`
	} `json:"properties"`
}

func (l *networkSecurityGroupFlowLog) Bytes() ([]byte, error) {
	return json.Marshal(l)
}

func (l *networkSecurityGroupFlowLog) ToLog(blob storage.Blob) (*Log, error) {
	logBytes, err := l.Bytes()
	if err != nil {
		return nil, err
	}

	parsedId, err := arm.ParseResourceID(l.ResourceID)
	if err != nil && l.ResourceID != "" {
		return nil, err
	}

	tags := append([]string(nil), DefaultTags...)

	var logSource string
	if parsedId != nil {
		logSource = sourceTag(parsedId.ResourceType.String())
	}
	tags = append(tags, tagsFromResourceId(parsedId)...)

	return &Log{
		Time:       l.Time,
		Category:   l.Category,
		ResourceId: l.ResourceID,
		Service:    azureService,
		Source:     logSource,
		Content:    logBytes,
		Container:  blob.Container.Name,
		Blob:       blob.Name,
		Level:      "Informational",
		Tags:       tags,
	}, nil
}

func (l *networkSecurityGroupFlowLog) ToLogs(blob storage.Blob) ([]*Log, error) {
	if environment.Enabled(environment.SplitNSGFlowTuples) {
		split, err := l.toTupleLogs(blob)
		if err == nil && len(split) > 0 {
			return split, nil
		}
		if err != nil {
			log.WithError(err).Warn("Unable to split NSG flow record; forwarding bundled record")
		}
	}
	parsed, err := l.ToLog(blob)
	if err != nil {
		return nil, err
	}
	return []*Log{parsed}, nil
}

// NSG versions 1 and 2 differ from VNet, notably protocol and decision fields.
type nsgFlowTuple struct {
	Raw             string `json:"raw"`
	Time            int64  `json:"time"`
	SourceIP        string `json:"sourceIp"`
	DestinationIP   string `json:"destinationIp"`
	SourcePort      int64  `json:"sourcePort"`
	DestinationPort int64  `json:"destinationPort"`
	Protocol        string `json:"protocol"`
	Direction       string `json:"direction"`
	Decision        string `json:"decision"`
	State           string `json:"state,omitempty"`
	PacketsOut      *int64 `json:"packetsOut,omitempty"`
	BytesOut        *int64 `json:"bytesOut,omitempty"`
	PacketsIn       *int64 `json:"packetsIn,omitempty"`
	BytesIn         *int64 `json:"bytesIn,omitempty"`
}

func parseNSGFlowTuple(raw string, version int) (nsgFlowTuple, error) {
	parts := strings.Split(raw, ",")
	if (version == 1 && len(parts) != 8) || (version == 2 && len(parts) != 13) || (version != 1 && version != 2) {
		return nsgFlowTuple{}, fmt.Errorf("unsupported NSG flow tuple version %d or field count %d", version, len(parts))
	}
	parse := func(value string) (int64, error) { return strconv.ParseInt(value, 10, 64) }
	flowTime, err := parse(parts[0])
	if err != nil {
		return nsgFlowTuple{}, err
	}
	sourcePort, err := parse(parts[3])
	if err != nil {
		return nsgFlowTuple{}, err
	}
	destinationPort, err := parse(parts[4])
	if err != nil {
		return nsgFlowTuple{}, err
	}
	tuple := nsgFlowTuple{Raw: raw, Time: flowTime, SourceIP: parts[1], DestinationIP: parts[2],
		SourcePort: sourcePort, DestinationPort: destinationPort, Protocol: parts[5],
		Direction: parts[6], Decision: parts[7]}
	if version == 2 {
		tuple.State = parts[8]
		counters := []**int64{&tuple.PacketsOut, &tuple.BytesOut, &tuple.PacketsIn, &tuple.BytesIn}
		for i, target := range counters {
			if parts[9+i] == "" {
				continue
			}
			value, err := parse(parts[9+i])
			if err != nil {
				return nsgFlowTuple{}, err
			}
			*target = &value
		}
	}
	return tuple, nil
}

func (l *networkSecurityGroupFlowLog) toTupleLogs(blob storage.Blob) ([]*Log, error) {
	base, err := l.ToLog(blob)
	if err != nil {
		return nil, err
	}
	var result []*Log
	for _, group := range l.Properties.Flows {
		for _, nic := range group.Flows {
			for _, raw := range nic.FlowTuples {
				tuple, err := parseNSGFlowTuple(raw, l.Properties.Version)
				if err != nil {
					return nil, err
				}
				content, err := json.Marshal(struct {
					Time          time.Time    `json:"time"`
					SystemID      string       `json:"systemId"`
					MacAddress    string       `json:"macAddress"`
					Category      string       `json:"category"`
					ResourceID    string       `json:"resourceId"`
					OperationName string       `json:"operationName"`
					Version       int          `json:"flowLogVersion"`
					Rule          string       `json:"rule"`
					Flow          nsgFlowTuple `json:"flow"`
				}{l.Time, l.SystemID, nic.Mac, l.Category, l.ResourceID, l.OperationName, l.Properties.Version, group.Rule, tuple})
				if err != nil {
					return nil, err
				}
				item := *base
				item.Content = content
				item.Tags = append(slices.Clone(base.Tags), "nsg_flow_split:true")
				result = append(result, &item)
			}
		}
	}
	return result, nil
}

type vnetFlowEventLog struct {
	Time              time.Time `json:"time"`
	FlowLogGUID       string    `json:"flowLogGUID"`
	MacAddress        string    `json:"macAddress"`
	Category          string    `json:"category"`
	FlowLogResourceID string    `json:"flowLogResourceID"`
	TargetResourceID  string    `json:"targetResourceID"`
	FlowLogVersion    int       `json:"flowLogVersion"`
	OperationName     string    `json:"operationName"`
	FlowRecords       struct {
		Flows []struct {
			AclID      string `json:"aclID"`
			FlowGroups []struct {
				Rule       string   `json:"rule"`
				FlowTuples []string `json:"flowTuples"`
			} `json:"flowGroups"`
		} `json:"flows"`
	} `json:"flowRecords"`
}

func (l *vnetFlowEventLog) Bytes() ([]byte, error) {
	return json.Marshal(l)
}

// ToLog preserves the existing VNet flow event shape for installations that
// have not opted into connection-level events.
func (l *vnetFlowEventLog) ToLog(blob storage.Blob) (*Log, error) {
	logBytes, err := l.Bytes()
	if err != nil {
		return nil, err
	}

	parsedId, err := arm.ParseResourceID(l.FlowLogResourceID)
	if err != nil && l.FlowLogResourceID != "" {
		return nil, err
	}

	tags := append([]string(nil), DefaultTags...)

	var logSource string
	if parsedId != nil {
		logSource = sourceTag(parsedId.ResourceType.String())
	}
	tags = append(tags, tagsFromResourceId(parsedId)...)

	return &Log{
		Time:       l.Time,
		Category:   l.Category,
		ResourceId: l.FlowLogResourceID,
		Service:    azureService,
		Source:     logSource,
		Content:    logBytes,
		Container:  blob.Container.Name,
		Blob:       blob.Name,
		Level:      "Informational",
		Tags:       tags,
	}, nil
}

type vnetFlowTuple struct {
	Raw             string `json:"raw"`
	Time            int64  `json:"time"`
	SourceIP        string `json:"sourceIp"`
	DestinationIP   string `json:"destinationIp"`
	SourcePort      int64  `json:"sourcePort"`
	DestinationPort int64  `json:"destinationPort"`
	Protocol        int64  `json:"protocol"`
	Direction       string `json:"direction"`
	State           string `json:"state"`
	Encryption      string `json:"encryption"`
	PacketsOut      *int64 `json:"packetsOut,omitempty"`
	BytesOut        *int64 `json:"bytesOut,omitempty"`
	PacketsIn       *int64 `json:"packetsIn,omitempty"`
	BytesIn         *int64 `json:"bytesIn,omitempty"`
}

type flattenedVnetFlowLog struct {
	Time              time.Time     `json:"time"`
	FlowLogGUID       string        `json:"flowLogGUID"`
	MacAddress        string        `json:"macAddress"`
	Category          string        `json:"category"`
	FlowLogResourceID string        `json:"flowLogResourceID"`
	TargetResourceID  string        `json:"targetResourceID"`
	FlowLogVersion    int           `json:"flowLogVersion"`
	OperationName     string        `json:"operationName"`
	AclID             string        `json:"aclID"`
	Rule              string        `json:"rule"`
	Flow              vnetFlowTuple `json:"flow"`
}

func parseVnetFlowTuple(raw string) (vnetFlowTuple, error) {
	parts := strings.Split(raw, ",")
	if len(parts) != 13 {
		return vnetFlowTuple{}, fmt.Errorf("invalid VNet flow tuple: expected 13 fields, got %d", len(parts))
	}

	parseNumber := func(name, value string) (int64, error) {
		parsed, err := strconv.ParseInt(value, 10, 64)
		if err != nil {
			return 0, fmt.Errorf("invalid VNet flow tuple %s: %w", name, err)
		}
		return parsed, nil
	}
	parseOptionalNumber := func(name, value string) (*int64, error) {
		if value == "" {
			return nil, nil
		}
		parsed, err := parseNumber(name, value)
		if err != nil {
			return nil, err
		}
		return &parsed, nil
	}

	flowTime, err := parseNumber("time", parts[0])
	if err != nil {
		return vnetFlowTuple{}, err
	}
	sourcePort, err := parseNumber("source port", parts[3])
	if err != nil {
		return vnetFlowTuple{}, err
	}
	destinationPort, err := parseNumber("destination port", parts[4])
	if err != nil {
		return vnetFlowTuple{}, err
	}
	protocol, err := parseNumber("protocol", parts[5])
	if err != nil {
		return vnetFlowTuple{}, err
	}
	packetsOut, err := parseOptionalNumber("packets out", parts[9])
	if err != nil {
		return vnetFlowTuple{}, err
	}
	bytesOut, err := parseOptionalNumber("bytes out", parts[10])
	if err != nil {
		return vnetFlowTuple{}, err
	}
	packetsIn, err := parseOptionalNumber("packets in", parts[11])
	if err != nil {
		return vnetFlowTuple{}, err
	}
	bytesIn, err := parseOptionalNumber("bytes in", parts[12])
	if err != nil {
		return vnetFlowTuple{}, err
	}

	return vnetFlowTuple{
		Raw:             raw,
		Time:            flowTime,
		SourceIP:        parts[1],
		DestinationIP:   parts[2],
		SourcePort:      sourcePort,
		DestinationPort: destinationPort,
		Protocol:        protocol,
		Direction:       parts[6],
		State:           parts[7],
		Encryption:      parts[8],
		PacketsOut:      packetsOut,
		BytesOut:        bytesOut,
		PacketsIn:       packetsIn,
		BytesIn:         bytesIn,
	}, nil
}

func (l *vnetFlowEventLog) ToTupleLogs(blob storage.Blob) ([]*Log, error) {
	parsedId, err := arm.ParseResourceID(l.FlowLogResourceID)
	if err != nil && l.FlowLogResourceID != "" {
		return nil, err
	}

	tags := append([]string(nil), DefaultTags...)
	tags = append(tags, "vnet_flow_split:true")

	var logSource string
	if parsedId != nil {
		logSource = sourceTag(parsedId.ResourceType.String())
	}
	tags = append(tags, tagsFromResourceId(parsedId)...)

	var logs []*Log
	for _, flow := range l.FlowRecords.Flows {
		for _, group := range flow.FlowGroups {
			for _, rawTuple := range group.FlowTuples {
				tuple, err := parseVnetFlowTuple(rawTuple)
				if err != nil {
					return nil, err
				}
				content, err := json.Marshal(flattenedVnetFlowLog{
					Time:              l.Time,
					FlowLogGUID:       l.FlowLogGUID,
					MacAddress:        l.MacAddress,
					Category:          l.Category,
					FlowLogResourceID: l.FlowLogResourceID,
					TargetResourceID:  l.TargetResourceID,
					FlowLogVersion:    l.FlowLogVersion,
					OperationName:     l.OperationName,
					AclID:             flow.AclID,
					Rule:              group.Rule,
					Flow:              tuple,
				})
				if err != nil {
					return nil, err
				}
				logs = append(logs, &Log{
					Time:       l.Time,
					Category:   l.Category,
					ResourceId: l.FlowLogResourceID,
					Service:    azureService,
					Source:     logSource,
					Content:    content,
					Container:  blob.Container.Name,
					Blob:       blob.Name,
					Level:      "Informational",
					Tags:       slices.Clone(tags),
				})
			}
		}
	}
	if len(logs) == 0 {
		// Preserve empty parent records and their byte accounting.
		original, err := l.ToLog(blob)
		if err != nil {
			return nil, err
		}
		return []*Log{original}, nil
	}
	return logs, nil
}

func (l *vnetFlowEventLog) ToLogs(blob storage.Blob) ([]*Log, error) {
	if environment.Enabled(environment.SplitVnetFlowTuples) {
		split, err := l.ToTupleLogs(blob)
		if err == nil {
			return split, nil
		}
		// Keep the complete, already-scrubbed parent instead of getting stuck
		// on an unsupported or malformed tuple. This is not a split event.
		log.WithError(err).Warn("Unable to split VNet flow record; forwarding bundled record")
		rawLog, fallbackErr := l.ToLog(blob)
		if fallbackErr != nil {
			return nil, fallbackErr
		}
		return []*Log{rawLog}, nil
	}

	rawLog, err := l.ToLog(blob)
	if err != nil {
		return nil, err
	}
	return []*Log{rawLog}, nil
}
