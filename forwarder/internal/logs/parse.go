// Unless explicitly stated otherwise all files in this repository are licensed under the Apache-2 License.

// This product includes software developed at Datadog (https://www.datadoghq.com/) Copyright 2025 Datadog, Inc.

package logs

import (
	// stdlib
	"bufio"
	"encoding/json"
	"errors"
	"io"
	"iter"
	"slices"

	// 3p
	"github.com/dop251/goja/parser"

	// project
	"github.com/DataDog/azure-log-forwarding-orchestration/forwarder/internal/storage"
)

// ordered list of parsers, the first parser that returns true will be used
var parsers = []Parser{FlowEventParser{}, FunctionAppParser{}, ActiveDirectoryParser{}, AzureLogParser{}}

// ParsedLogResponse is the response type for parsers
type ParsedLogResponse struct {
	ParsedLog *Log
	Err       error
}

// Parser is an interface for parsing logs.
type Parser interface {
	Parse(scanner *bufio.Scanner, blob storage.Blob, piiScrubber Scrubber) iter.Seq[ParsedLogResponse]
	Valid(blob storage.Blob) bool
}

// FlowEventParser is a parser for flow events - vnet flow events and network security group flow events.
type FlowEventParser struct{}

func unmarshalFlowEventRecords[T any](bytes []byte) (*flowEventRecords[T], error) {
	var flowEventRecords flowEventRecords[T]
	err := json.Unmarshal(bytes, &flowEventRecords)
	return &flowEventRecords, err
}

func processFlowEventRecords[T flowEventRecord](flowEventRecords *flowEventRecords[T], blob storage.Blob, originalSize int, scrubbedSize int, piiScrubber Scrubber, yield func(ParsedLogResponse) bool) bool {
	var parsedLogs []*Log
	for _, flowEventLog := range flowEventRecords.Records {
		logs, err := flowEventLog.ToLogs(blob)
		if err != nil {
			yield(ParsedLogResponse{Err: err})
			return false
		}
		parsedLogs = append(parsedLogs, logs...)
	}
	distributeLogByteSizes(parsedLogs, int64(originalSize), int64(scrubbedSize))
	for _, parsed := range parsedLogs {
		if !yield(ParsedLogResponse{ParsedLog: parsed}) {
			return false
		}
	}
	return true
}

func distributeLogByteSizes(logs []*Log, rawByteSize, scrubbedByteSize int64) {
	if len(logs) == 0 {
		return
	}
	count := int64(len(logs))
	for index, log := range logs {
		log.RawByteSize = rawByteSize / count
		if int64(index) < rawByteSize%count {
			log.RawByteSize++
		}
		log.ScrubbedByteSize = scrubbedByteSize / count
		if int64(index) < scrubbedByteSize%count {
			log.ScrubbedByteSize++
		}
	}
}

// Parse reads logs from a reader and parses them into Log objects.
func (f FlowEventParser) Parse(scanner *bufio.Scanner, blob storage.Blob, piiScrubber Scrubber) iter.Seq[ParsedLogResponse] {
	return func(yield func(ParsedLogResponse) bool) {
		for scanner.Scan() {
			currBytes := scanner.Bytes()
			originalSize := len(currBytes)
			scrubbedBytes := piiScrubber.Scrub(currBytes)
			scrubbedSize := len(scrubbedBytes)
			response := ParsedLogResponse{}

			switch blob.Container.Name {
			case NetworkSecurityGroupFlowEventContainer:
				networkSecGroupRecords, err := unmarshalFlowEventRecords[*networkSecurityGroupFlowLog](scrubbedBytes)
				if err != nil {
					response.Err = err
					yield(response)
					return
				}
				processFlowEventRecords[*networkSecurityGroupFlowLog](networkSecGroupRecords, blob, originalSize, scrubbedSize, piiScrubber, yield)
			case VnetFlowEventContainer:
				vnetFlowRecords, err := unmarshalFlowEventRecords[*vnetFlowEventLog](scrubbedBytes)
				if err != nil {
					response.Err = err
					yield(response)
					return
				}
				processFlowEventRecords[*vnetFlowEventLog](vnetFlowRecords, blob, originalSize, scrubbedSize, piiScrubber, yield)
			default:
				response.Err = errors.New("no parser found for log type" + blob.Container.Name)
				yield(response)
				return
			}
		}
	}
}

const (
	NetworkSecurityGroupFlowEventContainer = "insights-logs-networksecuritygroupflowevent"
	VnetFlowEventContainer                 = "insights-logs-flowlogflowevent"
)

var flowEventContainers = []string{VnetFlowEventContainer, NetworkSecurityGroupFlowEventContainer}

// Valid checks if the blob is in a flow event container.
func (f FlowEventParser) Valid(blob storage.Blob) bool {
	return slices.Contains(flowEventContainers, blob.Container.Name)
}

type FunctionAppParser struct{}

func (f FunctionAppParser) Parse(scanner *bufio.Scanner, blob storage.Blob, piiScrubber Scrubber) iter.Seq[ParsedLogResponse] {
	return func(yield func(ParsedLogResponse) bool) {
		for scanner.Scan() {
			currBytes := scanner.Bytes()
			originalSize := len(currBytes)

			parsedBytes, err := BytesFromJavaScriptObject(currBytes)
			response := ParsedLogResponse{}
			if err != nil {
				if errors.As(err, &parser.ErrorList{}) || errors.As(err, &parser.Error{}) {
					response.Err = errors.Join(ErrUnexpectedToken, err)
					yield(response)
					return
				}
				response.Err = err
				yield(response)
				return
			}

			scrubbedBytes := piiScrubber.Scrub(parsedBytes)
			currLog, err := NewLog(scrubbedBytes, blob, piiScrubber, int64(originalSize))
			if err != nil {
				response.Err = err
				yield(response)
				return
			}

			// Note that function apps with a domain name set produce logs that do not have parsable resource IDs that
			// we can get a log source from. Set it explicitly.
			if len(currLog.Source) == 0 {
				currLog.Source = functionAppSource
				currLog.Tags = append(currLog.Tags, "source:"+functionAppSource)
			}

			currLog.RawByteSize = int64(originalSize)
			response.ParsedLog = currLog
			if !yield(response) {
				return
			}
		}
	}
}

// Valid checks if the blob is in a function app container.
func (f FunctionAppParser) Valid(blob storage.Blob) bool {
	return blob.Container.Name == functionAppContainer
}

type ActiveDirectoryParser struct{}

// TODO Support all AD log containers: https://datadoghq.atlassian.net/browse/AZINTS-3430
var activeDirectoryContainers = []string{
	"insights-logs-auditlogs",
	"insights-logs-signinlogs",
	"insights-logs-noninteractiveusersigninlogs",
	"insights-logs-serviceprincipalsigninlogs",
	"insights-logs-microsoftserviceprincipalsigninlogs",
	"insights-logs-managedidentitysigninlogs",
	"insights-logs-riskyusers",
	"insights-logs-userriskevents",
	"insights-logs-microsoftgraphactivitylogs",
}

func (a ActiveDirectoryParser) Parse(scanner *bufio.Scanner, blob storage.Blob, piiScrubber Scrubber) iter.Seq[ParsedLogResponse] {
	return func(yield func(response ParsedLogResponse) bool) {
		for scanner.Scan() {
			currBytes := scanner.Bytes()
			originalSize := len(currBytes)
			scrubbedBytes := piiScrubber.Scrub(currBytes)

			var activeDirectoryLog activeDirectoryLog
			response := ParsedLogResponse{}
			err := json.Unmarshal(scrubbedBytes, &activeDirectoryLog)
			if err != nil {
				response.Err = err
				yield(response)
				return
			}
			currLog, err := activeDirectoryLog.ToLog(blob)

			if err != nil {
				response.Err = err
				yield(response)
				return
			}

			currLog.RawByteSize = int64(originalSize)
			currLog.ScrubbedByteSize = int64(len(scrubbedBytes))

			response.ParsedLog = currLog
			if !yield(response) {
				return
			}
		}
	}
}

func (a ActiveDirectoryParser) Valid(blob storage.Blob) bool {
	return slices.Contains(activeDirectoryContainers, blob.Container.Name)
}

type AzureLogParser struct{}

func (a AzureLogParser) Parse(scanner *bufio.Scanner, blob storage.Blob, piiScrubber Scrubber) iter.Seq[ParsedLogResponse] {
	return func(yield func(response ParsedLogResponse) bool) {
		for scanner.Scan() {
			currBytes := scanner.Bytes()
			originalSize := len(currBytes)
			currLog, err := NewLog(currBytes, blob, piiScrubber, int64(originalSize))
			response := ParsedLogResponse{}
			if err != nil {
				response.Err = err
				yield(response)
				return
			}
			response.ParsedLog = currLog
			if !yield(response) {
				return
			}
		}
	}
}

// Valid is always true for AzureLogParser.
func (a AzureLogParser) Valid(blob storage.Blob) bool {
	return true
}

// Parse reads logs from a reader and parses them into Log objects.
// It returns a sequence of ParsedLogResponse, a pointer to the number of bytes
// that are safe to checkpoint, and an error if any.
//
// Azure appends to blobs while the forwarder is reading them, so a downloaded
// range can end in the middle of a line that Azure is still writing. The
// scanner therefore holds back a final line that lacks its newline when the
// line parser for the blob family would reject it: those bytes are neither
// yielded nor counted, the caller checkpoints the cursor at the start of the
// incomplete line, and the next run re-reads the line whole once Azure has
// finished appending it. A final line the parser would accept (a complete
// record whose writer simply has not flushed the newline yet) is forwarded
// immediately. A blob that never grows again is bounded by the storage
// look-back window.
//
// Flow-event blobs are exempt: they grow inside a JSON array rather than by
// appending whole lines, and their growth is handled by per-record
// checkpoints in ParseFlowEvents.
func Parse(reader io.ReadCloser, blob storage.Blob, piiScrubber Scrubber) (iter.Seq[ParsedLogResponse], *int, error) {
	var totalBytes int
	var completeBytes int
	// tailIsForwardable reports whether an unterminated final line holds a
	// record the family parser accepts (and may therefore be forwarded), or
	// must be held back as possibly mid-write. nil means always forward.
	var tailIsForwardable func(line []byte) bool
	var selected Parser
	for _, parser := range parsers {
		if !parser.Valid(blob) {
			continue
		}
		selected = parser
		switch parser.(type) {
		case FlowEventParser:
			// Flow blobs are never read through Parse in production; keep the
			// legacy behavior for direct Parse calls.
			tailIsForwardable = func([]byte) bool { return true }
		case FunctionAppParser:
			tailIsForwardable = func(line []byte) bool {
				_, err := BytesFromJavaScriptObject(line)
				return err == nil
			}
		default:
			// AzureLogParser and ActiveDirectoryParser lines are JSON when the
			// blob is; raw text (.txt) lines are forwarded as-is.
			if blob.IsJson() {
				tailIsForwardable = json.Valid
			} else {
				tailIsForwardable = func([]byte) bool { return true }
			}
		}
		break
	}

	scanLines := func(data []byte, atEOF bool) (advance int, token []byte, err error) {
		currAdvance, token, err := bufio.ScanLines(data, atEOF)
		if err == nil && atEOF && currAdvance == len(data) && len(data) > 0 && data[len(data)-1] != '\n' {
			// The final line is unterminated: Azure may still be appending to it.
			if tailIsForwardable == nil || !tailIsForwardable(data) {
				// Do not yield it and do not count it; the next run re-reads it whole.
				return 0, nil, nil
			}
			// A complete record without its newline yet: forward it and count it.
			completeBytes += currAdvance
			totalBytes += currAdvance
			return currAdvance, token, err
		}
		if currAdvance > 0 && currAdvance <= len(data) && data[currAdvance-1] == '\n' {
			completeBytes += currAdvance
		}
		totalBytes += currAdvance
		return currAdvance, token, err
	}

	scanner := bufio.NewScanner(reader)
	scanner.Split(scanLines)

	// set buffer size so we can process logs bigger than 65kb
	buffer := make([]byte, initialBufferSize)
	scanner.Buffer(buffer, maxBufferSize)
	if tailIsForwardable == nil {
		return nil, &totalBytes, errors.New("no parser found for blob")
	}
	return selected.Parse(scanner, blob, piiScrubber), &completeBytes, nil
}
