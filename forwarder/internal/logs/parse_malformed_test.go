// Unless explicitly stated otherwise all files in this repository are licensed under the Apache-2 License.
// This product includes software developed at Datadog (https://www.datadoghq.com/) Copyright 2026 Datadog, Inc.

package logs_test

import (
	"bytes"
	"io"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/DataDog/azure-log-forwarding-orchestration/forwarder/internal/logs"
)

const (
	malformedResourceId = "/subscriptions/0B62A232-B8DB-4380-9DA6-640F7272ED6D/resourceGroups/RG/providers/Microsoft.Network/applicationGateways/AGW1"
	malformedContainer  = "insights-logs-applicationgatewayaccesslog"
	malformedGoodLine   = `{"time":"2026-12-02T15:00:01Z","resourceId":"` + malformedResourceId + `","category":"ApplicationGatewayAccessLog","properties":{"httpStatus":200}}`
)

var malformedBlobLastModified = time.Date(2026, 12, 2, 15, 59, 0, 0, time.UTC)

type passthroughScrubber struct{}

func (passthroughScrubber) Scrub(b []byte) []byte { return b }

// parseMalformed parses data the way getLogs does. It returns the logs, the first error, and the number of bytes the
// cursor would advance.
func parseMalformed(t testing.TB, data []byte) (parsed []*logs.Log, parseErr error, totalBytes int) {
	t.Helper()
	blob := newBlob(malformedResourceId, malformedContainer)
	blob.LastModified = malformedBlobLastModified
	iter, total, err := logs.Parse(io.NopCloser(bytes.NewReader(data)), blob, passthroughScrubber{})
	require.NoError(t, err)
	for response := range iter {
		if response.Err != nil {
			return parsed, response.Err, *total
		}
		parsed = append(parsed, response.ParsedLog)
	}
	return parsed, nil, *total
}

type malformedOutcome int

const (
	// forwardedRaw: not valid JSON, forwarded as-is
	forwardedRaw malformedOutcome = iota
	// forwardedParsed: valid JSON (or has a decodable prefix), forwarded
	forwardedParsed
	// skipped: blank, produces no log and does not end the run
	skipped
	// incomplete: ends the run with ErrIncompleteLogFile
	incomplete
)

var malformedCases = []struct {
	name    string
	line    string
	outcome malformedOutcome
}{
	{"unquoted base64 properties", `{"time":"2026-12-02T15:00:01Z","resourceId":"` + malformedResourceId + `","properties":eyJodHRwU3RhdHVzIjo1MDB9}`, forwardedParsed},
	{"whole-line base64", "eyJodHRwU3RhdHVzIjo1MDB9", forwardedRaw},
	{"UTF-8 BOM before valid JSON", "\xEF\xBB\xBF" + malformedGoodLine, forwardedRaw},
	{"NUL bytes", "\x00\x00\x00\x00", forwardedRaw},
	{"binary garbage", "\x89PNG\r\x1a\x8f\x03\x00\xff\xfe", forwardedRaw},
	{"invalid UTF-8 inside a JSON string", `{"time":"2026-12-02T15:00:01Z","properties":{"a":"` + "\xff\xfe" + `"}}`, forwardedParsed},
	{"lone surrogate escape", `{"properties":{"a":"\ud800"}}`, forwardedParsed},
	{"closing brace only", "}", forwardedRaw},
	{"empty array", "[]", forwardedParsed},
	{"null", "null", forwardedParsed},
	{"number", "123", forwardedParsed},
	{"string", `"str"`, forwardedParsed},
	{"empty object", "{}", forwardedParsed},
	{"two objects on one line", `{"a":1}{"b":2}`, forwardedRaw},
	{"trailing garbage after a valid log", malformedGoodLine + " trailing", forwardedRaw},
	{"null time", `{"time":null}`, forwardedParsed},
	{"unparseable time", `{"time":"yesterday","properties":{"a":1}}`, forwardedParsed},
	{"oversized number", `{"time":"2026-12-02T15:00:01Z","properties":` + strings.Repeat("9", 400) + `}`, forwardedParsed},
	{"100k nested arrays, unterminated", strings.Repeat("[", 100_000), forwardedRaw},
	{"5k nested objects, unterminated", strings.Repeat(`{"a":`, 5_000), incomplete},
	{"tab only", "\t", skipped},
	{"spaces only", "   ", skipped},
	{"open brace only", "{", incomplete},
	{"cut after a value", `{"time":"2026-12-02T15:00:01Z"`, incomplete},
	{"cut after a comma", `{"time":"2026-12-02T15:00:01Z",`, incomplete},
	{"cut inside a number", `{"n":-`, incomplete},
	{"cut inside an escape", `{"s":"\u00`, incomplete},
	{"cut inside a literal", `{"b":tr`, incomplete},
	{"cut inside a string", `{"time":"2026-12-02T15:0`, incomplete},
}

// Whatever a line looks like, the parser must not panic, must leave the cursor at the end of the data it read, and
// must only end the run for a truncated line.
func TestParseMalformedLines(t *testing.T) {
	t.Parallel()

	for _, tc := range malformedCases {
		t.Run(tc.name+" as the only line", func(t *testing.T) {
			t.Parallel()
			data := []byte(tc.line + "\n")

			parsed, err, total := parseMalformed(t, data)

			assert.Equal(t, len(data), total, "cursor must reach the end of the data")
			switch tc.outcome {
			case forwardedRaw, forwardedParsed:
				require.NoError(t, err)
				require.Len(t, parsed, 1)
				assert.NotEmpty(t, parsed[0].ResourceId)
				assert.False(t, parsed[0].Time.IsZero())
				if tc.outcome == forwardedRaw {
					assert.Equal(t, tc.line, string(parsed[0].Content))
				}
			case skipped:
				require.NoError(t, err)
				assert.Empty(t, parsed)
			case incomplete:
				require.ErrorIs(t, err, logs.ErrIncompleteLogFile)
				assert.Empty(t, parsed)
			}
		})

		t.Run(tc.name+" between valid lines", func(t *testing.T) {
			t.Parallel()
			data := []byte(malformedGoodLine + "\n" + tc.line + "\n" + malformedGoodLine + "\n")

			parsed, err, total := parseMalformed(t, data)

			switch tc.outcome {
			case forwardedRaw, forwardedParsed:
				require.NoError(t, err)
				assert.Len(t, parsed, 3, "the lines on both sides must be forwarded")
				assert.Equal(t, len(data), total)
			case skipped:
				require.NoError(t, err)
				assert.Len(t, parsed, 2)
				assert.Equal(t, len(data), total)
			case incomplete:
				// A line that looks cut off in the middle of a blob still ends the run. Known limitation.
				require.ErrorIs(t, err, logs.ErrIncompleteLogFile)
				assert.Len(t, parsed, 1)
			}
		})
	}
}

// A blob where most lines are garbage is still read in a single run and never ends it early.
func TestParseMostlyMalformedBlob(t *testing.T) {
	t.Parallel()

	var builder strings.Builder
	var want int
	for i := range 2000 {
		switch i % 4 {
		case 0:
			builder.WriteString(malformedGoodLine)
		case 1:
			builder.WriteString("\x00\x01\x02")
		case 2:
			builder.WriteString(`{"time":"2026-12-02T15:00:01Z","properties":eyJ}`)
		case 3:
			builder.WriteString("   ") // blank, skipped
			builder.WriteString("\n")
			continue
		}
		want++
		builder.WriteString("\n")
	}
	data := []byte(builder.String())

	parsed, err, total := parseMalformed(t, data)

	require.NoError(t, err)
	assert.Len(t, parsed, want)
	assert.Equal(t, len(data), total)
}

// Documents what happens when a run reads a half-written final line and the next run resumes from the cursor.
// The cursor already moves past the unterminated tail on main, so the half-written line itself is lost either way. With
// this change the tail that the next run reads is forwarded as a fragment where it used to fail and be dropped.
func TestParsePartialFinalLineAcrossRuns(t *testing.T) {
	t.Parallel()

	fullLine := `{"time":"2026-12-02T15:00:06Z","resourceId":"` + malformedResourceId + `","category":"ApplicationGatewayAccessLog","properties":{"httpStatus":500}}`
	firstRun := malformedGoodLine + "\n" + malformedGoodLine + "\n" + fullLine[:60]
	secondRun := malformedGoodLine + "\n" + malformedGoodLine + "\n" + fullLine + "\n" + malformedGoodLine + "\n"

	// first run reads the half-written line
	parsed, err, cursor := parseMalformed(t, []byte(firstRun))
	require.ErrorIs(t, err, logs.ErrIncompleteLogFile)
	assert.Len(t, parsed, 2)
	assert.Equal(t, len(firstRun), cursor)

	// second run starts from the cursor, in the middle of the line
	parsed, err, total := parseMalformed(t, []byte(secondRun[cursor:]))
	require.NoError(t, err, "the run must not end at the tail")
	assert.Equal(t, len(secondRun)-cursor, total)
	require.Len(t, parsed, 2)
	assert.Equal(t, fullLine[60:], string(parsed[0].Content), "the tail is forwarded as a fragment")
	assert.Equal(t, malformedGoodLine, string(parsed[1].Content), "the line after it arrives in the same run")
	for _, log := range parsed {
		assert.NotEqual(t, fullLine, string(log.Content), "the half-written line itself is not recovered")
	}
}

func FuzzParseMalformed(f *testing.F) {
	for _, tc := range malformedCases {
		f.Add([]byte(tc.line))
		f.Add([]byte(malformedGoodLine + "\n" + tc.line + "\n" + malformedGoodLine))
	}
	f.Add([]byte("\r\n\r\n"))
	f.Add([]byte(""))

	f.Fuzz(func(t *testing.T, data []byte) {
		parsed, err, total := parseMalformed(t, data)

		assert.LessOrEqual(t, total, len(data), "cursor must not pass the end of the data")
		assert.LessOrEqual(t, len(parsed), bytes.Count(data, []byte("\n"))+1)
		if err != nil {
			assert.ErrorIs(t, err, logs.ErrIncompleteLogFile, "only a truncated line may end the run")
		} else {
			assert.Equal(t, len(data), total, "a run that did not fail must read all of the data")
		}
		for _, log := range parsed {
			assert.NotEmpty(t, log.ResourceId)
			assert.False(t, log.Time.IsZero())
		}
	})
}
