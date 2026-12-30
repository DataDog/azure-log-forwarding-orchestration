// Unless explicitly stated otherwise all files in this repository are licensed under the Apache-2 License.
// This product includes software developed at Datadog (https://www.datadoghq.com/) Copyright 2026 Datadog, Inc.

package main

import (
	"bytes"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/DataDog/azure-log-forwarding-orchestration/forwarder/internal/cursor"
)

// TestBlankLines runs every line parser over blobs that contain blank lines. A
// blank line is not a log, so it must not stop the run or report an error, and
// the cursor must still move past it.
func TestBlankLines(t *testing.T) {
	for _, c := range integrityLineCases(t) {
		t.Run(string(c.family)+"/"+c.name, func(t *testing.T) {
			c.setup(t)
			first, second := c.marked(t, "first", 0), c.marked(t, "second", 1)
			expected := append(integrityExpectedMessages(t, c, first), integrityExpectedMessages(t, c, second)...)

			for name, blank := range map[string]string{
				"empty":           "\n",
				"carriage return": "\r\n",
				"spaces and tabs": " \t \n",
				"several":         "\n\r\n  \n\t\n",
			} {
				t.Run(name, func(t *testing.T) {
					// Blank lines before, between and after the logs. The last one has no newline.
					data := bytes.Join([][]byte{[]byte(blank), first, []byte("\n" + blank), second, []byte("\n" + blank + "  ")}, nil)
					checkpoints := cursor.New(nil)
					blob := c.blob()

					messages, err := forwardIntegrityBlob(t, c, data, checkpoints, 0, blob)

					require.NoError(t, err)
					assertIntegrityMessages(t, messages, expected, expected)
					require.Equal(t, int64(len(data)), checkpoints.Get(blob.Container.Name, blob.Name))

					t.Run("logs appended after blank lines", func(t *testing.T) {
						initial := bytes.Join([][]byte{first, []byte("\n" + blank + "  ")}, nil)
						checkpoints := cursor.New(nil)
						blob := c.blob()

						messages, err := forwardIntegrityBlob(t, c, initial, checkpoints, 0, blob)
						require.NoError(t, err)
						firstMessages := integrityExpectedMessages(t, c, first)
						assertIntegrityMessages(t, messages, firstMessages, firstMessages)
						start := checkpoints.Get(blob.Container.Name, blob.Name)
						require.Equal(t, int64(len(initial)), start)

						full := bytes.Join([][]byte{initial, second, nil}, []byte("\n"))
						messages, err = forwardIntegrityBlob(t, c, full, checkpoints, start, blob)
						require.NoError(t, err)
						secondMessages := integrityExpectedMessages(t, c, second)
						assertIntegrityMessages(t, messages, secondMessages, secondMessages)
						require.Equal(t, int64(len(full)), checkpoints.Get(blob.Container.Name, blob.Name))
					})
				})
			}

			// Azure can write a log before its newline. The first run then stops
			// right before the newline, and the next run starts with a blank line.
			t.Run("newline written after the log", func(t *testing.T) {
				full := bytes.Join([][]byte{first, second, nil}, []byte("\n"))
				checkpoints := cursor.New(nil)
				blob := c.blob()

				messages, err := forwardIntegrityBlob(t, c, full[:len(first)], checkpoints, 0, blob)
				require.NoError(t, err)
				firstMessages := integrityExpectedMessages(t, c, first)
				assertIntegrityMessages(t, messages, firstMessages, firstMessages)

				messages, err = forwardIntegrityBlob(t, c, full, checkpoints, int64(len(first)), blob)
				require.NoError(t, err)
				secondMessages := integrityExpectedMessages(t, c, second)
				assertIntegrityMessages(t, messages, secondMessages, secondMessages)
				require.Equal(t, int64(len(full)), checkpoints.Get(blob.Container.Name, blob.Name))
			})

			t.Run("malformed line after a blank line is still an error", func(t *testing.T) {
				data := bytes.Join([][]byte{first, nil, []byte(`{"broken":!}`), nil}, []byte("\n"))
				_, err := forwardIntegrityBlob(t, c, data, cursor.New(nil), 0, c.blob())
				require.Error(t, err)
			})
		})
	}
}
