// Copyright The OpenTelemetry Authors
// SPDX-License-Identifier: Apache-2.0

package queuestorage

import (
	"testing"

	"github.com/stretchr/testify/assert"
)

func TestValidateMaxOpenSegments(t *testing.T) {
	for _, tc := range []struct {
		maxOpen int
		wantErr bool
	}{
		{0, false},
		{2, false},
		{10, false},
		{1, true},
		{-1, true},
	} {
		cfg := &Config{Directory: t.TempDir(), SegmentSize: defaultSegmentSize, MaxOpenSegments: tc.maxOpen}
		err := cfg.Validate()
		if tc.wantErr {
			assert.Error(t, err, "max_open_segments=%d", tc.maxOpen)
		} else {
			assert.NoError(t, err, "max_open_segments=%d", tc.maxOpen)
		}
	}
	assert.Equal(t, 0, createDefaultConfig().(*Config).MaxOpenSegments)
}
