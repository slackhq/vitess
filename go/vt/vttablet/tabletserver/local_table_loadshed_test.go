/*
Copyright 2026 The Vitess Authors.

Licensed under the Apache License, Version 2.0 (the "License");
you may not use this file except in compliance with the License.
You may obtain a copy of the License at

    http://www.apache.org/licenses/LICENSE-2.0

Unless required by applicable law or agreed to in writing, software
distributed under the License is distributed on an "AS IS" BASIS,
WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
See the License for the specific language governing permissions and
limitations under the License.
*/

package tabletserver

import (
	"testing"

	"github.com/stretchr/testify/assert"

	querypb "vitess.io/vitess/go/vt/proto/query"
	"vitess.io/vitess/go/vt/vttablet/tabletserver/loadshed"
	"vitess.io/vitess/go/vt/vttablet/tabletserver/planbuilder"
	"vitess.io/vitess/go/vt/vttablet/tabletserver/tabletenv"
)

func TestGetConnPriority(t *testing.T) {
	qre := &QueryExecutor{
		options: &querypb.ExecuteOptions{Priority: "17"},
		tsv: &TabletServer{
			config: &tabletenv.TabletConfig{LoadshedOltpReadDefaultPriority: 100},
		},
	}

	qre.plan = &TabletPlan{Plan: &planbuilder.Plan{UsesOnlyLocalTables: true}}
	assert.Equal(t, 17, qre.getConnPriority())

	qre.plan = &TabletPlan{Plan: &planbuilder.Plan{UsesOnlyLocalTables: false}}
	qre.options.Priority = "invalid"
	logger := newTestLogger()
	t.Cleanup(logger.Close)
	assert.Equal(t, loadshed.PriorityUndroppable, qre.getConnPriority())
	assert.Empty(t, logger.getLogs())
}

func TestGetStreamConnPriority(t *testing.T) {
	qre := &QueryExecutor{
		options: &querypb.ExecuteOptions{Priority: "17"},
		tsv: &TabletServer{
			config: &tabletenv.TabletConfig{LoadshedOlapReadDefaultPriority: 100},
		},
	}

	qre.plan = &TabletPlan{Plan: &planbuilder.Plan{UsesOnlyLocalTables: true}}
	assert.Equal(t, 17, qre.getStreamConnPriority())

	qre.options.Priority = "invalid"
	logger := newTestLogger()
	t.Cleanup(logger.Close)

	qre.plan = &TabletPlan{Plan: &planbuilder.Plan{UsesOnlyLocalTables: false}}
	assert.Equal(t, loadshed.PriorityUndroppable, qre.getStreamConnPriority())

	qre.plan = nil
	assert.Equal(t, loadshed.PriorityUndroppable, qre.getStreamConnPriority())
	assert.Empty(t, logger.getLogs())
}
