// Licensed to the Apache Software Foundation (ASF) under one or more
// contributor license agreements.  See the NOTICE file distributed with
// this work for additional information regarding copyright ownership.
// The ASF licenses this file to You under the Apache License, Version 2.0
// (the "License"); you may not use this file except in compliance with
// the License.  You may obtain a copy of the License at
//
//	http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package sql

import (
	"context"
	"testing"

	"github.com/apache/spark-connect-go/spark/client"

	proto "github.com/apache/spark-connect-go/internal/generated"
	"github.com/apache/spark-connect-go/spark/mocks"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestGetSaveMode(t *testing.T) {
	mode, err := getSaveMode("")
	assert.Nil(t, err)
	assert.Equal(t, proto.WriteOperation_SAVE_MODE_UNSPECIFIED, mode)

	mode, err = getSaveMode("append")
	assert.Nil(t, err)
	assert.Equal(t, proto.WriteOperation_SAVE_MODE_APPEND, mode)

	mode, err = getSaveMode("Overwrite")
	assert.Nil(t, err)
	assert.Equal(t, proto.WriteOperation_SAVE_MODE_OVERWRITE, mode)

	mode, err = getSaveMode("ErrorIfExists")
	assert.Nil(t, err)
	assert.Equal(t, proto.WriteOperation_SAVE_MODE_ERROR_IF_EXISTS, mode)

	mode, err = getSaveMode("IGNORE")
	assert.Nil(t, err)
	assert.Equal(t, proto.WriteOperation_SAVE_MODE_IGNORE, mode)

	mode, err = getSaveMode("XYZ")
	assert.NotNil(t, err)
	assert.Equal(t, proto.WriteOperation_SAVE_MODE_UNSPECIFIED, mode)
}

func TestSaveExecutesWriteOperationUntilEOF(t *testing.T) {
	relation := &proto.Relation{}
	executor := client.NewTestConnectClientFromResponses(mocks.MockSessionId,
		&mocks.ExecutePlanResponseDone, &mocks.ExecutePlanResponseEOF)
	session := &sparkSessionImpl{
		client:    executor,
		sessionId: mocks.MockSessionId,
	}
	ctx := context.Background()
	path := "path"

	writer := newDataFrameWriter(session, relation)
	writer.Format("format")
	writer.Mode("append")
	err := writer.Save(ctx, path)
	assert.NoError(t, err)
}

func TestSaveFailsIfAnotherErrorHappensWhenReadingStream(t *testing.T) {
	relation := &proto.Relation{}
	executor := client.NewTestConnectClientFromResponses(mocks.MockSessionId, &mocks.MockResponse{
		Err: assert.AnError,
	})
	session := &sparkSessionImpl{
		client:    executor,
		sessionId: mocks.MockSessionId,
	}
	ctx := context.Background()
	path := "path"

	writer := newDataFrameWriter(session, relation)
	writer.Format("format")
	writer.Mode("append")
	err := writer.Save(ctx, path)
	assert.Error(t, err)
}

func TestSaveFailsIfAnotherErrorHappensWhenExecuting(t *testing.T) {
	relation := &proto.Relation{}
	executor := client.NewTestConnectClientWithImmediateError(mocks.MockSessionId, assert.AnError)
	session := &sparkSessionImpl{
		client: executor,
	}
	ctx := context.Background()
	path := "path"

	writer := newDataFrameWriter(session, relation)
	writer.Format("format")
	writer.Mode("append")
	err := writer.Save(ctx, path)
	assert.Error(t, err)
}

// writeOperationFromPlan asserts that the supplied plan is a WriteOperation
// command and returns the embedded message for further assertions.
func writeOperationFromPlan(t *testing.T, plan *proto.Plan) *proto.WriteOperation {
	t.Helper()
	cmd, ok := plan.GetOpType().(*proto.Plan_Command)
	require.True(t, ok, "plan op type should be a command")
	wo, ok := cmd.Command.GetCommandType().(*proto.Command_WriteOperation)
	require.True(t, ok, "command type should be a write operation")
	return wo.WriteOperation
}

func TestPartitionByReturnsWriterForChaining(t *testing.T) {
	relation := &proto.Relation{}
	session := &sparkSessionImpl{sessionId: mocks.MockSessionId}

	writer := newDataFrameWriter(session, relation)
	chained := writer.Format("parquet").Mode("overwrite").PartitionBy("year", "month")
	assert.Same(t, writer, chained, "builder methods should return the same writer for chaining")
}

func TestPartitionByPopulatesPlan(t *testing.T) {
	relation := &proto.Relation{}
	session := &sparkSessionImpl{sessionId: mocks.MockSessionId}

	writer := newDataFrameWriter(session, relation).(*dataFrameWriterImpl)
	writer.Format("parquet").Mode("overwrite").PartitionBy("year", "month", "day", "hour")

	plan, err := writer.buildSavePlan("s3://bucket/path")
	assert.NoError(t, err)

	wo := writeOperationFromPlan(t, plan)
	assert.Equal(t, []string{"year", "month", "day", "hour"}, wo.GetPartitioningColumns())
	assert.Equal(t, "parquet", wo.GetSource())
	assert.Equal(t, proto.WriteOperation_SAVE_MODE_OVERWRITE, wo.GetMode())
	assert.Equal(t, "s3://bucket/path", wo.GetPath())
}

func TestPartitionByReplacesPreviousColumns(t *testing.T) {
	relation := &proto.Relation{}
	session := &sparkSessionImpl{sessionId: mocks.MockSessionId}

	writer := newDataFrameWriter(session, relation).(*dataFrameWriterImpl)
	writer.PartitionBy("year", "month")
	writer.PartitionBy("day", "hour")

	plan, err := writer.buildSavePlan("path")
	assert.NoError(t, err)

	wo := writeOperationFromPlan(t, plan)
	assert.Equal(t, []string{"day", "hour"}, wo.GetPartitioningColumns(),
		"repeated PartitionBy calls should replace previous columns, not append")
}

func TestPartitionByWithNoArgsClearsColumns(t *testing.T) {
	relation := &proto.Relation{}
	session := &sparkSessionImpl{sessionId: mocks.MockSessionId}

	writer := newDataFrameWriter(session, relation).(*dataFrameWriterImpl)
	writer.PartitionBy("year", "month")
	writer.PartitionBy()

	plan, err := writer.buildSavePlan("path")
	assert.NoError(t, err)

	wo := writeOperationFromPlan(t, plan)
	assert.Nil(t, wo.GetPartitioningColumns(),
		"calling PartitionBy with no arguments should clear partition columns")
}

func TestPartitionByCopiesCallerSlice(t *testing.T) {
	relation := &proto.Relation{}
	session := &sparkSessionImpl{sessionId: mocks.MockSessionId}

	cols := []string{"year", "month"}
	writer := newDataFrameWriter(session, relation).(*dataFrameWriterImpl)
	writer.PartitionBy(cols...)

	// Mutate the caller's backing array; the plan must not observe the change.
	cols[0] = "tampered"

	plan, err := writer.buildSavePlan("path")
	assert.NoError(t, err)

	wo := writeOperationFromPlan(t, plan)
	assert.Equal(t, []string{"year", "month"}, wo.GetPartitioningColumns())
}

func TestSaveOmitsPartitioningColumnsByDefault(t *testing.T) {
	relation := &proto.Relation{}
	session := &sparkSessionImpl{sessionId: mocks.MockSessionId}

	writer := newDataFrameWriter(session, relation).(*dataFrameWriterImpl)
	writer.Format("parquet").Mode("append")

	plan, err := writer.buildSavePlan("path")
	assert.NoError(t, err)

	wo := writeOperationFromPlan(t, plan)
	assert.Nil(t, wo.GetPartitioningColumns())
}

func TestSaveWithPartitionByExecutesWriteOperation(t *testing.T) {
	relation := &proto.Relation{}
	executor := client.NewTestConnectClientFromResponses(mocks.MockSessionId,
		&mocks.ExecutePlanResponseDone, &mocks.ExecutePlanResponseEOF)
	session := &sparkSessionImpl{
		client:    executor,
		sessionId: mocks.MockSessionId,
	}
	ctx := context.Background()

	writer := newDataFrameWriter(session, relation)
	writer.Format("parquet")
	writer.Mode("overwrite")
	writer.PartitionBy("year", "month")
	assert.NoError(t, writer.Save(ctx, "path"))
}
