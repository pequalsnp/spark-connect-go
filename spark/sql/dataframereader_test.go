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
	"testing"

	"github.com/stretchr/testify/assert"
)

func TestLoadCreatesADataFrame(t *testing.T) {
	reader := NewDataframeReader(nil)
	source := "source"
	path := "path"
	reader.Format(source)
	frame, err := reader.Load(path)
	assert.NoError(t, err)
	assert.NotNil(t, frame)
}

func TestRelationContainsPathAndFormat(t *testing.T) {
	formatSource := "source"
	path := "path"
	relation := newReadWithFormatAndPath(path, formatSource)
	assert.NotNil(t, relation)
	assert.Equal(t, &formatSource, relation.GetRead().GetDataSource().Format)
	assert.Equal(t, path, relation.GetRead().GetDataSource().Paths[0])
	assert.Nil(t, relation.GetRead().GetDataSource().Schema)
	assert.Nil(t, relation.GetRead().GetDataSource().Options)
}

func TestRelationContainsPathAndFormatAndOptions(t *testing.T) {
	formatSource := "source"
	path := "path"
	options := map[string]string{"key": "value"}
	relation := newReadWithFormatAndPathAndOptions(path, formatSource, options)
	assert.NotNil(t, relation)
	assert.Equal(t, &formatSource, relation.GetRead().GetDataSource().Format)
	assert.Equal(t, path, relation.GetRead().GetDataSource().Paths[0])
	assert.Nil(t, relation.GetRead().GetDataSource().Schema)
	for i, v := range options {
		assert.Equal(t, v, relation.GetRead().GetDataSource().Options[i])
	}
}

func TestRelationContainsSchemaWhenProvided(t *testing.T) {
	formatSource := "source"
	path := "path"
	schema := "a INT, b STRING"
	relation := newReadDataSource(path, formatSource, nil, schema)
	assert.NotNil(t, relation)
	assert.Equal(t, &formatSource, relation.GetRead().GetDataSource().Format)
	assert.Equal(t, path, relation.GetRead().GetDataSource().Paths[0])
	assert.NotNil(t, relation.GetRead().GetDataSource().Schema)
	assert.Equal(t, schema, *relation.GetRead().GetDataSource().Schema)
}

func TestRelationOmitsSchemaWhenEmpty(t *testing.T) {
	relation := newReadDataSource("path", "source", map[string]string{"k": "v"}, "")
	assert.NotNil(t, relation)
	assert.Nil(t, relation.GetRead().GetDataSource().Schema)
	assert.Equal(t, "v", relation.GetRead().GetDataSource().Options["k"])
}

func TestReaderSchemaSetterPropagatesToRelation(t *testing.T) {
	reader := NewDataframeReader(nil)
	schema := "id STRING, username STRING, age INT"
	reader.Format("mongodb").Option("collection", "users").Schema(schema)
	frame, err := reader.Load("")
	assert.NoError(t, err)
	assert.NotNil(t, frame)

	impl, ok := reader.(*dataFrameReaderImpl)
	assert.True(t, ok)
	assert.Equal(t, schema, impl.schema)
	assert.Equal(t, "mongodb", impl.formatSource)
	assert.Equal(t, "users", impl.options["collection"])
}

func TestReaderSchemaIsFluent(t *testing.T) {
	reader := NewDataframeReader(nil)
	returned := reader.Schema("a INT").Format("parquet").Option("path", "s3://x").Schema("b STRING, c DOUBLE")
	assert.Same(t, reader, returned)
	impl := returned.(*dataFrameReaderImpl)
	assert.Equal(t, "b STRING, c DOUBLE", impl.schema)
}

func TestReaderSchemaDefaultsEmpty(t *testing.T) {
	reader := NewDataframeReader(nil).(*dataFrameReaderImpl)
	assert.Equal(t, "", reader.schema)
}
