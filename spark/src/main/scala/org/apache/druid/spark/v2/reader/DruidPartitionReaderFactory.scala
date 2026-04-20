/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *   http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing,
 * software distributed under the License is distributed on an
 * "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
 * KIND, either express or implied.  See the License for the
 * specific language governing permissions and limitations
 * under the License.
 */

package org.apache.druid.spark.v2.reader

import org.apache.spark.sql.catalyst.InternalRow
import org.apache.spark.sql.connector.read.{InputPartition, PartitionReader, PartitionReaderFactory}
import org.apache.spark.sql.vectorized.ColumnarBatch

class DruidPartitionReaderFactory(shouldVectorize: Boolean) extends PartitionReaderFactory {
  override def createReader(partition: InputPartition): PartitionReader[InternalRow] = {
    new DruidRowPartitionReader(partition.asInstanceOf[DruidInputPartition])
  }

  override def createColumnarReader(partition: InputPartition): PartitionReader[ColumnarBatch] = {
    new DruidColumnarPartitionReader(partition.asInstanceOf[DruidInputPartition])
  }

  /**
    * Spark does not currently support mixed DataFrames where some partitions are columnar and some are row-based.
    * Therefore, we ignore the passed-in partition and return whether or not this factory was configured to generate
    * columnar reads instead.
    */
  override def supportColumnarReads(partition: InputPartition): Boolean = {
    shouldVectorize
  }
}
