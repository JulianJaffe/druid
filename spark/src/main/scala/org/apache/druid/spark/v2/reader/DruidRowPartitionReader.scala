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

import org.apache.druid.data.input.impl.{DimensionsSpec, TimestampSpec}
import org.apache.druid.data.input.{ColumnsFilter, InputEntityReader, InputRowSchema}
import org.apache.druid.indexing.input.{DruidSegmentInputEntity, DruidSegmentInputFormat}
import org.apache.druid.query.filter.DimFilter
import org.apache.druid.segment.loading.SegmentCacheManager
import org.apache.druid.spark.configuration.DruidConfigurationKeys
import org.apache.druid.spark.metrics.DruidBytesReadTaskMetric
import org.apache.druid.spark.utils.SchemaUtils
import org.apache.druid.spark.v2.INDEX_IO
import org.apache.druid.timeline.DataSegment
import org.apache.spark.sql.catalyst.InternalRow
import org.apache.spark.sql.connector.metric.CustomTaskMetric
import org.apache.spark.sql.connector.read.PartitionReader

import scala.jdk.CollectionConverters.SetHasAsJava

class DruidRowPartitionReader(inputPartition: DruidInputPartition) extends DruidBasePartitionReader(inputPartition)
  with PartitionReader[InternalRow] {

  private val conf = inputPartition.conf
  private val availableColumns =
    segment.asQueryableIndex().getColumnNames + conf.get(DruidConfigurationKeys.timestampColumnDefaultReaderKey)

  private val inputEntityReaderRows = DruidRowPartitionReader.makeInputFormat(
    dataSegment,
    segmentCacheManager,
    inputPartition.filter.orNull,
    conf.get(DruidConfigurationKeys.timestampColumnDefaultReaderKey),
    conf.get(DruidConfigurationKeys.timestampFormatDefaultReaderKey),
    SchemaUtils.getDimensionsSpecFromIndex(segment.asQueryableIndex()),
    inputPartition.schema.fieldNames.toList.filter(availableColumns.contains(_))
  ).read()

  override def next(): Boolean = inputEntityReaderRows.hasNext

  override def get(): InternalRow = {
    val useDefaultNullHandling = conf.getBoolean(DruidConfigurationKeys.useDefaultValueForNullDefaultKey)
    SchemaUtils.convertInputRowToSparkRow(inputEntityReaderRows.next(), inputPartition.schema, useDefaultNullHandling)
  }

  override def close(): Unit = {
    inputEntityReaderRows.close()
    super.close()
  }

  override def currentMetricsValues(): Array[CustomTaskMetric] = {
    Array(DruidBytesReadTaskMetric(segmentCacheManager.getTaskBytesRead))
  }
}

object DruidRowPartitionReader{
  private def makeInputFormat(
                               segment: DataSegment,
                               segmentCacheManager: SegmentCacheManager,
                               filter: DimFilter,
                               timestampColumnName: String,
                               timestampColumnFormat: String,
                               dimensionsSpec: DimensionsSpec,
                               columns: Seq[String]
                             ): InputEntityReader = {
    val inputFormat = new DruidSegmentInputFormat(INDEX_IO, filter)
    val timestampSpec = new TimestampSpec(timestampColumnName, timestampColumnFormat, null) // scalastyle:ignore null

    val inputSchema = new InputRowSchema(
      timestampSpec,
      dimensionsSpec,
      ColumnsFilter.inclusionBased(columns.toSet.asJava)
    )

    val inputSource = new DruidSegmentInputEntity(
      segmentCacheManager,
      segment,
      segment.getInterval
    )

    // DruidSegmentReader does not validate the File it is passed and only uses it to pass to DruidSegmentInputEntity,
    // which does not make use of the file. Passing null to avoid needing to manage an empty directory's lifecycle.
    inputFormat.createReader(
      inputSchema,
      inputSource,
      null
    )
  }
}
