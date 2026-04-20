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

package org.apache.druid.spark.v2.writer

import org.apache.druid.java.util.common.DateTimes
import org.apache.druid.segment.loading.DataSegmentKiller
import org.apache.druid.spark.MAPPER
import org.apache.druid.spark.clients.DruidMetadataClient
import org.apache.druid.spark.configuration.{Configuration, DruidConfigurationKeys}
import org.apache.druid.spark.registries.{SegmentWriterRegistry, ShardSpecRegistry}
import org.apache.druid.spark.utils.Logging
import org.apache.druid.timeline.DataSegment
import org.apache.spark.sql.connector.write.{BatchWrite, DataWriterFactory, PhysicalWriteInfo, WriterCommitMessage}
import org.apache.spark.sql.types.StructType

import scala.jdk.CollectionConverters.{MapHasAsScala, SeqHasAsJava}

class DruidBatchWrite(
                       schema: StructType,
                       conf: Configuration
                     ) extends BatchWrite with Logging {
  private val metadataClient = DruidMetadataClient(conf)

  override def createBatchWriterFactory(info: PhysicalWriteInfo): DataWriterFactory = {
    new DruidDataWriterFactory(schema, info, conf, DateTimes.nowUtc().toString)
  }

  override def commit(messages: Array[WriterCommitMessage]): Unit = {
    val dataSegments = messages
      .flatMap(_.asInstanceOf[DruidWriterCommitMessage].serializedSegments)
      .map(MAPPER.readValue(_, classOf[DataSegment]))

    val groupedSegments = dataSegments.groupBy(_.getInterval)
    val updatedSegments = groupedSegments.map{case(_, segments) =>
      val numPartitions = segments.length
      segments.zipWithIndex.map{case (segment, index) =>
        segment.withShardSpec(ShardSpecRegistry.updateShardSpec(segment.getShardSpec, index, numPartitions))
      }
    }.flatten.toSeq

    logInfo(s"Committing the following segments: ${updatedSegments.map(_.toString).mkString(", ")}")

    metadataClient.publishSegments(updatedSegments.toList.asJava)
  }

  override def abort(messages: Array[WriterCommitMessage]): Unit = {
    val segments =
      messages.flatMap(_.asInstanceOf[DruidWriterCommitMessage].serializedSegments)

    logWarn(s"Aborting the following commits: ${segments.mkString(", ")}")

    val segmentKiller: DataSegmentKiller = SegmentWriterRegistry.getSegmentKiller(
      conf.dive(DruidConfigurationKeys.writerPrefix).get(DruidConfigurationKeys.deepStorageTypeDefaultKey),
      conf
    )
    segments.foreach { segmentStr =>
      val segment = MAPPER.readValue(segmentStr, classOf[DataSegment])
      // Not using segmentKiller.killQuietly so we can surface the exception at WARN instead of DEBUG
      try {
        segmentKiller.kill(segment)
      } catch {
        case e: Exception =>
          logWarn(s"Unable to clean segment ${segment.getId.toString} with load spec " +
            s"${segment.getLoadSpec.asScala.mkString(", ")}! Caught ${e.getMessage}", e)
      }
    }
  }
}
