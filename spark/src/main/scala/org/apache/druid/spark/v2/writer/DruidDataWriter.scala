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

import com.fasterxml.jackson.core.`type`.TypeReference
import org.apache.druid.data.input.MapBasedInputRow
import org.apache.druid.java.util.common.io.Closer
import org.apache.druid.java.util.common.parsers.TimestampParser
import org.apache.druid.java.util.common.{DateTimes, FileUtils, Intervals, StringUtils}
import org.apache.druid.segment.column.{ColumnType, StringEncodingStrategy}
import org.apache.druid.segment.data.{BitmapSerdeFactory, CompressionFactory, CompressionStrategy,
  ConciseBitmapSerdeFactory, RoaringBitmapSerdeFactory}
import org.apache.druid.segment.incremental.{IncrementalIndex, IncrementalIndexSchema, OnheapIncrementalIndex}
import org.apache.druid.segment.indexing.DataSchema
import org.apache.druid.segment.loading.{DataSegmentPusher, SegmentizerFactory}
import org.apache.druid.segment.writeout.OnHeapMemorySegmentWriteOutMediumFactory
import org.apache.druid.segment.{IndexSpec, IndexableAdapter, QueryableIndexIndexableAdapter}
import org.apache.druid.spark.MAPPER
import org.apache.druid.spark.configuration.{Configuration, DruidConfigurationKeys, DruidDataWriterConfiguration}
import org.apache.druid.spark.registries.{ComplexTypeRegistry, SegmentWriterRegistry, ShardSpecRegistry}
import org.apache.druid.spark.v2.{INDEX_IO, INDEX_MERGER_V9}
import org.apache.druid.spark.utils.{Logging, NullHandlingUtils}
import org.apache.druid.timeline.DataSegment
import org.apache.spark.sql.catalyst.InternalRow
import org.apache.spark.sql.catalyst.expressions.UnsafeArrayData
import org.apache.spark.sql.connector.write.{DataWriter, WriterCommitMessage}
import org.apache.spark.sql.types.ArrayType

import java.io.Closeable
import java.util.{List => JList}
import scala.collection.mutable
import scala.collection.mutable.ArrayBuffer
import scala.jdk.CollectionConverters.{ListHasAsScala, MapHasAsJava, SeqHasAsJava}

class DruidDataWriter(config: DruidDataWriterConfiguration) extends DataWriter[InternalRow] with Logging {
  NullHandlingUtils.initializeDruidNullHandling(config.useDefaultNullHandling)

  private val tmpPersistDir = FileUtils.createTempDir("persist")
  private val tmpMergeDir = FileUtils.createTempDir("merge")
  private val closer = Closer.create()
  closer.register(
    new Closeable {
      override def close(): Unit = {
        FileUtils.deleteDirectory(tmpMergeDir)
        FileUtils.deleteDirectory(tmpPersistDir)
      }
    }
  )

  private val dataSchema: DataSchema =
    MAPPER.readValue[DataSchema](config.dataSchemaSerialized, new TypeReference[DataSchema] {})
  private val dimensions: JList[String] =
    dataSchema.getDimensionsSpec.getDimensions.asScala.map(_.getName).asJava
  private val tsColumn: String = dataSchema.getTimestampSpec.getTimestampColumn
  private val tsColumnIndex = config.schema.fieldIndex(tsColumn)
  private val timestampParser = TimestampParser
    .createObjectTimestampParser(dataSchema.getTimestampSpec.getTimestampFormat)

  // TODO: If shardSpec type is range, for each column in the dimensions list get first value
  //  Then, at the end get the values for the final row and pass those to the shard spec created before upload
  private var rangeStart: Option[Array[String]] = None
  private var rangeEnd: Option[Array[String]] = None

  private val indexSpecConf = config.indexSpecConf
  private val indexSpec: IndexSpec = new IndexSpec(
    DruidDataWriter.getBitmapSerde(
      indexSpecConf.get(DruidConfigurationKeys.bitmapTypeDefaultKey)
    ),
    DruidDataWriter.getCompressionStrategy(
      indexSpecConf.get(
        DruidConfigurationKeys.dimensionCompressionKey,
        CompressionStrategy.DEFAULT_COMPRESSION_STRATEGY.toString)
    ),
    DruidDataWriter.getStringEncodingStrategy(
      indexSpecConf.get(DruidConfigurationKeys.stringDictionaryEncodingDefaultKey)
    ),
    DruidDataWriter.getCompressionStrategy(
      indexSpecConf.get(
        DruidConfigurationKeys.metricCompressionKey,
        CompressionStrategy.DEFAULT_COMPRESSION_STRATEGY.toString)
    ),
    DruidDataWriter.getLongEncodingStrategy(
      indexSpecConf.get(
        DruidConfigurationKeys.longEncodingKey,
        CompressionFactory.DEFAULT_LONG_ENCODING_STRATEGY.toString
      )
    ),
    DruidDataWriter.getCompressionStrategy(
      indexSpecConf.get(
        DruidConfigurationKeys.jsonCompressionStrategyKey,
        CompressionStrategy.DEFAULT_COMPRESSION_STRATEGY.toString
      )
    ),
    DruidDataWriter.getSegmentizerFactory(
      indexSpecConf.get(DruidConfigurationKeys.segmentizerFactoryDefaultKey)
    )
  )

  private val complexColumnTypes = {
    dataSchema
      .getAggregators.
      toSeq
      .filter(_.getIntermediateType == ColumnType.UNKNOWN_COMPLEX)
      .map(_.getIntermediateType.getComplexTypeName)
  }

  if (complexColumnTypes.nonEmpty) {
    // Callers will need to explicitly register any complex metrics not known to ComplexMetricRegistry by default
    complexColumnTypes.foreach {
      ComplexTypeRegistry.registerByName(_, config.writeCompactSketches)
    }
  }
  ComplexTypeRegistry.registerSerdes()

  private val pusher: DataSegmentPusher = SegmentWriterRegistry.getSegmentPusher(
    config.deepStorageType, config.properties
  )

  // TODO: Rewrite this logic, along with write() and getBucketForRow(). We're relying on Spark now to distribute rows
  //  to the correct partitions
  // TODO: rewrite this without using IncrementalIndex, because IncrementalIndex bears a lot of overhead
  //  to support concurrent querying, that is not needed in Spark
  // We may have rows for multiple intervals here, so we need to keep a map of segment start time to
  // flushed adapters and currently incrementing indexers.
  private val bucketToIndexMap: mutable.Map[Long,
    (ArrayBuffer[IndexableAdapter], IncrementalIndex)
  ] = mutable.HashMap[Long, (ArrayBuffer[IndexableAdapter], IncrementalIndex)]()
    .withDefault(bucket => (ArrayBuffer.empty[IndexableAdapter], createInterval(bucket)))

  override def write(row: InternalRow): Unit = {
    val timestamp = timestampParser
      .apply(row.get(tsColumnIndex, config.schema(tsColumnIndex).dataType)).getMillis
    val bucket = getBucketForRow(timestamp)

    // Scala MutableMaps don't have a computeIfAbsent equivalent, so this is either a logical no-op or it creates the
    // entry following the function defined in the map's .withDefault declaration
    bucketToIndexMap(bucket) = bucketToIndexMap(bucket)
    var index = bucketToIndexMap(bucket)._2

    // if index.size() == 0, first row record range partition dimension tuple
    // Add corresponding check in commit() to get last row for dimension tuple

    // Check index, flush if too many rows in memory and recreate
    if (index.size() == config.rowsPerPersist) {
      val adapters = bucketToIndexMap(bucket)._1 :+ flushIndex(index)
      index.close()
      bucketToIndexMap(bucket) = (adapters, createInterval(bucket))
      index = bucketToIndexMap(bucket)._2
    }
    index.add(
      index.formatRow(
        new MapBasedInputRow(
          timestamp,
          dimensions,
          // Convert to Java types that Druid knows how to handle
          config.schema
            .map(field => field.name -> (field.dataType, row.get(config.schema.indexOf(field), field.dataType))).toMap
            .view
            .mapValues {
              case (_, traversable: Iterable[_]) => traversable.toSeq.asJava
              case (dataType, unsafe: UnsafeArrayData) =>
                (0 until unsafe.numElements()).map(unsafe.get(_, dataType.asInstanceOf[ArrayType].elementType)).asJava
              case (_, x) => x
            }.toMap.asJava
        )
      )
    )
  }

  private[v2] def createInterval(startMillis: Long): IncrementalIndex = {
    // Using OnHeapIncrementalIndex to minimize changes when migrating from IncrementalIndex. In the future, this should
    // be optimized further. See https://github.com/apache/druid/issues/10321 for more information.
    new OnheapIncrementalIndex.Builder()
      .setIndexSchema(
        new IncrementalIndexSchema.Builder()
          .withDimensionsSpec(dataSchema.getDimensionsSpec)
          .withQueryGranularity(
            dataSchema.getGranularitySpec.getQueryGranularity
          )
          .withMetrics(dataSchema.getAggregators: _*)
          .withTimestampSpec(dataSchema.getTimestampSpec)
          .withMinTimestamp(startMillis)
          .withRollup(dataSchema.getGranularitySpec.isRollup)
          .build()
      )
      .setMaxRowCount(config.rowsPerPersist)
      .build()
  }

  private[v2] def flushIndex(index: IncrementalIndex): IndexableAdapter = {
    new QueryableIndexIndexableAdapter(
      closer.register(
        INDEX_IO.loadIndex(
          INDEX_MERGER_V9
            .persist(
              index,
              index.getInterval,
              tmpPersistDir,
              indexSpec,
              OnHeapMemorySegmentWriteOutMediumFactory.instance()
            )
        )
      )
    )
  }

  private[v2] def getBucketForRow(ts: Long): Long = {
    dataSchema.getGranularitySpec.getSegmentGranularity.bucketStart(DateTimes.utc(ts)).getMillis
  }

  override def commit(): WriterCommitMessage = {
    // Return segment locations on deep storage
    val specs = bucketToIndexMap.values.map { case (adapters, index) =>
      if (!index.isEmpty) {
        adapters += flushIndex(index)
        index.close()
      }
      if (adapters.nonEmpty) {
        val finalStaticIndexer = INDEX_MERGER_V9
        val file = finalStaticIndexer.merge(
          adapters.asJava,
          false,
          dataSchema.getAggregators,
          tmpMergeDir,
          dataSchema.getDimensionsSpec,
          indexSpec,
          -1 // TODO: Make maxColumnsToMerge configurable
        )
        val allDimensions: JList[String] = adapters
          .map(_.getDimensionNames)
          .foldLeft(Set[String]())(_ ++ _.asScala)
          .toList
          .asJava
        val interval = adapters.map(_.getDataInterval)
          .reduce((l, r) => Intervals.utc(
            Math.min(l.getStartMillis, r.getStartMillis), Math.max(l.getEndMillis, r.getEndMillis)
          ))

        val shardSpecConf = config.shardSpecConf
          .merge(Configuration.fromKeyValue(DruidConfigurationKeys.startKey, rangeStart.getOrElse(Array.empty[String]).mkString(",")))
          .merge(Configuration.fromKeyValue(DruidConfigurationKeys.endKey, rangeEnd.getOrElse(Array.empty[String]).mkString(",")))
        val shardSpec = ShardSpecRegistry.createShardSpec(
          config.shardSpecType,
          shardSpecConf
        )
        val dataSegmentTemplate = new DataSegment(
          config.dataSource,
          dataSchema.getGranularitySpec.getSegmentGranularity.bucket(DateTimes.utc(interval.getStartMillis)),
          config.version,
          null, // scalastyle:ignore null
          allDimensions,
          dataSchema.getAggregators.map(_.getName).toList.asJava,
          shardSpec,
          -1,
          0L
        )
        val finalDataSegment = pusher.push(file, dataSegmentTemplate, true)
        Seq(MAPPER.writeValueAsString(finalDataSegment))
      } else {
        Seq.empty
      }
    }.toSeq.flatten
    closer.close()
    DruidWriterCommitMessage(specs)
  }

  override def abort(): Unit = {
    closer.close()
  }

  override def close(): Unit = {
    closer.close()
  }
}

object DruidDataWriter {
  private[writer] def getBitmapSerde(serde: String): BitmapSerdeFactory = {
    if (serde == "concise") {
      new ConciseBitmapSerdeFactory
    } else {
      RoaringBitmapSerdeFactory.getInstance()
    }
  }

  private[writer] def getCompressionStrategy(strategy: String): CompressionStrategy = {
    if (CompressionStrategy.values().map(_.toString).contains(strategy)) {
      CompressionStrategy.valueOf(StringUtils.toUpperCase(strategy))
    } else {
      CompressionStrategy.DEFAULT_COMPRESSION_STRATEGY
    }
  }

  private[writer] def getLongEncodingStrategy(strategy: String): CompressionFactory.LongEncodingStrategy = {
    if (CompressionFactory.LongEncodingStrategy.values().map(_.toString).contains(strategy)) {
      CompressionFactory.LongEncodingStrategy.valueOf(StringUtils.toUpperCase(strategy))
    } else {
      CompressionFactory.DEFAULT_LONG_ENCODING_STRATEGY
    }
  }

  private[writer] def getStringEncodingStrategy(strategy: String): StringEncodingStrategy = {
    MAPPER.readValue(s"""{"type": "$strategy"}""", new TypeReference[StringEncodingStrategy] {})
  }

  private[writer] def getSegmentizerFactory(name: String): SegmentizerFactory = {
    MAPPER.readValue(s"""{"type": "$name"}""", new TypeReference[SegmentizerFactory] {})
  }
}
