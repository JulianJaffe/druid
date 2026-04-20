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

import com.fasterxml.jackson.core.`type`.TypeReference
import com.google.common.collect.RangeSet
import org.apache.druid.java.util.common.Intervals
import org.apache.druid.java.util.common.granularity.Granularity
import org.apache.druid.query.filter.DimFilter
import org.apache.druid.spark.MAPPER
import org.apache.druid.spark.clients.DruidMetadataClient
import org.apache.druid.spark.configuration.{Configuration, DruidConfigurationKeys, SerializableHadoopConfiguration}
import org.apache.druid.spark.metrics.DruidBytesReadMetric
import org.apache.druid.spark.registries.ShardSpecRegistry
import org.apache.druid.spark.utils.{DummyShardSpec, FilterUtils, Logging, RangeSetUtils, SparkUtils}
import org.apache.druid.spark.v2.reader.DruidScan.TimeSortOrder
import org.apache.druid.timeline.DataSegment
import org.apache.druid.timeline.partition.{HashBasedNumberedShardSpec, ShardSpec}
import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.connector.expressions.{Expression, Expressions, NamedReference, NullOrdering, SortDirection, SortOrder}
import org.apache.spark.sql.connector.metric.CustomMetric
import org.apache.spark.sql.connector.read.partitioning.{KeyGroupedPartitioning, Partitioning, UnknownPartitioning}
import org.apache.spark.sql.connector.read.{Batch, InputPartition, PartitionReaderFactory, Scan, SupportsReportOrdering, SupportsReportPartitioning, SupportsRuntimeFiltering, partitioning}
import org.apache.spark.sql.sources.Filter
import org.apache.spark.sql.types.StructType
import org.joda.time.Interval

import java.util.{List => JList}
import scala.jdk.CollectionConverters.{CollectionHasAsScala, ListHasAsScala, MapHasAsJava}

// TODO: Pass in schema and filter information to see if we can prune partitions
class DruidScan(
                 sparkSession: SparkSession,
                 schema: StructType,
                 conf: Configuration,
                 filters: Array[Filter],
                 columnTypes: Option[Set[String]]
               ) extends Scan with Batch with SupportsReportOrdering with SupportsReportPartitioning
  with SupportsRuntimeFiltering with Logging {
  private lazy val readerConf = conf.dive(DruidConfigurationKeys.readerPrefix)
  // TODO: Move the metadata client to behind a registry
  private lazy val metadataClient = DruidMetadataClient(conf)
  private val segments = getSegments
  private val druidFilter = FilterUtils.mapFilters(filters, schema)
  private val broadcastHadoopConf = sparkSession.sparkContext.broadcast(
    new SerializableHadoopConfiguration(sparkSession.sparkContext.hadoopConfiguration)
  )
  private val timestampColumn = conf.get(DruidConfigurationKeys.timestampColumnDefaultReaderKey)
  // TODO: Implement
  private lazy val _shouldVectorize = false

  private var finalPartitions: Seq[DataSegment] = segments

  // Schema is fixed when a scan is constructed
  override def readSchema(): StructType = schema

  override def toBatch: Batch = {
    this
  }

  // TODO: Determine if it helps or hurts us to report this partitioning, since we'll need to output empty partitions
  //  if we do support both ReportPartitioning and RuntimeFiltering
  override def outputPartitioning(): Partitioning = {
    // In the future, extract this from finalPartitions
    //determineDruidPartitioning()
    new UnknownPartitioning(segments.length)
    // TODO: This is where we should report global partitioning (e.g. the bucketing of segment granularity plus hash or range etc.)
    // new KeyGroupedPartitioning(???, segments.length)
  }

  private[spark] def determineDruidPartitioning(): Partitioning = {
    // Use DruidMetadataClient to query for all load specs in the read range
    val shardSpecs = Seq.empty[ShardSpec] //segments.map(_.getShardSpec) ?
    if (shardSpecs.map(_.getType).distinct.length != 1) {
      // More than one Druid partitioning scheme, we can't support
      // TODO: We can always report by __time if segment granularity doesn't differ across segments
      if (segments.map(_.getInterval.toDurationMillis).distinct.length == 1) {
        // All segments have the same query granularity, so we can report a key-grouped partitioning
        new KeyGroupedPartitioning(Array(
          SparkUtils.getBucketExpression(timestampColumn, ???) // TODO: Get granularity from segment
        ), segments.length)
        segments.head.getInterval.toDuration
      }
      new UnknownPartitioning(segments.length)
    } else {
      // TODO: Use a registry to handle this matching
      // TODO: Use ShardSpecRegistry.getDistribution()
      // ShardSpecRegistry.getDistribution(shardSpecs.head.getType, ???, segments.head -> DataSchema)
      shardSpecs.head.getType match {
        case ShardSpec.Type.LINEAR => PartitioningUtils.createUnsatisfiablePartitioning(shardSpecs.length)
        case ShardSpec.Type.HASHED => ??? // shardSpecs.map(_.asInstanceOf[HashBasedNumberedShardSpec].getPartitionDimensions)
        case _ => ??? // TODO
      }
    }
  }

  override def planInputPartitions(): Array[InputPartition] = {
    if (filters.nonEmpty) {
      pruneSegments(filters)
    }
    // Algo:
    //  - Map each segment in finalPartitions to an InputPartition - create one implementation for row readers and one
    //    for columnar reader. Use case classes
    // TODO: Make sure we map dummy segments filled in pruneSegments to empty InputPartitions
    finalPartitions.map { segment =>
      DruidInputPartition(
        MAPPER.writeValueAsString(segment),
        schema,
        FilterUtils.mapFilters(filters, schema).map(_.optimize(true)),
        columnTypes,
        broadcastHadoopConf,
        conf
      )
    }.toArray
  }

  override def createReaderFactory(): PartitionReaderFactory = {
    new DruidPartitionReaderFactory(_shouldVectorize)
  }

  /**
    * Provide a list of columns this scan can prune on at runtime, before actually loading segments. Druid does not
    * currently support nested columns, so the returned NamedReferences will always be backed by a single-element array
    * containing a column name. At a minimum, we can always prune on the timestamp column.
    *
    * @return An Array of NamedReferences to columns this scan can prune partitions on from filters alone.
    */
  override def filterAttributes(): Array[NamedReference] = {
    val filterCols = DruidScan.resolvePartitionColsFromShardSpecs(segments.map(_.getShardSpec)) :+
      conf.get(DruidConfigurationKeys.timestampColumnDefaultReaderKey)
    filterCols.map(Expressions.column).toArray
  }

  // TODO: Report how many partitions matched the runtime filter
  override def filter(filters: Array[Filter]): Unit = {
    // We can't remove pruned input partitions when we filter at runtime (see the base Javadoc for this method), so we
    // replace with a dummy input partition and return empty when planning
    pruneSegments(filters, true)
  }

  override def supportedCustomMetrics(): Array[CustomMetric] = {
    Array(new DruidBytesReadMetric)
  }

  override def outputOrdering(): Array[SortOrder] = {
    // This reports the ordering of rows _within_ each partition, not globally. Since each partition is read from a
    // single segment file, all rows will be ordered by __time. Additionally, Druid sorts on each dimension in order,
    // and so we could report that ordering as well. TBD if that's useful though - I'm not sure Spark can take advantage
    // of secondary sorts.
    Array[SortOrder](
      TimeSortOrder
      // TODO: Based on shard specs we can check if there's any other ordering to report (single or multi-dim range), or
      //  we could report that each dimension is sorted (e.g. dimensions.map(SparkUtils.getSortOrderFromColumnName(_)))
    )
  }

  override def description(): String = {
    val segmentsStr = if (finalPartitions.size > 5) {
      val segmentsHead = finalPartitions.take(5).map(_.getId.toString)
      segmentsHead.mkString("[", ", ", s", ${finalPartitions.size - 5} more segments ...]")
    } else {
      finalPartitions.map(_.getId.toString).mkString("[", ", ", "]")
    }
    s"""Druid Scan: ${conf.getString(DruidConfigurationKeys.dataSourceKey)}
       | - Pushed Filters: ${druidFilter.map(filter => s"\n - Pushed Filters: ${filter.toString}").getOrElse("None")}
       | - Segments to scan: $segmentsStr
       |""".stripMargin
  }

  private[reader] def getSegments: Seq[DataSegment] = {
    // Allow passing hard-coded list of segments to load
    if (readerConf.isPresent(DruidConfigurationKeys.segmentsKey)) {
      MAPPER.readValue(
        readerConf.getString(DruidConfigurationKeys.segmentsKey), new TypeReference[JList[DataSegment]]() {}
      ).asScala.toSeq
    } else {
      require(conf.isPresent(DruidConfigurationKeys.dataSourceKey),
        s"Must set ${DruidConfigurationKeys.dataSourceKey}!")

      // Check filters for any bounds on __time
      // Otherwise, we'd need to full scan the segments table
      val intervals = DruidScan.getIntervalsFromFilters(
        filters, schema, readerConf.get(DruidConfigurationKeys.timestampColumnDefaultReaderKey)
      )
      // TODO: Pass individual intervals rather than the full spanning range
      val (lowerTimeBound, upperTimeBound) = intervals
        .map(i =>(i.getStartMillis, i.getEndMillis))
        .reduce((left, right) => (Math.min(left._1, right._1), Math.max(left._2, right._2)))

      metadataClient.getSegmentPayloads(
        conf.getString(DruidConfigurationKeys.dataSourceKey),
        lowerTimeBound,
        upperTimeBound,
        conf.getBoolean(DruidConfigurationKeys.allowIncompletePartitionsDefaultKey)
      )
    }
  }

  private[reader] def pruneSegments(filters: Array[Filter], replaceWithEmptyInputPartitions: Boolean = false): Unit = {
    // Algo:
    //  Decompose filters into time filters and all other filters
    //  Time filters get checked against segment intervals for pruning
    //  All other filters get converted to RangeSets and we call possibleInDomain

    val startingPartitions = finalPartitions.size
    // Hopefully the timestamp column will already have been filtered on pre-run time, but maybe the optimizer will
    // push us some more time filters
    val possibleIntervals = DruidScan.getIntervalsFromFilters(
      filters, schema, conf.get(DruidConfigurationKeys.timestampColumnDefaultReaderKey)
    )
    val rangesMap = filters.map(DruidScan.getDimFilterBounds(_, schema)).reduce(RangeSetUtils.mergeRangeSetMaps)

    if (replaceWithEmptyInputPartitions) {
      finalPartitions = finalPartitions.map(segment =>
        if (DruidScan.pruneByInterval(segment, possibleIntervals) && DruidScan.pruneByValue(segment, rangesMap)) {
          segment
        } else {
          DruidScan.emptySegment
        }
      )
    } else {
      finalPartitions = finalPartitions.filter(segment =>
        DruidScan.pruneByInterval(segment, possibleIntervals) && DruidScan.pruneByValue(segment, rangesMap)
      )
    }
    logInfo(s"Pruned ${startingPartitions - finalPartitions.size} partitions based on filters; " +
      s"${finalPartitions.size} partitions remaining.")
  }

  private[reader] def shouldVectorize(): Boolean = {
    _shouldVectorize
  }
}

object DruidScan {
  // TODO: These should mostly all move to utils classes instead
  /**
    * Some Druid ShardSpecs can report if they support a given query range without needing to load the underlying data.
    * We can take advantage of this fact to check the filters we've been pushed from Spark against the shard specs of
    * the segments we've retrieved and exclude segments that can never return rows for our filters.
    *
    * @param segments A sequence of DataSegments to check if they can possibly return rows for the conditions in FILTER.
    * @param filter A DimFilter to evaluate ShardSpecs against for compatibility.
    * @param schema The schema to evaluate FILTER against
    * @return A sequence of DataSegments in SEGMENTS that could possibly contain rows matching FILTER.
    */
  private[reader] def pruneSegmentsByShardSpec(
                                                segments: Seq[DataSegment],
                                                filter: Filter,
                                                schema: StructType
                                              ): Seq[DataSegment] = {
    val columnToRangeMap = DruidScan.getDimFilterBounds(filter, schema)
    segments.filter(_.getShardSpec.possibleInDomain(columnToRangeMap.asJava))
  }


  def resolvePartitionColsFromShardSpecs(shardSpecs: Seq[ShardSpec]): Seq[String] = {
    // TODO: Test mixed shard spec types (should still work)
    shardSpecs.map(_.getDomainDimensions.asScala.toSet).reduce(_.intersect(_)).toSeq
  }

  /**
    * Given a Druid DimFilter FILTER, return a Map from the column names FILTER filters over to the filter ranges for
    * those columns.
    *
    * @param filter The Druid DimFilter to extract ranges from
    * @return A Map from column name to the filter ranges over that column in FILTER.
    */
  private[reader] def getDimFilterBounds(filter: Filter, schema: StructType): Map[String, RangeSet[String]] = {
    // TODO: Test this with StringStartsWith filters to ensure null handling is as expected!
    val dimFilter = FilterUtils.mapFilter(filter, schema)
    val filterColumns = dimFilter.getRequiredColumns

    filterColumns.asScala
      .map(column => column -> dimFilter.getDimensionRangeSet(column))
      .toMap
  }

  /**
    * Return true if and only if SEGMENT's interval overlaps with any interval in INTERVALS.
    *
    * @param segment
    * @param intervals
    * @return
    */
  private[reader] def pruneByInterval(segment: DataSegment, intervals: Seq[Interval]): Boolean = {
    intervals.exists(_.overlaps(segment.getInterval))
  }

  /**
    * Return true if and only if this segment contains data for any of the ranges in RANGES.
    *
    * @param segment
    * @param ranges
    * @return
    */
  private[reader] def pruneByValue(segment: DataSegment, ranges: Map[String, RangeSet[String]]): Boolean = {
    segment.getShardSpec.possibleInDomain(ranges.asJava)
  }

  /**
    * // TODO: Rewrite description.
    * Convert any filters in FILTERS on TIMESTAMPCOLUMN into a sequence of intervals that match the filters.
    *
    * @param filters
    * @param schema
    * @param timestampColumn
    * @return
    */
  private[reader] def getIntervalsFromFilters(
                                               filters: Array[Filter],
                                               schema: StructType,
                                               timestampColumn: String
                                             ): Seq[Interval] = {
    FilterUtils
      .mapFilters(filters, schema)
      .flatMap(filter => Option(filter.getDimensionRangeSet(timestampColumn)))
      .map(RangeSetUtils.convertRangeSetToIntervals)
      .getOrElse(Seq(DefaultRange))
  }

  // The default range to scan for segments if there are no discoverable filters on the timestamp column. We use this
  // range (from 1970-01-01T00:00:00.000Z to 9999-12-31T23:59:59.999) instead of Intervals.ETERNITY because some backing
  // metadata stores represent intervals as strings and this range will sort both temporally and lexicographically.
  private val DefaultRange = Intervals.utc(0, 253402300799999L)

  // A dummy DataSegment to represent a partition pruned at runtime when planning
  private[reader] val emptySegment: DataSegment = new DataSegment(
    "",
    Intervals.ETERNITY,
    "",
    null,
    null,
    null,
    new DummyShardSpec,
    -1,
    0
  )

  private val TimeSortOrder: SortOrder = new SortOrder {
    override def expression(): Expression = {
      Expressions.column("__time")
    }

    override def direction(): SortDirection = SortDirection.ASCENDING

    // __time is never null, so hopefully this doesn't matter.
    override def nullOrdering(): NullOrdering = NullOrdering.NULLS_LAST
  }
}
