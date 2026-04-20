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
import org.apache.druid.data.input.impl.{DimensionSchema, DimensionsSpec, TimestampSpec}
import org.apache.druid.java.util.common.granularity.Granularity
import org.apache.druid.query.aggregation.AggregatorFactory
import org.apache.druid.segment.indexing.DataSchema
import org.apache.druid.segment.indexing.granularity.UniformGranularitySpec
import org.apache.druid.spark.MAPPER
import org.apache.druid.spark.configuration.{Configuration, DruidConfigurationKeys}
import org.apache.druid.spark.registries.ShardSpecRegistry
import org.apache.druid.spark.utils.{Logging, SchemaUtils, SparkUtils}
import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.connector.distributions.{ClusteredDistribution, Distribution, OrderedDistribution, UnspecifiedDistribution}
import org.apache.spark.sql.connector.expressions.SortOrder
import org.apache.spark.sql.connector.metric.CustomMetric
import org.apache.spark.sql.connector.write.{BatchWrite, RequiresDistributionAndOrdering, Write}
import org.apache.spark.sql.types.StructType

import java.util.{List => JList}
import scala.jdk.CollectionConverters.{ListHasAsScala, SeqHasAsJava}

class DruidWrite(
                  sparkSession: SparkSession, // At the very least, use to get session-level configuration
                  schema: StructType,
                  conf: Configuration,
                  queryId: String
                ) extends Write with RequiresDistributionAndOrdering with Logging {
  private val writerConf = conf
    .dive(DruidConfigurationKeys.writerPrefix)
    // TODO: Is this merge still necessary? Or should we put the datasource under the write prefix and skip this?
    .merge(
      Configuration.fromKeyValue(DruidConfigurationKeys.dataSourceKey, conf.getString(DruidConfigurationKeys.dataSourceKey))
    )
  private val dataSchema = DruidWrite.createDataSchemaFromConfiguration(writerConf, schema)
  private val distributionAndOrdering = {
    val shardSpecType = conf.get(DruidConfigurationKeys.shardSpecTypeDefaultKey)
    val shardSpecConf = writerConf // TODO: Choose prefix for partition properties
      .withFallback(Configuration.fromKeyValue(
        DruidConfigurationKeys.targetSegmentSizeInBytesKey,
        sparkSession.sqlContext.getConf("spark.sql.adaptive.advisoryPartitionSizeInBytes"))
      )
    ShardSpecRegistry.getDistribution(shardSpecType, shardSpecConf, dataSchema)
  }

  override def toBatch: BatchWrite = {
    new DruidBatchWrite(schema, conf)
  }

  override def requiredDistribution(): Distribution = {
    // TODO: Previously, we used writer.shardSpecType to allow users to specify the desired shard spec type. We may want
    //  to move to a different key and nested values this time around. In particular, we probably want to expose a
    //  partitioning type option and hide the shard spec option. We could still allow end users to register custom
    //  partitioning logic via the registry pattern.
    distributionAndOrdering.distribution
  }

  override def requiredOrdering(): Array[SortOrder] = {
    // Sort order _within_ partitions
    // TODO: Do we need to sort each dimension in the order they appear in the dimension spec, or will the Druid index
    //  take care of that for us? If the index takes care of it, is there an alternative index we could use that assumes
    //  all rows are already sorted which would be faster and we could require Spark to apply a local sort as well?
    distributionAndOrdering.ordering
  }

  override def advisoryPartitionSizeInBytes(): Long = {
    // If this is set, requiredNumPartitions must be < 1
    // Must not be set if our reported partitioning is unspecified
    conf.dive(DruidConfigurationKeys.writerPrefix) // TODO: Choose prefix for partition properties
      .withFallback(Configuration.fromKeyValue(
        DruidConfigurationKeys.targetSegmentSizeInBytesKey,
        sparkSession.sqlContext.getConf("spark.sql.adaptive.advisoryPartitionSizeInBytes"))
      )
      .get(DruidConfigurationKeys.targetSegmentSizeInBytesKey)
      .map(SparkUtils.parseBytesConfigValue).getOrElse(0)
  }

  override def distributionStrictlyRequired(): Boolean = true

  override def supportedCustomMetrics(): Array[CustomMetric] = {
    // TODO
    Array[CustomMetric]()
  }
}

private[writer] object DruidWrite extends Logging {
  def createDataSchemaFromConfiguration(
                                         conf: Configuration,
                                         schema: StructType
                                       ): DataSchema = {
    val dimensionsStr = conf.get(DruidConfigurationKeys.dimensionsDefaultKey)
    val metrics = MAPPER.readValue[Array[AggregatorFactory]](
      conf.get(DruidConfigurationKeys.metricsDefaultKey),
      new TypeReference[Array[AggregatorFactory]] {}
    )

    val excludedDimensions = conf.get(DruidConfigurationKeys.excludedDimensionsKey)
      .fold(Array.empty[String])(_.split(','))
      .toSeq

    val tsCol = conf.get(DruidConfigurationKeys.timestampColumnDefaultWriterKey)

    val dimensions = generateDimensions(dimensionsStr, metrics.map(_.getName), excludedDimensions, tsCol, schema)
    val dimensionsSpec = DimensionsSpec.builder()
      .setDimensions(dimensions.asJava)
      .setDimensionExclusions(excludedDimensions.asJava)
      .build()

    new DataSchema(
      conf.getString(DruidConfigurationKeys.dataSourceKey),
      new TimestampSpec(
        tsCol,
        conf.get(DruidConfigurationKeys.timestampFormatDefaultWriterKey),
        null // scalastyle:ignore null
      ),
      dimensionsSpec,
      metrics,
      new UniformGranularitySpec(
        Granularity.fromString(conf.get(DruidConfigurationKeys.segmentGranularityDefaultKey)),
        Granularity.fromString(conf.get(DruidConfigurationKeys.queryGranularityDefaultKey)),
        conf.getBoolean(DruidConfigurationKeys.rollUpSegmentsDefaultKey),
        null // scalastyle:ignore null
      ),
      null, // scalastyle:ignore null
      null, // scalastyle:ignore null
      MAPPER
    )
  }

  /**
    * Given a string representation of a list of dimensions (either empty, comma-separated names, or a JSON list of
    * DimensionSchemas), a list of metric column names, a list of excluded dimensions, a timestamp column name, and a
    * Spark schema, return a validated list of DimensionSchemas for a data frame with schema SCHEMA.
    *
    * @param dimensionsStr      A string representing a list of Druid dimensions. If the list is empty, dimensions will be
    *                           inferred using METRICS, EXCLUDEDDIMENSIONS, and TSCOL.
    * @param metrics            A list of metric column names. Used to infer dimensions if DIMENSIONSSTR does not provide a list.
    * @param excludedDimensions A list of dimensions to exclude from the generated list of dimensions. Only used if
    *                           DIMENSIONSTR does not provide a list.
    * @param tsCol              The timestamp column for the source data. Used to infer dimensions if DIMENSIONSSTR does not provide
    *                           a list.
    * @param schema             The schema of the source data frame we're writing. Used to infer dimensions if DIMENSIONSSTR does
    *                           not provide a list and used to validate the dimenions if DIMENSIONSSTR does provide a list.
    * @return The list of Druid DimensionSchemas to use when writing the source data frame as Druid segments.
    */
  def generateDimensions(
                          dimensionsStr: String,
                          metrics: Seq[String],
                          excludedDimensions: Seq[String],
                          tsCol: String,
                          schema: StructType
                        ): Seq[DimensionSchema] = {
    // No dimensions provided, assume all non-excluded non-metric columns are dimensions.
    if (dimensionsStr == DruidConfigurationKeys.dimensionsDefaultKey._2 || dimensionsStr.isEmpty) {
      val nonDimColumns = metrics ++ excludedDimensions :+ tsCol
      val dimensions = schema.fieldNames.filterNot(nonDimColumns.contains(_))

      SchemaUtils.convertStructTypeToDruidDimensionSchema(dimensions, schema)
    } else {
      // If dimensions were provided as a JSON list, parse them directly. Otherwise, infer types
      val parsedDims = if (dimensionsStr.startsWith("[")) {
        MAPPER.readValue[JList[DimensionSchema]](dimensionsStr, new TypeReference[JList[DimensionSchema]] {})
          .asScala
          .toSeq
      } else {
        val dimensions = dimensionsStr.split(",")

        val excessDimensions = dimensions.filterNot(schema.fieldNames.contains(_))
        if (excessDimensions.nonEmpty) {
          logWarn(s"Dimensions contains columns not in source df! Excess columns: ${excessDimensions.mkString(", ")}")
        }

        SchemaUtils.convertStructTypeToDruidDimensionSchema(dimensions, schema)
      }
      SchemaUtils.validateDimensionSpecAgainstSparkSchema(parsedDims, schema)
      parsedDims
    }
  }
}
