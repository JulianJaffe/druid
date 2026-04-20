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

package org.apache.druid.spark.registries

import com.fasterxml.jackson.databind.introspect.AnnotatedClassResolver
import org.apache.druid.data.input.StringTuple
import org.apache.druid.java.util.common.IAE
import org.apache.druid.segment.indexing.DataSchema
import org.apache.druid.spark.MAPPER
import org.apache.druid.spark.configuration.{Configuration, DruidConfigurationKeys}
import org.apache.druid.spark.functions.GenerateDruidPartitionHash
import org.apache.druid.spark.utils.Logging
import org.apache.druid.spark.utils.SparkUtils
import org.apache.druid.spark.v2.writer.DistributionAndOrdering
import org.apache.druid.timeline.partition.{BuildingDimensionRangeShardSpec, BuildingHashBasedNumberedShardSpec, BuildingNumberedShardSpec, BuildingShardSpec, BuildingSingleDimensionShardSpec, DimensionRangeShardSpec, HashBasedNumberedShardSpec, HashPartitionFunction, LinearShardSpec, NumberedShardSpec, ShardSpec, SingleDimensionShardSpec}
import org.apache.spark.sql.connector.distributions.{Distribution, Distributions}
import org.apache.spark.sql.connector.expressions.{Expression, Expressions, SortOrder}

import scala.collection.mutable
import scala.jdk.CollectionConverters.{CollectionHasAsScala, SeqHasAsJava}

object ShardSpecRegistry extends Logging {
  // TODO: Shard specs need to provide an ordering and distribution this time around
  private val registeredShardSpecCreationFunctions: mutable.HashMap[String,
    Configuration => ShardSpec] =  new mutable.HashMap()
  private val registeredShardSpecUpdateFunctions: mutable.HashMap[String, (ShardSpec, Int, Int) => ShardSpec] =
    new mutable.HashMap()
  private var shardSpecClassToTypeNameMap: Map[Class[_], String] = Map[Class[_], String]()
  private val registeredShardSpecDistributionFunctions: mutable.HashMap[String, (Configuration, DataSchema) => DistributionAndOrdering] =
    new mutable.HashMap()

  /**
    * Register creation and update functions for Shard Specs of type SHARDSPECTYPE.
    *
    * @param shardSpecType The shard spec type to register creation and update functions for. This type should match
    *                      the shard spec's Jackson subtype.
    * @param shardSpecCreationFunc A function that takes a Map[String, String] of partition properties and returns a
    *                              shard spec derived from those properties.
    * @param shardSpecUpdateFunc A function that takes a ShardSpec, a new partition number, and a total number of
    *                            partitions and returns a new ShardSpec matching the input shard spec with its partition
    *                            number and total partitions updated to match the other arguments.
    */
  def register(
                shardSpecType: String,
                shardSpecCreationFunc: Configuration => ShardSpec,
                shardSpecUpdateFunc: (ShardSpec, Int, Int) => ShardSpec,
                shardSpecDistributionFunc: (Configuration, DataSchema) => DistributionAndOrdering // TODO: Rename
              ): Unit = {
    registeredShardSpecCreationFunctions(shardSpecType) = shardSpecCreationFunc
    registeredShardSpecUpdateFunctions(shardSpecType) = shardSpecUpdateFunc
    registeredShardSpecDistributionFunctions(shardSpecType) = shardSpecDistributionFunc
  }

  def registerByType(shardSpecType: String): Unit = {
    if (!registeredShardSpecCreationFunctions.contains(shardSpecType)
      && knownTypes.contains(shardSpecType)) {
      val funcs = knownTypes(shardSpecType)
      register(shardSpecType, funcs._1, funcs._2, funcs._3)
    }
  }

  def createShardSpec(
                       shardSpecType: String,
                       shardSpecProperties: Configuration
                     ): ShardSpec = {
    if (!registeredShardSpecCreationFunctions.contains(shardSpecType)) {
      if (knownTypes.keySet.contains(shardSpecType)) {
        registerByType(shardSpecType)
      } else {
        throw new IAE("No registered shard spec creator function for shard spec type %s",
          shardSpecType)
      }
    }
    registeredShardSpecCreationFunctions(shardSpecType)(shardSpecProperties)
  }

  /**
    * Given a source ShardSpec SPEC, a partition number PARTITIONNUM, and the total number of partitions for a segment
    * NUMPARTITIONS, returns a shard spec sharing the same shard-spec specific properties with SPEC but with the
    * partition number and number of core partitions overwritten to match this function's arguments.
    *
    * @param spec The source spec to use as a base
    * @param partitionNum The new partition number to assign to the returned shard spec
    * @param numPartitions The new number of core partitions to assign to the returned shard spec
    * @return A ShardSpec of the same type as SPEC, but with the partition number and number of core partitions updated
    *         to match PARTITIONNUM and NUMPARTITIONS.
    */
  def updateShardSpec(
                       spec: ShardSpec,
                       partitionNum: Int,
                       numPartitions: Int
                     ): ShardSpec = {
    val shardSpecType = getShardSpecTypeFromClass(spec)
    if (!registeredShardSpecUpdateFunctions.contains(shardSpecType)) {
      if (knownTypes.keySet.contains(shardSpecType)) {
        registerByType(shardSpecType)
      } else {
        throw new IAE("No registered shard spec updater function for shard spec type %s",
          shardSpecType)
      }
    }
    registeredShardSpecUpdateFunctions(shardSpecType)(spec, partitionNum, numPartitions)
  }

  def getDistribution(
                       shardSpecType: String,
                       partitionProperties: Configuration,
                       dataSchema: DataSchema
                     ): DistributionAndOrdering = {
    if (!registeredShardSpecDistributionFunctions.contains(shardSpecType)) {
      if (knownTypes.keySet.contains(shardSpecType)) {
        registerByType(shardSpecType)
      } else {
        throw new IAE("No registered shard spec distribution function for shard spec type %s",
          shardSpecType)
      }
    }
    registeredShardSpecDistributionFunctions(shardSpecType)(partitionProperties, dataSchema)
  }

  private[registries] def getShardSpecTypeFromClass(shardSpec: ShardSpec): String = {
    val clazz = shardSpec.getClass
    if (shardSpecClassToTypeNameMap.contains(clazz)) {
      shardSpecClassToTypeNameMap(clazz)
    }  else if (shardSpec.isInstanceOf[BuildingShardSpec[_]]) {
      // Using a patterb match instead of extracting the generic type and passing that type though
      // shardSpecClassToTypeNameMap for easier future translation to Java
      shardSpec match {
        case _: BuildingNumberedShardSpec => "numbered"
        case _: BuildingHashBasedNumberedShardSpec => "hashed"
        case _: BuildingSingleDimensionShardSpec => "single"
        case _: BuildingDimensionRangeShardSpec => "range"
      }
    } else {
      val introspector = MAPPER.getDeserializationConfig.getAnnotationIntrospector
      shardSpecClassToTypeNameMap = introspector.findSubtypes(
        AnnotatedClassResolver.resolveWithoutSuperTypes(MAPPER.getDeserializationConfig, classOf[ShardSpec])
      ).asScala.map(t => t.getType -> t.getName).toMap
      // Staying away from functional programming of exceptions for more mutual intelligibility with Java
      if (!shardSpecClassToTypeNameMap.contains(clazz)) {
        throw new IAE(s"Unable to determine appropriate subtype for ShardSpec class ${clazz.toString}!" +
          s" Has it been registered with either this registry or with Jackson?")
      }
      shardSpecClassToTypeNameMap(clazz)
    }
  }

  private val knownTypes: Map[String, (
    Configuration => ShardSpec,
      (ShardSpec, Int, Int) => ShardSpec,
      (Configuration, DataSchema) => DistributionAndOrdering
    )] = Map[String, (
    Configuration => ShardSpec,
      (ShardSpec, Int, Int) => ShardSpec,
      (Configuration, DataSchema) => DistributionAndOrdering)](
      "hashed" -> ((properties: Configuration) =>
        new BuildingHashBasedNumberedShardSpec(
          0,
          0,
          0,
          properties.get(DruidConfigurationKeys.partitionDimensionsKey).map(_.split(",").toList.asJava).orNull,
          HashPartitionFunction.fromString(properties.get(DruidConfigurationKeys.hashPartitionFunctionDefaultKey)),
          MAPPER
        ),
        (baseSpec: ShardSpec, partitionNum: Int, numPartitions: Int) => {
          val spec = baseSpec.asInstanceOf[BuildingHashBasedNumberedShardSpec]
          // Creating a new ShardSpec instead of using spec.convert because we need to change the partition num as well
          new HashBasedNumberedShardSpec(
            partitionNum,
            numPartitions,
            partitionNum,
            numPartitions,
            spec.getPartitionDimensions,
            spec.getPartitionFunction,
            MAPPER
          )
        },
        (properties: Configuration, dataSchema: DataSchema) => {
          val partitionDimensions = properties
            .get(DruidConfigurationKeys.partitionDimensionsKey)
            .map(_.split(",").toList)
            .getOrElse(Seq[String]()).map(Expressions.column)
          DistributionAndOrdering(
            Distributions.clustered(
              Array(
                // bucketed time
                SparkUtils.getBucketExpression(
                  properties(DruidConfigurationKeys.writerTimestampColumnKey),
                  dataSchema.getGranularitySpec.getSegmentGranularity
                ),
                // Hash partition
                Expressions.apply(GenerateDruidPartitionHash.FunctionName, partitionDimensions: _*)
              )
            ),
            Array(SparkUtils.getSortOrderFromColumnName(properties(DruidConfigurationKeys.writerTimestampColumnKey)))
          )
        }
      ),
      "linear" -> ((_: Configuration) =>
        new LinearShardSpec(0),
        (_: ShardSpec, partitionNum: Int, _: Int) => new LinearShardSpec(partitionNum),
        (properties: Configuration, dataSchema: DataSchema) =>
          DistributionAndOrdering(
            Distributions.clustered(
              Array(
                // bucketed time
                SparkUtils.getBucketExpression(
                  properties(DruidConfigurationKeys.writerTimestampColumnKey),
                  dataSchema.getGranularitySpec.getSegmentGranularity
                )
              )
            ),
            Array(SparkUtils.getSortOrderFromColumnName(properties(DruidConfigurationKeys.writerTimestampColumnKey)))
          )
      ),
      "numbered" -> ((_: Configuration) =>
        new BuildingNumberedShardSpec(0),
        (_: ShardSpec, partitionNum: Int, numPartitions: Int) =>
          new NumberedShardSpec(
            partitionNum,
            numPartitions
          ),
        (properties: Configuration, dataSchema: DataSchema) =>
          DistributionAndOrdering(
            Distributions.clustered(
              Array(
                // bucketed time
                SparkUtils.getBucketExpression(
                  properties(DruidConfigurationKeys.writerTimestampColumnKey),
                  dataSchema.getGranularitySpec.getSegmentGranularity
                )
              )
            ),
            Array(SparkUtils.getSortOrderFromColumnName(properties(DruidConfigurationKeys.writerTimestampColumnKey)))
          )
      ),
      "single" -> ((properties: Configuration) => {
        logWarn(s"SingleDimShardSpec conf: $properties")
        new BuildingSingleDimensionShardSpec(
          0, // TODO: Do we need a different bucket id?
          properties.get(DruidConfigurationKeys.dimensionKey).orNull,
          properties.get(DruidConfigurationKeys.startKey).orNull,
          properties.get(DruidConfigurationKeys.endKey).orNull,
          0
        )
      },
        (baseSpec: ShardSpec, partitionNum: Int, numPartitions: Int) => {
          val spec = baseSpec.asInstanceOf[BuildingSingleDimensionShardSpec]
          new SingleDimensionShardSpec(
            spec.getDimension, spec.getStart, spec.getEnd, partitionNum, numPartitions
          )
        },
        (properties: Configuration, dataSchema: DataSchema) => {
          // Cluster by bucket granularity, sort across partitions within those clusters by query granularity and our
          // single partition dimension, sort _within_ partitions by query granularity and our single partition dim
          DistributionAndOrdering(
            Distributions.ordered(
              Array(
                SparkUtils.getSortOrderFromExpression(
                  SparkUtils.getBucketExpression(
                    properties(DruidConfigurationKeys.writerTimestampColumnKey),
                    dataSchema.getGranularitySpec.getSegmentGranularity
                  )
                ),
                SparkUtils.getSortOrderFromColumnName(properties(DruidConfigurationKeys.writerTimestampColumnKey)),
                SparkUtils.getSortOrderFromColumnName(properties.getString(DruidConfigurationKeys.dimensionKey))
              )
            ),
            Array(
              SparkUtils.getSortOrderFromColumnName(properties(DruidConfigurationKeys.writerTimestampColumnKey)),
              SparkUtils.getSortOrderFromColumnName(properties.getString(DruidConfigurationKeys.dimensionKey))
            )
          )
        }
      ),
    "range" -> ((properties: Configuration) =>
      new BuildingDimensionRangeShardSpec(
        0, // TODO: Do we need a different bucket id?
        properties.get(DruidConfigurationKeys.dimensionsKey).map(_.split(",").toSeq.asJava).orNull,
        properties.get(DruidConfigurationKeys.startKey).map(tuple => new StringTuple(tuple.split(","))).orNull,
        properties.get(DruidConfigurationKeys.endKey).map(tuple => new StringTuple(tuple.split(","))).orNull,
        0
      ),
      (baseSpec: ShardSpec, partitionNum: Int, numPartitions: Int) => {
        val spec = baseSpec.asInstanceOf[BuildingDimensionRangeShardSpec]
        new DimensionRangeShardSpec(
          spec.getDimensions, spec.getStartTuple, spec.getEndTuple, partitionNum, numPartitions
        )
      },
      (properties: Configuration, dataSchema: DataSchema) => {
        // Cluster by bucket granularity, sort across partitions within those clusters by query granularity and our
        // range partition dimensions, sort _within_ partitions by query granularity and our range partition dims
        val partitionCols = properties(DruidConfigurationKeys.dimensionsKey).split(",")
          .map(SparkUtils.getSortOrderFromColumnName)
        DistributionAndOrdering(
          Distributions.ordered(
            Array(
              SparkUtils.getSortOrderFromExpression(
                SparkUtils.getBucketExpression(
                  properties(DruidConfigurationKeys.writerTimestampColumnKey),
                  dataSchema.getGranularitySpec.getSegmentGranularity
                )
              ),
              SparkUtils.getSortOrderFromColumnName(properties(DruidConfigurationKeys.writerTimestampColumnKey))
            ) ++ partitionCols
          ),
          Array(
            SparkUtils.getSortOrderFromColumnName(properties(DruidConfigurationKeys.writerTimestampColumnKey))
          ) ++ partitionCols
        )
      }
    )
    // TODO: NumberedOverwrite? Can we take advantage of this? What about Tombstone?
    )
}
