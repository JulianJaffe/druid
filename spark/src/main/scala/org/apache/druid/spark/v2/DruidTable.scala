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

package org.apache.druid.spark.v2

import org.apache.druid.spark.configuration.{Configuration, DruidConfigurationKeys}
import org.apache.druid.spark.utils.Logging
import org.apache.druid.spark.v2.reader.DruidScanBuilder
import org.apache.druid.spark.v2.writer.DruidWriteBuilder
import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.connector.catalog.{SupportsRead, SupportsWrite, Table, TableCapability}
import org.apache.spark.sql.connector.expressions.Transform
import org.apache.spark.sql.connector.expressions.filter.{AlwaysFalse, Predicate}
import org.apache.spark.sql.connector.read.ScanBuilder
import org.apache.spark.sql.connector.write.{LogicalWriteInfo, SupportsOverwriteV2, WriteBuilder}
import org.apache.spark.sql.types.StructType
import org.apache.spark.sql.util.CaseInsensitiveStringMap

import java.util.{Set => JSet}
import scala.jdk.CollectionConverters.SetHasAsJava


/**
  * Druid calls its tables data sources, but we use the Spark naming convention here for clarity
  */
class DruidTable(
                  name: String,
                  schema: StructType,
                  partitioning: Option[Array[Transform]],
                  druidColumnTypes: Option[Set[String]]
                ) extends Table with SupportsRead with SupportsWrite with Logging {
  private val spark = SparkSession.active

  def this(
             options: Configuration,
             schema: StructType,
             partitioning: Option[Array[Transform]],
             druidColumnTypes: Option[Set[String]]
           ) = {
    this(
      options.getString(DruidConfigurationKeys.dataSourceKey),
      schema,
      partitioning,
      druidColumnTypes
    )
  }

  override def name(): String = {
    name
  }

  override def capabilities(): JSet[TableCapability] = DruidTable.SupportedCapabilities

  override def newScanBuilder(caseInsensitiveStringMap: CaseInsensitiveStringMap): ScanBuilder = {
    // TODO: Is "path" set as a constant anywhere in Spark code we can pull out?
    val conf = if (caseInsensitiveStringMap.containsKey("path")) {
      Configuration(caseInsensitiveStringMap)
        .merge(Configuration.fromKeyValue(DruidConfigurationKeys.dataSourceKey, caseInsensitiveStringMap.get("path")))
    } else {
      Configuration(caseInsensitiveStringMap)
    }
    new DruidScanBuilder(spark, conf, schema, druidColumnTypes)
  }

  override def newWriteBuilder(logicalWriteInfo: LogicalWriteInfo): WriteBuilder = {
    // TODO: Do we need to add datasource name or any other information to logicalWriteInfo.option() before we pass it along?
    new DruidWriteBuilder(
      spark, logicalWriteInfo.schema(), Configuration(logicalWriteInfo.options()), logicalWriteInfo.queryId()
    )
  }

  // TODO: Can we align definitions of partitioning?
  override def partitioning(): Array[Transform] = {
    // For now, only support one type of segment partitioning
    // First physical partition: segment granularity
    // Second physical partition: TODO, based on shard spec partition logic
    // In the future, we'll need to update the bucketing expression logic to handle variable segment granularity etc.
    partitioning.getOrElse(super.partitioning()) // TODO: Handle orElse case
  }

  override def schema(): StructType = schema
}

object DruidTable {
  private val SupportedCapabilities = Set(
    TableCapability.BATCH_READ,
    TableCapability.BATCH_WRITE,
    TableCapability.OVERWRITE_DYNAMIC,
    TableCapability.ACCEPT_ANY_SCHEMA // TODO: Figure out what this actually does under the hood
  ).asJava
}
