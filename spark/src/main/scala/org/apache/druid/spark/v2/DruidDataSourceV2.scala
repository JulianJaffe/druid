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

import org.apache.druid.java.util.common.granularity.Granularity
import org.apache.druid.spark.clients.DruidMetadataClient
import org.apache.druid.spark.configuration.{Configuration, DruidConfigurationKeys}
import org.apache.druid.spark.functions.BucketGranularity
import org.apache.druid.spark.utils.{Logging, SparkUtils}
import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.connector.catalog.{Identifier, SupportsCatalogOptions, Table, TableProvider}
import org.apache.spark.sql.connector.expressions.{Expressions, Transform}
import org.apache.spark.sql.sources.DataSourceRegister
import org.apache.spark.sql.types.StructType
import org.apache.spark.sql.util.CaseInsensitiveStringMap

import java.util.{Map => JMap}

class DruidDataSourceV2 extends TableProvider with DataSourceRegister with SupportsCatalogOptions with Logging {
  private lazy val spark = SparkSession.active
  private lazy val catalogManager = spark.sessionState.catalogManager
  private lazy val catalog = catalogManager.listCatalogs(None).map(catalogManager.catalog).collectFirst {
    case catalog:  DruidCatalog => catalog
  }.getOrElse(throw new IllegalStateException("Must define a DruidCatalog to load druid data sources!"))

  override def shortName(): String = "druid"

  override def inferSchema(options: CaseInsensitiveStringMap): StructType = {
    val table = getTable(null, null, options.asCaseSensitiveMap())
    table.schema()
  }

  override def getTable(schema: StructType, partitioning: Array[Transform], properties: JMap[String, String]): Table = {
    val dataSourceName = Configuration(properties).getString(DruidConfigurationKeys.dataSourceKey)
    catalog.loadTable(DruidIdentifier(name = dataSourceName))
    // new DruidTable(dataSourceName, schema, Some(partitioning), None)
  }

  // TODO
  override def inferPartitioning(options: CaseInsensitiveStringMap): Array[Transform] = {
   /*
    // 1. If segment granularity is set in options, use that
    // 2. Otherwise, query Druid
    // 3. TODO: Handle variable segment intervals

    val conf = Configuration(options)
    val dataSourceName = conf.getString(DruidConfigurationKeys.dataSourceKey)

    if (conf.isPresent(DruidConfigurationKeys.writerPrefix, DruidConfigurationKeys.segmentGranularityKey)) {
      // Segment granularity is set in options, use it
      Array[Transform](SparkUtils.getBucketExpression("__time", Granularity.fromString( // TODO: Make __time a constant
        conf.dive(DruidConfigurationKeys.writerPrefix).get(DruidConfigurationKeys.segmentGranularityDefaultKey)
      )))
    } else {
      // TODO: Get partitioning information about data source
      //DruidMetadataClient(conf).getSegmentPayloads()
      Array.empty[Transform]
    }*/

    val table = getTable(null, null, options) // scalastyle:ignore null
    table.partitioning()
  }

  override def supportsExternalMetadata(): Boolean = false

  override def extractIdentifier(options: CaseInsensitiveStringMap): Identifier = {
    // TODO: Is "path" a constant anywhere in Spark code we can refer to?
    // TODO: Should we check if both `path` and `datasource` are set and raise an error if they don't match?
    Identifier.of(Array.empty, options.get("path"))
  }

  override def extractCatalog(options: CaseInsensitiveStringMap): String = {
    DruidDataSourceV2ShortName // TODO: Make this configurable
  }
}
