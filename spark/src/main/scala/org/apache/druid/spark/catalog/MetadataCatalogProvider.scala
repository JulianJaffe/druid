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

package org.apache.druid.spark.catalog

import org.apache.druid.spark.clients.DruidMetadataClient
import org.apache.druid.spark.configuration.Configuration
import org.apache.druid.spark.utils.SchemaUtils
import org.apache.druid.spark.v2.DruidTable
import org.apache.spark.sql.util.CaseInsensitiveStringMap

class MetadataCatalogProvider extends DruidCatalogProvider {
  private var conf: Configuration = _
  private var druidMetadataClient: DruidMetadataClient = _

  override def initialize(options: CaseInsensitiveStringMap): Unit = {
    this.conf = Configuration(options)
    this.druidMetadataClient = DruidMetadataClient(conf)
  }

  override def getDataSource(name: String): DruidTable = {
    val cols = druidMetadataClient.getDataSourceSchema(name)
    val schema = SchemaUtils.convertDruidSchemaToSparkSchema(cols.toMap)
    val partitioning = None // TODO: Need to query sys.segments table for the data source to get shardSpecs
    val druidColumnTypes = cols.map(_._2._1).toSet
    new DruidTable(name, schema, partitioning, Some(druidColumnTypes))
  }

  override def listDataSources(namespace: Array[String]): Array[String] = {
    druidMetadataClient.getDataSources.toArray
  }
}
