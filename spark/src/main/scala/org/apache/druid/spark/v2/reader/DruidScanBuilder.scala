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

import org.apache.druid.spark.configuration.{Configuration, DruidConfigurationKeys}
import org.apache.druid.spark.utils.{FilterUtils, Logging}
import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.connector.read.{Scan, ScanBuilder, SupportsPushDownFilters, SupportsPushDownRequiredColumns}
import org.apache.spark.sql.sources.Filter
import org.apache.spark.sql.types.StructType

class DruidScanBuilder(
                        sparkSession: SparkSession,
                        conf: Configuration,
                        var schema: StructType,
                        columnTypes: Option[Set[String]]
                      ) extends ScanBuilder with SupportsPushDownFilters with SupportsPushDownRequiredColumns
  with Logging {
  private var filters: Array[Filter] = Array.empty

  override def build(): Scan = new DruidScan(sparkSession, schema, conf, filters, columnTypes)

  override def pushFilters(filters: Array[Filter]): Array[Filter] = {
    val useSqlCompatibleNullHandling = !conf.getBoolean(DruidConfigurationKeys.useDefaultValueForNullDefaultKey)
    filters.partition(FilterUtils.isSupportedFilter(_, schema, useSqlCompatibleNullHandling)) match {
      case (supported, unsupported) =>
        this.filters = supported
        unsupported
    }
  }

  override def pushedFilters(): Array[Filter] = filters

  override def pruneColumns(requiredSchema: StructType): Unit = {
    if (requiredSchema.nonEmpty) {
      schema = requiredSchema
    }
  }
}
