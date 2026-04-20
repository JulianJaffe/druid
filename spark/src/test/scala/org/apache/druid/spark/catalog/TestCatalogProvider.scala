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

import org.apache.druid.java.util.common.granularity.Granularity
import org.apache.druid.spark.utils.SparkUtils
import org.apache.druid.spark.v2.DruidDataSourceV2TestUtils
import org.apache.druid.spark.v2.DruidTable
import org.apache.spark.sql.util.CaseInsensitiveStringMap

class TestCatalogProvider extends DruidCatalogProvider with DruidDataSourceV2TestUtils {

  override def initialize(options: CaseInsensitiveStringMap): Unit = {
    // Do nothing
  }

  override def getDataSource(name: String): DruidTable = {
    new DruidTable(
      name,
      schema,
      Some(Array(
        SparkUtils.getBucketExpression(timestampColumn, Granularity.fromString(segmentGranularity)
      ))),
      columnTypes
    )
  }

  override def listDataSources(namespace: Array[String]): Array[String] = {
    Array(dataSource)
  }
}
