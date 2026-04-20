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

package org.apache.druid.spark.utils

import org.apache.druid.java.util.common.granularity.Granularity
import org.apache.druid.spark.MAPPER
import org.apache.druid.spark.functions.BucketGranularity
import org.apache.spark.sql.connector.expressions.{Expression, Expressions, NullOrdering, SortDirection, SortOrder, Transform}

object SparkUtils {
  def getBucketExpression(tsColumn: String, granularity: Granularity): Transform = {
    Expressions.apply(
      BucketGranularity.FunctionName,
      Expressions.column(tsColumn),
      // Serialize the granularity instead of converting to a simple GranularityType to support arbitrary granularities
      Expressions.literal(MAPPER.writeValueAsString(granularity))
    )
  }

  def getSortOrderFromColumnName(column: String): SortOrder = {
    getSortOrderFromExpression(Expressions.column(column))
  }

  def getSortOrderFromExpression(expr: Expression): SortOrder = {
    new SortOrder {
      override def expression(): Expression = expr

      override def direction(): SortDirection = SortDirection.ASCENDING

      // TODO: Confirm if nulls should sort first or last
      override def nullOrdering(): NullOrdering = NullOrdering.NULLS_LAST
    }
  }

  def parseBytesConfigValue(value: String): Long = {
    val components = value.split("[A-Za-z]+")
    if (components.length == 1) {
      components.head.trim.toLong
    } else if (components.length == 2) {
      val unit = components(1)
      val multiplier = unit match {
        case "b" | "B" => 1
        case "KB" | "kb" | "KiB" | "kib" => 1024
        case "MB" | "mb" | "MiB" | "mib" => 1024 * 1024
        case "GB" | "gb" | "GiB" | "gib" => 1024 * 1024 * 1024
        case _ => throw new IllegalArgumentException(s"Unparseable config value $value!")
      }
      components.head.toLong * multiplier
    } else {
      throw new IllegalArgumentException(s"Unparseable config value $value!")
    }
  }
}
