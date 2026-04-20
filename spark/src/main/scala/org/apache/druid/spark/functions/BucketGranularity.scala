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

package org.apache.druid.spark.functions

import org.apache.druid.java.util.common.granularity.Granularity
import org.apache.druid.spark.MAPPER
import org.apache.spark.sql.SparkSessionExtensions
import org.apache.spark.sql.catalyst.{FunctionIdentifier, InternalRow}
import org.apache.spark.sql.catalyst.expressions.{Expression, ExpressionInfo, V2ExpressionUtils}
import org.apache.spark.sql.connector.catalog.functions.{BoundFunction, ScalarFunction, UnboundFunction}
import org.apache.spark.sql.types.{DataType, LongType, StringType, StructType}
import org.apache.spark.unsafe.types.UTF8String

object BucketGranularity extends ScalarFunction[Long] with UnboundFunction {
  override def bind(inputType: StructType): BoundFunction = {
    if (inputType.fields.length != 2) {
      throw new UnsupportedOperationException(s"bucket_granularity requires two args, got ${inputType.fields.length}!")
    }
    if (inputType.head.dataType != LongType) {
      throw new UnsupportedOperationException(s"timestamp must be LongType, got ${inputType.head.dataType}!")
    }
    if (inputType(1).dataType != StringType) {
      throw new UnsupportedOperationException(s"granularity must be StringType, got ${inputType(1).dataType}!")
    }
    this
  }

  override def description(): String = s"${name()}: (timestamp: long, granularity: string) => bucket_granularity: long"

  override def inputTypes(): Array[DataType] = Array[DataType](LongType, StringType)

  override def resultType(): DataType = LongType

  override def name(): String = FunctionName

  override def canonicalName(): String = s"druid.${name()}"

  def invoke(timestamp: Long, granularity: UTF8String): Long = {
    // Granularity must be wrapped in quotes (i.e. lit("\"DAY\""), not lit("DAY"). All these concatenations are probably
    // expensive to compute over and over for every row in a dataframe, so it may make more sense to offer default
    // functions for some base granularities (i.e. bucket_day, bucket_minute, bucket_hour, etc.) and then document that
    // this function must take in a quoted string and surface this requirement when users inevitably pass in an unquoted
    // string as they should be able to do.
    if(!granularity.matchAt(UTF8StringDoubleQuote, 0)) {
      MAPPER.readValue[Granularity](
        UTF8String.concat(UTF8StringDoubleQuote, granularity, UTF8StringDoubleQuote).toString, classOf[Granularity]
      ).bucketStart(timestamp)
    } else {
      MAPPER.readValue[Granularity](granularity.toString, classOf[Granularity]).bucketStart(timestamp)
    }
  }

  /*override def produceResult(input: InternalRow): Long = {
    if (input.isNullAt(0) || input.isNullAt(1)) {
      null // scalastyle:ignore null
    } else {
      invoke(input.getLong(0), input.getUTF8String(1))
    }
  }*/

  private[functions] def toFunctionDescription: SparkSessionExtensions#FunctionDescription = {
    (
      FunctionIdentifier(FunctionName),
      new ExpressionInfo(getClass.getName, name()),
      (children: Seq[Expression]) => V2ExpressionUtils.resolveScalarFunction(this, children)
    )
  }

  private[druid] val FunctionName = "bucket_granularity"

  private val UTF8StringDoubleQuote = UTF8String.fromString("\"")
}
