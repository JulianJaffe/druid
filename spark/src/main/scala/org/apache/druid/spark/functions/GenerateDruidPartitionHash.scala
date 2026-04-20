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

import com.google.common.hash.Hashing
import org.apache.druid.spark.MAPPER
import org.apache.druid.timeline.partition.HashBasedNumberedShardSpec
import org.apache.spark.sql.catalyst.InternalRow
import org.apache.spark.sql.connector.catalog.functions.{BoundFunction, ScalarFunction, UnboundFunction}
import org.apache.spark.sql.types.{DataType, IntegerType, StructType}

import scala.jdk.CollectionConverters.SeqHasAsJava

class GenerateDruidPartitionHash extends UnboundFunction {

  override def bind(inputType: StructType): BoundFunction = {
    // Need to define a new ScalarFunction for each bind() call since we don't know the length of arguments upfront
    new ScalarFunction[Int] {
      // TODO: Allow specifying non-default HashPartitionFunctions
      override def inputTypes(): Array[DataType] = inputType.fields.map(_.dataType) // When we support non-default hash functions, we'll need to strip out the first arg with the function name

      override def resultType(): DataType = IntegerType

      override def name(): String = GenerateDruidPartitionHash.FunctionName

      override def canonicalName(): String = s"druid.${name()}"

      override def produceResult(input: InternalRow): Int = {
        // TODO: Test how this handles null input elements
        // Type and extract the input into an array of values to hash
        val hashCols = inputType.fields.zipWithIndex.map{f => input.get(f._2, f._1.dataType)}
        val groupKey = HashBasedNumberedShardSpec.serializeGroupKey(MAPPER, hashCols.toSeq.asJava)
        // TODO: HashPartitionFunction buckets as well (e.g. adds % num_buckets), but we want to defer the determination
        //  of the number of buckets to AQE/Spark. This is currently the implementation of the default MURMUR3_32_ABS
        //  hash partitioner in Druid, but this is a very brittle tie to that implementation detail
        Hashing.murmur3_32.hashBytes(groupKey).asInt
      }

      // TODO: Confirm
      override def isResultNullable: Boolean = false
    }
  }

  override def description(): String = s"${name()}: (value, ...) => hash: long"

  override def name(): String = GenerateDruidPartitionHash.FunctionName
}

object GenerateDruidPartitionHash {
  private[druid] def FunctionName = "murmur3_32_abs"
}
