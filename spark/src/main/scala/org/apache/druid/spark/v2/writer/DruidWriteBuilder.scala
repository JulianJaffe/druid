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

import org.apache.druid.spark.configuration.{Configuration, DruidConfigurationKeys}
import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.connector.write.{SupportsDynamicOverwrite, Write, WriteBuilder}
import org.apache.spark.sql.types.StructType

class DruidWriteBuilder(
                         sparkSession: SparkSession,
                         schema: StructType,
                         configuration: Configuration,
                         queryId: String
                       ) extends WriteBuilder with SupportsDynamicOverwrite {
  override def build(): Write = {
    val (isValid, message) = DruidWriteBuilder.validateWriteConfig(configuration)
    require(isValid, message)
    new DruidWrite(sparkSession, schema, configuration, queryId)
  }

  override def overwriteDynamicPartitions(): WriteBuilder = {
    this
  }
}

object DruidWriteBuilder {
  private val AllowedTimestampFormats = Set[String]("iso", "auto", "numeric")

  private[writer] def validateWriteConfig(config: Configuration): (Boolean, String) = {
    // TODO: Additional validations
    /* Timestamp format, if provided, must be one of iso, auto, or numeric (see
     * https://druid.apache.org/docs/latest/ingestion/ingestion-spec#timestampspec for list of options). The reason we
     * need to do this is that we request a sort from Catalyst based on the timestamp column, and if a user provides a
     * timestamp format that does not sort cleanly (for instance, dd-MM-yyy), we may incorrectly partition data. If
     * users want to use a non-sortable date time format, they should explicitly convert the desired column into a
     * supported column type before calling write().
     */
    if (!AllowedTimestampFormats.contains(config.get(DruidConfigurationKeys.timestampFormatDefaultWriterKey))) {
      (false,
        s"${DruidConfigurationKeys.writerTimestampFormatKey} must be one of [${DruidWriteBuilder.AllowedTimestampFormats.mkString(", ")}]!")
    } else {
      (true, "")
    }
  }
}
