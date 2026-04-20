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

import org.apache.druid.spark.MAPPER
import org.apache.druid.spark.configuration.{Configuration, DruidConfigurationKeys, DruidDataWriterConfiguration}
import org.apache.spark.sql.catalyst.InternalRow
import org.apache.spark.sql.connector.write.{DataWriter, DataWriterFactory, PhysicalWriteInfo}
import org.apache.spark.sql.types.StructType

class DruidDataWriterFactory(
                              schema: StructType,
                              info: PhysicalWriteInfo,
                              conf: Configuration,
                              writeTime: String
                            ) extends DataWriterFactory {
  override def createWriter(partitionId: Int, taskId: Long): DataWriter[InternalRow] = {
    // The table name isn't name spaced, so we add it to the sub-conf here
    val writerConf = conf
      .dive(DruidConfigurationKeys.writerPrefix)
      .merge(
        Configuration.fromKeyValue(DruidConfigurationKeys.dataSourceKey, conf.getString(DruidConfigurationKeys.dataSourceKey))
      )
    val version = writerConf.get(DruidConfigurationKeys.versionKey, writeTime)

    // TODO: Move this up to DruidWrite and pass it along
    val dataSchema = DruidWrite.createDataSchemaFromConfiguration(writerConf, schema)

    new DruidDataWriter(
      DruidDataWriterConfiguration(
        dataSource = conf.getString(DruidConfigurationKeys.dataSourceKey),
        partitionId = partitionId,
        schema = schema,
        dataSchemaSerialized = MAPPER.writeValueAsString(dataSchema),
        shardSpecType = writerConf.get(DruidConfigurationKeys.shardSpecTypeDefaultKey),
        shardSpecConf = writerConf.dive(DruidConfigurationKeys.shardSpecPrefix),
        indexSpecConf = writerConf.dive(DruidConfigurationKeys.indexSpecPrefix),
        rowsPerPersist = writerConf.getInt(DruidConfigurationKeys.rowsPerPersistDefaultKey),
        deepStorageType = writerConf.get(DruidConfigurationKeys.deepStorageTypeDefaultKey),
        properties = conf,
        version = version,
        writeCompactSketches = writerConf.getBoolean(DruidConfigurationKeys.useCompactSketchesDefaultKey),
        useDefaultNullHandling = writerConf.getBoolean(DruidConfigurationKeys.useDefaultValueForNullDefaultKey)
      )
    )
  }
}
