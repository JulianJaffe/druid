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

import org.apache.druid.spark.catalog.DruidCatalogProvider
import org.apache.druid.spark.configuration.{Configuration, DruidConfigurationKeys}
import org.apache.druid.spark.functions.{BucketGranularity, GenerateDruidPartitionHash}
import org.apache.druid.spark.utils.Logging
import org.apache.spark.sql.catalyst.analysis.{NoSuchFunctionException, NoSuchNamespaceException}
import org.apache.spark.sql.connector.catalog.functions.UnboundFunction
import org.apache.spark.sql.connector.catalog.{FunctionCatalog, Identifier, Table, TableCatalog, TableChange}
import org.apache.spark.sql.connector.expressions.Transform
import org.apache.spark.sql.types.StructType
import org.apache.spark.sql.util.CaseInsensitiveStringMap

import java.util.concurrent.atomic.AtomicBoolean
import java.util.{Locale, Map => JMap}
import scala.jdk.CollectionConverters.MapHasAsScala

// TODO: Investigate StagingTableCatalog as well
class DruidCatalog extends TableCatalog with FunctionCatalog with Logging {
  private var catalogName: String = _
  private var options: CaseInsensitiveStringMap = _
  private var catalogProvider: DruidCatalogProvider = _
  private val functions: Map[String, UnboundFunction] = Map(
    BucketGranularity.FunctionName -> BucketGranularity,
    GenerateDruidPartitionHash.FunctionName -> new GenerateDruidPartitionHash
  )

  private val isInitialized: AtomicBoolean = new AtomicBoolean(false)

  override def initialize(name: String, options: CaseInsensitiveStringMap): Unit = {
    logInfo(s"Initializing DruidCatalog with name $name")
    catalogName = name
    this.options = options
    val conf = Configuration(options)
    val catalogProviderClass = conf.get(DruidConfigurationKeys.catalogClientClassDefaultKey)
    logInfo(s"DruidCatalog: Catalog provider class $catalogProviderClass")
    catalogProvider = Class.forName(catalogProviderClass).getConstructor().newInstance().asInstanceOf[DruidCatalogProvider]
    catalogProvider.initialize(options)
    isInitialized.set(true)
  }

  override def listTables(namespace: Array[String]): Array[Identifier] = {
    if (!isInitialized.get()) {
      throw new IllegalStateException("listTables called on an uninitialized DruidCatalog!")
    }
    catalogProvider.listDataSources(namespace).map(DruidIdentifier(namespace, _))
  }

  override def loadTable(ident: Identifier): Table = {
    if (!isInitialized.get()) {
      throw new IllegalStateException("loadTable called on an uninitialized DruidCatalog!")
    }
    catalogProvider.getDataSource(ident.toString)
  }

  override def createTable(
                            ident: Identifier,
                            schema: StructType,
                            partitions: Array[Transform],
                            properties: JMap[String, String]
                          ): Table = {
    // Until Druid supports logical data sources distinct from a set of segments, this is unsupported
    // throw new UnsupportedOperationException("This catalog does not support creating tables")
    val conf = Configuration(properties)
      .merge(Configuration.fromKeyValue(DruidConfigurationKeys.dataSourceKey, ident.name()))
    //new DruidTable(conf, schema, Some(partitions), None)
    null // scalastyle:ignore null
  }

  override def alterTable(ident: Identifier, changes: TableChange*): Table = {
    // TODO: Add support for altering tables, as possible
    throw new UnsupportedOperationException("This catalog does not support altering tables")
  }

  override def dropTable(ident: Identifier): Boolean = {
    // TODO: Add support for dropping tables
    // throw new UnsupportedOperationException("This catalog does not support dropping tables")
    false
  }

  override def renameTable(oldIdent: Identifier, newIdent: Identifier): Unit = {
    throw new UnsupportedOperationException("This catalog does not support renaming tables")
  }

  override def listFunctions(namespace: Array[String]): Array[Identifier] = {
    // TODO: Support namespaced functions
    if (namespace.length == 0) {
      functions.keys.map(name => Identifier.of(namespace, name)).toArray
    } else {
      throw new NoSuchNamespaceException(namespace)
    }
  }

  override def loadFunction(ident: Identifier): UnboundFunction = {
    functions.getOrElse(ident.name().toLowerCase(Locale.ROOT), throw new NoSuchFunctionException(ident))
  }

  override def name(): String = catalogName

  override def defaultNamespace(): Array[String] = {
    Array[String]("druid")
  }
}