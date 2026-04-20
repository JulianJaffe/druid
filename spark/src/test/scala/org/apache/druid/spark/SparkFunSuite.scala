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

package org.apache.druid.spark

import org.apache.druid.java.util.common.FileUtils
import org.apache.druid.query.aggregation.datasketches.theta.SketchModule
import org.apache.druid.spark.configuration.DruidConfigurationKeys
import org.apache.spark.sql.SparkSession
import org.apache.spark.{SparkConf, SparkContext}
import org.scalatest.BeforeAndAfterEach
import org.scalatest.funsuite.AnyFunSuite

import java.io.File
import java.util.UUID
import scala.jdk.CollectionConverters.{CollectionHasAsScala, SeqHasAsJava}

class SparkFunSuite extends AnyFunSuite with BeforeAndAfterEach {
  private val localSparkContext = new ThreadLocal[SparkContext]
  private val localSparkSession = new ThreadLocal[SparkSession]

  def sparkContext: SparkContext = localSparkContext.get()
  def sparkSession: SparkSession = localSparkSession.get()

  private def setupSparkContextAndSession(): Unit = {
    val config = Map(
      "spark.master" -> "local[*]",
      "spark.ui.enabled" -> "false",
      "spark.sql.adaptive.enabled" -> "true",
      "spark.local.dir" -> FileUtils.createTempDir("spark-tests").getAbsolutePath,
      "spark.default.parallelism" -> "2",
      "spark.sql.shuffle.partitions" -> "2",
      "spark.sql.catalog.druid" -> "org.apache.druid.spark.v2.DruidCatalog",
      s"spark.sql.catalog.druid.${DruidConfigurationKeys.catalogProviderKey}" ->
        "org.apache.druid.spark.catalog.TestCatalogProvider",
      "spark.sql.defaultCatalog" -> "druid",
      "spark.sql.extensions" -> "org.apache.druid.spark.functions.DruidSparkSessionExtensions"
    )

    val sparkConf = new SparkConf(loadDefaults = true)
    sparkConf.setAppName(UUID.randomUUID.toString)
    sparkConf.setAll(config)

    localSparkContext.set(new SparkContext(sparkConf))
    localSparkSession.set(SparkSession.builder.getOrCreate())

    //sparkSession.catalog.setCurrentCatalog("druid_functions")
    //sparkSession.sessionState.functionRegistry.registerFunction()
  }

  override def beforeEach(): Unit = {
    setupSparkContextAndSession()

    // This isn't necessary for any test to work, but it suppresses log spam when loading segment
    // metadata while reading data
    val jacksonModules = Seq(new SketchModule)
    MAPPER.registerModules(jacksonModules.flatMap(_.getJacksonModules.asScala.toList).asJava)
    super.beforeEach()
  }

  override def afterEach(): Unit = {
    super.afterEach()

    sparkContext.stop()
    FileUtils.deleteDirectory(new File(sparkContext.getConf.get("spark.local.dir")).getCanonicalFile)
  }
}