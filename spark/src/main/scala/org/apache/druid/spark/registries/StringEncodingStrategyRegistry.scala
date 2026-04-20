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

package org.apache.druid.spark.registries

import com.fasterxml.jackson.databind.jsontype.NamedType
import org.apache.druid.segment.column.StringEncodingStrategy
import org.apache.druid.spark.MAPPER

/**
 * A registry for string encoding strategies. Since this is only to support deserialization when
 * constructing an StringEncodingStrategy in DruidDataWriterFactory, we can shadow the usual Druid
 * pattern and let Jackson handle the polymorphism. If we ever need to instantiate
 * StringEncodingStrategies ourselves, this will have to be changed.
 */
object StringEncodingStrategyRegistry {
  /**
   * Register a string encoding strategy with the given name. NAME must match the Jackson sub-type for STRATEGYCLASS.
   *
   * @param name The Jackson subtype for STRATEGYCLASS
   * @param strategyClass The StringEncodingStrategy class to use when constructing aggregators for type NAME
   */
  def register(name: String, strategyClass: Class[_ <: StringEncodingStrategy]): Unit = {
    // Cheat
    MAPPER.registerSubtypes(new NamedType(strategyClass, name))
  }
}
