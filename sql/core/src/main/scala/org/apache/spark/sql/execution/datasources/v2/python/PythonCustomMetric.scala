/*
 * Licensed to the Apache Software Foundation (ASF) under one or more
 * contributor license agreements.  See the NOTICE file distributed with
 * this work for additional information regarding copyright ownership.
 * The ASF licenses this file to You under the Apache License, Version 2.0
 * (the "License"); you may not use this file except in compliance with
 * the License.  You may obtain a copy of the License at
 *
 *    http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
package org.apache.spark.sql.execution.datasources.v2.python

import java.text.NumberFormat
import java.util.Locale

import org.apache.spark.sql.connector.metric.{CustomMetric, CustomTaskMetric}
import org.apache.spark.sql.execution.metric.SQLMetric
import org.apache.spark.sql.execution.python.PythonSQLMetrics
import org.apache.spark.util.{MetricUtils, Utils}


class PythonCustomMetric(
    override val name: String,
    override val description: String) extends CustomMetric {
  // To allow the aggregation can be called. See `SQLAppStatusListener.aggregateMetrics`
  def this() = this(null, null)

  override def aggregateTaskMetrics(taskMetrics: Array[Long]): String = {
    MetricUtils.stringValue("size", taskMetrics, Array.empty[Long])
  }
}

class PythonCustomTimingMetric(
    override val name: String,
    override val description: String) extends CustomMetric {
  def this() = this(null, null)

  override def aggregateTaskMetrics(taskMetrics: Array[Long]): String =
    MetricUtils.stringValue("timing", taskMetrics, Array.empty[Long])
}

class PythonCustomSumMetric(
    override val name: String,
    override val description: String) extends CustomMetric {
  def this() = this(null, null)

  override def aggregateTaskMetrics(taskMetrics: Array[Long]): String =
    MetricUtils.stringValue("sum", taskMetrics, Array.empty[Long])
}

// A running per-task peak (e.g. rows in the largest Arrow batch) aggregates across partitions as a
// true maximum, not a sum. Reinstantiated with the no-arg constructor when the status store
// deserializes it, so the class itself carries the max semantics.
class PythonCustomMaxMetric(
    override val name: String,
    override val description: String) extends CustomMetric {
  def this() = this(null, null)

  override def aggregateTaskMetrics(taskMetrics: Array[Long]): String = {
    val peak = if (taskMetrics.isEmpty) 0L else taskMetrics.max
    NumberFormat.getIntegerInstance(Locale.US).format(peak)
  }
}

// A byte-valued per-task peak: true maximum across partitions, formatted as a size.
class PythonCustomSizeMaxMetric(
    override val name: String,
    override val description: String) extends CustomMetric {
  def this() = this(null, null)

  override def aggregateTaskMetrics(taskMetrics: Array[Long]): String =
    Utils.bytesToString(if (taskMetrics.isEmpty) 0L else taskMetrics.max)
}

class PythonCustomTaskMetric(
    override val name: String,
    override val value: Long) extends CustomTaskMetric

// A per-task peak (rows/bytes of the largest batch). The default CustomTaskMetric.mergeWith sums,
// which is wrong for a maximum when one task reads several partitions (k-way coalescing); merge as
// a maximum instead so the per-task value handed to the max CustomMetric is itself a true peak.
class PythonCustomMaxTaskMetric(
    override val name: String,
    override val value: Long) extends CustomTaskMetric {
  override def mergeWith(other: CustomTaskMetric): CustomTaskMetric = {
    if (name != other.name) {
      throw new IllegalArgumentException(
        s"Cannot merge metrics with different names: '$name' and '${other.name}'")
    }
    new PythonCustomMaxTaskMetric(name, math.max(value, other.value))
  }
}


object PythonCustomMetric {
  // Creates new metrics on every call. Each reader or writer must have its own metrics, as it
  // reports their values as the values of its task.
  def newPythonMetrics(): Map[String, SQLMetric] = {
    // Dummy SQLMetrics. The result is manually reported via DSv2 interface
    // via passing the value to `CustomTaskMetric`. Note that `pythonOtherMetricsDesc`
    // is not used when it is reported. It is to reuse existing Python runner.
    // See also `UserDefinedPythonDataSource.createPythonMetrics`.
    PythonSQLMetrics.pythonSizeMetricsDesc.keys
      .map(_ -> new SQLMetric("size", -1)).toMap ++
      PythonSQLMetrics.pythonTimingMetricsDesc.keys
        .map(_ -> new SQLMetric("timing", -1)).toMap ++
      PythonSQLMetrics.pythonOtherMetricsDesc.keys
        .map(_ -> new SQLMetric("sum", -1)).toMap
    // RTM batching metrics are declared only on the real-time scan via
    // `UserDefinedPythonDataSource.createPythonRealTimeMetrics` and aggregated through their own
    // CustomMetric classes; they are intentionally absent here so they never surface on the
    // batch / MBM / streaming partition reader factories that read this map.
  }
}
