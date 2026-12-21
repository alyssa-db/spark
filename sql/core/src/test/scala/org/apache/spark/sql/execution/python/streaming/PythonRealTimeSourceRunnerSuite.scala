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

package org.apache.spark.sql.execution.python.streaming

import java.io.ByteArrayInputStream
import java.io.ByteArrayOutputStream
import java.io.DataInputStream
import java.io.DataOutputStream
import java.io.EOFException
import java.io.InputStream
import java.io.InterruptedIOException
import java.io.IOException
import java.io.PipedInputStream
import java.io.PipedOutputStream
import java.nio.channels.Channels
import java.util.concurrent.{ConcurrentLinkedQueue, CountDownLatch, TimeUnit}
import java.util.concurrent.atomic.AtomicReference

import scala.concurrent.{ExecutionContext, Future}
import scala.concurrent.duration.DurationInt
import scala.jdk.CollectionConverters._

import org.apache.arrow.memory.BufferAllocator
import org.apache.arrow.vector.VectorSchemaRoot
import org.apache.arrow.vector.ipc.{ArrowStreamReader, ArrowStreamWriter}

import org.apache.spark.{SparkException, SparkFunSuite}
import org.apache.spark.api.python.{PythonWorkerUtils, SpecialLengths}
import org.apache.spark.sql.catalyst.InternalRow
import org.apache.spark.sql.connector.metric.CustomTaskMetric
import org.apache.spark.sql.execution.arrow.ArrowWriter
import org.apache.spark.sql.execution.datasources.v2.python.{PythonCustomMaxMetric, PythonCustomMaxTaskMetric, PythonCustomSizeMaxMetric, PythonCustomTaskMetric, PythonCustomTimingMetric, PythonRealTimePartitionReaderFactory}
import org.apache.spark.sql.types.StructType
import org.apache.spark.sql.util.ArrowUtils
import org.apache.spark.util.{MetricUtils, ThreadUtils}

class PythonRealTimeSourceRunnerSuite extends SparkFunSuite {
  private val schema = StructType.fromDDL("id INT")

  test("reports replace timings while JVM batch stats accumulate; readers independent") {
    def report(processing: Long, finish: Long): DataInputStream = {
      val output = new ByteArrayOutputStream()
      val data = new DataOutputStream(output)
      data.writeInt(SpecialLengths.METRICS_DATA)
      // Batch rows/count/bytes/responses are JVM-side. Python registers all four RTM phase keys at
      // partition init, so every report carries them (here all 0); the JVM reads each strictly.
      PythonWorkerUtils.writeUTF(
        s"""{"bootTimestampMs":110,"initTimestampMs":130,"finishTimestampMs":$finish,
           |"pythonExecutionDurationMs":$processing,"pythonRtmSourceReadTime":0,
           |"pythonRtmArrowPreparationTime":0,"pythonDataWriteTime":0,
           |"pythonRtmPollPermissionWaitTime":0}""".stripMargin, data)
      new DataInputStream(new ByteArrayInputStream(output.toByteArray))
    }
    val metrics = new PythonRealTimeMetrics(100L, 19L, true)
    val other = new PythonRealTimeMetrics(100L, 31L, true)
    // Increasing rows (3 -> 5) and bytes (11 -> 17) prove a running max, not first-value-wins.
    metrics.addReceivedBatch(3L, 11L)
    metrics.addReceivedBatch(5L, 17L)
    metrics.countResponse()
    metrics.readReport(report(7L, 150L))
    assert(metrics.snapshot == Map(
      "pythonDataSent" -> 19L, "pythonDataReceived" -> 28L,
      "pythonBootTime" -> 10L, "pythonInitTime" -> 20L,
      "pythonTotalTime" -> 50L, "pythonProcessingTime" -> 7L,
      // Byte total is pythonDataReceived (no duplicate); peak is the larger batch (17).
      "pythonRtmBatchBytesMax" -> 17L,
      "pythonRtmBatchesReceived" -> 2L, "pythonRtmBatchRowsReceived" -> 8L,
      "pythonRtmBatchRowsMax" -> 5L, "pythonRtmResponsesCompleted" -> 1L,
      // RTM phase timers: this fixture's report carries none of them, so each defaults to 0.
      "pythonRtmSourceReadTime" -> 0L, "pythonRtmArrowPreparationTime" -> 0L,
      "pythonRtmArrowOutputTime" -> 0L, "pythonRtmPollPermissionWaitTime" -> 0L))
    // A second, smaller batch in a second response: JVM stats accumulate, peaks hold, the report
    // replaces timings.
    metrics.addReceivedBatch(1L, 9L)
    metrics.countResponse()
    metrics.readReport(report(13L, 200L))
    assert(metrics.snapshot("pythonProcessingTime") == 13L)
    assert(metrics.snapshot("pythonTotalTime") == 100L)
    assert(metrics.snapshot("pythonRtmBatchesReceived") == 3L)
    assert(metrics.snapshot("pythonRtmBatchRowsReceived") == 9L)
    assert(metrics.snapshot("pythonRtmBatchRowsMax") == 5L)
    assert(metrics.snapshot("pythonRtmBatchBytesMax") == 17L)
    assert(metrics.snapshot("pythonDataReceived") == 37L)
    assert(metrics.snapshot("pythonRtmResponsesCompleted") == 2L)
    // Independent reader: no batches, no responses.
    assert(other.snapshot("pythonProcessingTime") == 0L)
    assert(other.snapshot("pythonDataReceived") == 0L)
    assert(other.snapshot("pythonDataSent") == 31L)
    assert(other.snapshot("pythonRtmBatchesReceived") == 0L)
    assert(other.snapshot("pythonRtmResponsesCompleted") == 0L)
    assert(other.snapshot("pythonRtmBatchBytesMax") == 0L)
    val reused = new PythonRealTimeMetrics(120L, 0L, true)
    reused.readReport(report(0L, 140L))
    assert(reused.snapshot("pythonBootTime") == 0L)
    assert(reused.snapshot("pythonInitTime") == 10L)
    // An empty (no-batch) response still counts once via countResponse.
    val emptyResp = new PythonRealTimeMetrics(0L, 0L, true)
    emptyResp.countResponse()
    emptyResp.readReport(report(0L, 0L))
    assert(emptyResp.snapshot("pythonRtmResponsesCompleted") == 1L)
    assert(emptyResp.snapshot("pythonRtmBatchesReceived") == 0L)
    val before = metrics.snapshot
    intercept[EOFException] {
      val output = new ByteArrayOutputStream()
      val data = new DataOutputStream(output)
      data.writeInt(SpecialLengths.METRICS_DATA)
      data.writeInt(100)
      val truncated = new DataInputStream(new ByteArrayInputStream(output.toByteArray))
      metrics.readReport(truncated)
    }
    assert(metrics.snapshot == before)
  }

  // The four RTM phase keys the strict readReport contract requires in every report. The source key
  // for arrow-output is the serializer's shared pythonDataWriteTime, mapped to the RTM name at the
  // seam; the other three carry their own names.
  private val rtmPhaseWireKeys = Seq(
    "pythonRtmSourceReadTime", "pythonRtmArrowPreparationTime", "pythonDataWriteTime",
    "pythonRtmPollPermissionWaitTime")

  private def phaseReport(entries: (String, Long)*): DataInputStream = {
    val output = new ByteArrayOutputStream()
    val data = new DataOutputStream(output)
    data.writeInt(SpecialLengths.METRICS_DATA)
    val base = Seq("bootTimestampMs" -> 100L, "initTimestampMs" -> 100L,
      "finishTimestampMs" -> 100L, "pythonExecutionDurationMs" -> 0L)
    val json = (base ++ entries).map { case (k, v) => s""""$k":$v""" }.mkString("{", ",", "}")
    PythonWorkerUtils.writeUTF(json, data)
    new DataInputStream(new ByteArrayInputStream(output.toByteArray))
  }

  test("readReport maps four distinct RTM phase keys; arrow-output only via pythonDataWriteTime") {
    // Four DISTINCT values so a swapped key cannot pass by coincidence. Arrow-output is carried by
    // the serializer's shared key pythonDataWriteTime, mapped to the RTM name at the seam.
    val m = new PythonRealTimeMetrics(100L, 0L, true)
    m.readReport(phaseReport(
      "pythonRtmSourceReadTime" -> 11L, "pythonRtmArrowPreparationTime" -> 22L,
      "pythonDataWriteTime" -> 33L, "pythonRtmPollPermissionWaitTime" -> 44L))
    assert(m.snapshot("pythonRtmSourceReadTime") == 11L)
    assert(m.snapshot("pythonRtmArrowPreparationTime") == 22L)
    assert(m.snapshot("pythonRtmArrowOutputTime") == 33L)
    assert(m.snapshot("pythonRtmPollPermissionWaitTime") == 44L)
  }

  test("readReport fails loudly when any RTM phase key is missing (strict contract)") {
    // Python registers all four keys at partition init, so a report missing any one is a protocol
    // break (not a 0 default). Drop each key in turn and require a key-not-found failure.
    val full = rtmPhaseWireKeys.map(_ -> 7L)
    for (missing <- rtmPhaseWireKeys) {
      val remaining = full.filterNot(_._1 == missing)
      withClue(s"missing $missing: ") {
        intercept[NoSuchElementException] {
          new PythonRealTimeMetrics(100L, 0L, true).readReport(phaseReport(remaining: _*))
        }
      }
    }
    // Rename negative controls (these build the wire-JSON report directly, simulating what a
    // renamed Python key would send): if the worker emitted the FINAL RTM name for arrow-output, or
    // a typo'd source key, the expected wire key is absent and readReport must fail, not read 0.
    def renameKey(from: String, to: String): Seq[(String, Long)] =
      rtmPhaseWireKeys.map(k => (if (k == from) to else k) -> 7L)
    for (renamed <- Seq(
        renameKey("pythonDataWriteTime", "pythonRtmArrowOutputTime"),
        renameKey("pythonRtmSourceReadTime", "pythonRtmSourceTime"))) {
      intercept[NoSuchElementException] {
        new PythonRealTimeMetrics(100L, 0L, true).readReport(phaseReport(renamed: _*))
      }
    }
  }

  test("disabled detailed timing: readReport requires no phase key and the snapshot omits them") {
    // F default-off (option A): a disabled worker emits no phase key, so a metrics object built
    // detailedTimingEnabled=false must read a report WITHOUT any phase key (a strict read of the
    // four would throw and must not be attempted) and expose no phase entry in its snapshot. The
    // broad timers and the counters/bytes are unaffected -- equal to C.
    val m = new PythonRealTimeMetrics(100L, 19L, false)
    m.addReceivedBatch(3L, 11L)
    m.countResponse()
    m.readReport(phaseReport())  // base timestamp/exec keys only, as a disabled worker sends
    val snap = m.snapshot
    for (k <- rtmPhaseWireKeys :+ "pythonRtmArrowOutputTime") {
      assert(!snap.contains(k), s"disabled snapshot must omit $k")
    }
    assert(snap("pythonProcessingTime") == 0L)
    assert(snap("pythonRtmBatchesReceived") == 1L)
    assert(snap("pythonRtmBatchRowsReceived") == 3L)
    assert(snap("pythonDataReceived") == 11L)
    assert(snap("pythonDataSent") == 19L)
  }

  test("RTM phase timers sum across tasks, not peak") {
    // The timing renderer reports the total (20 + 30 = 50 ms) across per-task values.
    val timing = new PythonCustomTimingMetric("pythonRtmSourceReadTime", "d")
    assert(timing.aggregateTaskMetrics(Array(20L, 30L)) ==
      MetricUtils.stringValue("timing", Array(20L, 30L), Array.empty[Long]))
    // Per-name reduce of two readers' phase task metrics sums (base sum-merge, not max): 20+30=50.
    def reader(src: Long): Seq[CustomTaskMetric] =
      Seq(PythonRealTimePartitionReaderFactory.taskMetric("pythonRtmSourceReadTime", src))
    val merged = (reader(20L) ++ reader(30L))
      .groupBy(_.name)
      .map { case (name, ms) => name -> ms.reduce((x, y) => x.mergeWith(y)).value }
    assert(merged("pythonRtmSourceReadTime") == 50L)
  }

  test("timing metric deserialization retains duration formatting without a name") {
    val metric = classOf[PythonCustomTimingMetric].getConstructor().newInstance()
    assert(metric.name == null)
    assert(metric.aggregateTaskMetrics(Array(1234L)) ==
      MetricUtils.stringValue("timing", Array(1234L), Array.empty[Long]))
    assert(!metric.aggregateTaskMetrics(Array(1234L)).endsWith("B"))
  }

  test("batch peak metrics aggregate as a maximum across tasks, not a sum") {
    // Multiple per-task values must reduce to the maximum, not the sum. No-arg deserialization
    // (as the status store performs) must keep the max semantics.
    val rowsMax = classOf[PythonCustomMaxMetric].getConstructor().newInstance()
    assert(rowsMax.name == null)
    assert(rowsMax.aggregateTaskMetrics(Array(3L, 11L, 7L)) == "11")
    assert(rowsMax.aggregateTaskMetrics(Array.empty[Long]) == "0")
    assert(new PythonCustomMaxMetric("pythonRtmBatchRowsMax", "d")
      .aggregateTaskMetrics(Array(3L, 11L, 7L)) == "11")

    val bytesMax = classOf[PythonCustomSizeMaxMetric].getConstructor().newInstance()
    assert(bytesMax.name == null)
    // Larger of the per-task peaks, formatted as a size (bytes), never summed.
    assert(bytesMax.aggregateTaskMetrics(Array(1024L, 4096L, 2048L)) ==
      MetricUtils.stringValue("size", Array(4096L), Array.empty[Long]))
    assert(bytesMax.aggregateTaskMetrics(Array(1024L, 4096L, 2048L)).endsWith("B"))
  }

  test("PythonCustomMaxTaskMetric merges as a maximum") {
    val a = new PythonCustomMaxTaskMetric("pythonRtmBatchRowsMax", 3L)
    val b = new PythonCustomMaxTaskMetric("pythonRtmBatchRowsMax", 7L)
    assert(a.mergeWith(b).value == 7L)
    assert(b.mergeWith(a).value == 7L) // commutative
    assert(a.mergeWith(b).isInstanceOf[PythonCustomMaxTaskMetric]) // same type
    val eq1 = new PythonCustomMaxTaskMetric("pythonRtmBatchRowsMax", 5L)
    val eq2 = new PythonCustomMaxTaskMetric("pythonRtmBatchRowsMax", 5L)
    assert(eq1.mergeWith(eq2).value == 5L) // equal values kept
    val mismatch = intercept[IllegalArgumentException] {
      a.mergeWith(new PythonCustomMaxTaskMetric("pythonRtmBatchBytesMax", 1L))
    }
    assert(mismatch.getMessage.contains("pythonRtmBatchRowsMax") &&
      mismatch.getMessage.contains("pythonRtmBatchBytesMax"))
  }

  test("reader selects max-merge task metrics only for the two peaks") {
    val allNames = Seq(
      "pythonBootTime", "pythonInitTime", "pythonTotalTime", "pythonProcessingTime",
      "pythonDataSent", "pythonDataReceived", "pythonRtmBatchesReceived",
      "pythonRtmBatchRowsReceived",
      "pythonRtmResponsesCompleted",
      // RTM phase timers sum across tasks like the other timing metrics (not peaks).
      "pythonRtmSourceReadTime", "pythonRtmArrowPreparationTime", "pythonRtmArrowOutputTime",
      "pythonRtmPollPermissionWaitTime",
      "pythonRtmBatchRowsMax", "pythonRtmBatchBytesMax")
    assert(allNames.length == 15)
    allNames.foreach { name =>
      val tm = PythonRealTimePartitionReaderFactory.taskMetric(name, 1L)
      if (name == "pythonRtmBatchRowsMax" || name == "pythonRtmBatchBytesMax") {
        assert(tm.isInstanceOf[PythonCustomMaxTaskMetric], s"$name should be max-merge")
      } else {
        assert(tm.isInstanceOf[PythonCustomTaskMetric] &&
          !tm.isInstanceOf[PythonCustomMaxTaskMetric], s"$name should be sum-merge")
      }
    }
  }

  test("in-task per-name merge: peaks take max, counts sum") {
    // Mirrors DataSourceRDD.mergeAndUpdateCustomMetrics: reduce two readers' task metrics per name
    // with mergeWith. A peak name (3,7) -> 7; a count name (2,5) -> 7.
    def reader(rowsMax: Long, count: Long): Seq[CustomTaskMetric] = Seq(
      PythonRealTimePartitionReaderFactory.taskMetric("pythonRtmBatchRowsMax", rowsMax),
      PythonRealTimePartitionReaderFactory.taskMetric("pythonRtmBatchesReceived", count))
    val merged = (reader(3L, 2L) ++ reader(7L, 5L))
      .groupBy(_.name)
      .map { case (name, metrics) => name -> metrics.reduce((x, y) => x.mergeWith(y)).value }
    assert(merged("pythonRtmBatchRowsMax") == 7L)
    assert(merged("pythonRtmBatchesReceived") == 7L)
  }

  Seq(1, 17, 65536).foreach { chunkSize =>
    test(s"received bytes count Arrow batches independently of frames - chunk=$chunkSize") {
      import PythonStreamingSourceRunner._
      val bytes = arrowStreamBytes(Seq(Seq.empty, Seq(1), Seq(2, 3)))
      val allocator = newReaderAllocator()
      val reference = new ArrowStreamReader(new ByteArrayInputStream(bytes), allocator)
      var expected = 0L
      var batches = 0
      var refBytesMax = 0L
      var refRowsTotal = 0L
      var refRowsMax = 0L
      try {
        val refRoot = reference.getVectorSchemaRoot()
        var finished = false
        while (!finished) {
          val before = reference.bytesRead()
          if (reference.loadNextBatch()) {
            val delta = reference.bytesRead() - before
            expected += delta
            if (delta > refBytesMax) refBytesMax = delta
            val refRows = refRoot.getRowCount.toLong
            refRowsTotal += refRows
            if (refRows > refRowsMax) refRowsMax = refRows
            batches += 1
          } else finished = true
        }
      } finally reference.close()
      assert(batches == 3)
      assert(expected > 0 && expected < bytes.length)
      // Reference batches hold 0, 1, 2 rows (Seq.empty, Seq(1), Seq(2,3)).
      assert(refRowsTotal == 3 && refRowsMax == 2)
      val output = new ByteArrayOutputStream()
      val data = new DataOutputStream(output)
      bytes.grouped(chunkSize).foreach { chunk =>
        data.writeInt(REQUEST_POLL_PERMISSION)
        data.writeInt(POLL_DATA)
        data.writeInt(chunk.length)
        data.write(chunk)
      }
      data.writeInt(POLL_DATA_END)
      data.writeInt(99)
      var grants = 0
      val input = new DataInputStream(new ByteArrayInputStream(output.toByteArray))
      val frames = new PythonRealTimeArrowInput(input, () => grants += 1)
      val metrics = new PythonRealTimeMetrics(0L, 0L, true)
      val rows = IncrementalArrowRows(frames, allocator, schema, metrics.addReceivedBatch)
      try {
        assert(Iterator.continually(rows.nextRow()).takeWhile(_.nonEmpty)
          .map(_.get.getInt(0)).toVector == Vector(1, 2, 3))
        // Byte total is pythonDataReceived; the peak is exactly the largest single record-batch
        // message, and rows/count match the reference reader.
        assert(metrics.snapshot("pythonDataReceived") == expected)
        assert(metrics.snapshot("pythonRtmBatchBytesMax") == refBytesMax)
        assert(metrics.snapshot("pythonRtmBatchesReceived") == 3L)
        assert(metrics.snapshot("pythonRtmBatchRowsReceived") == refRowsTotal)
        assert(metrics.snapshot("pythonRtmBatchRowsMax") == refRowsMax)
        assert(grants == (bytes.length + chunkSize - 1) / chunkSize)
        assert(frames.read() == -1)
        assert(input.readInt() == 99)
      } finally {
        rows.close()
        allocator.close()
      }
    }
  }

  test("Arrow rows are available before the next batch is written") {
    val input = new PipedInputStream(1024 * 1024)
    val output = new PipedOutputStream(input)
    val firstBatchWritten = new CountDownLatch(1)
    val writeSecondBatch = new CountDownLatch(1)
    val secondBatchWritten = new CountDownLatch(1)
    val writerFailure = new AtomicReference[Throwable]()
    val writerThread = new Thread("python-rtm-arrow-test-writer") {
      override def run(): Unit = {
        try {
          withArrowWriter(output) { (streamWriter, arrowWriter) =>
            writeBatch(streamWriter, arrowWriter, Seq(1))
            firstBatchWritten.countDown()
            assert(writeSecondBatch.await(10, TimeUnit.SECONDS))
            writeBatch(streamWriter, arrowWriter, Seq(2))
            secondBatchWritten.countDown()
          }
        } catch {
          case error: Throwable => writerFailure.set(error)
        }
      }
    }
    writerThread.start()

    val allocator = newReaderAllocator()
    val rows = IncrementalArrowRows(input, allocator, schema)
    val executionContext = ExecutionContext.fromExecutorService(
      ThreadUtils.newDaemonSingleThreadExecutor("python-rtm-arrow-row-test"))
    val firstRow = Future(rows.nextRow())(executionContext)
    try {
      assert(firstBatchWritten.await(10, TimeUnit.SECONDS))
      assert(ThreadUtils.awaitResult(firstRow, 10.seconds).map(_.getInt(0)).contains(1))
      assert(secondBatchWritten.getCount == 1)
      writeSecondBatch.countDown()
      assert(secondBatchWritten.await(10, TimeUnit.SECONDS))
      assert(rows.nextRow().map(_.getInt(0)).contains(2))
      assert(rows.nextRow().isEmpty)
    } finally {
      writeSecondBatch.countDown()
      ThreadUtils.awaitReady(firstRow, 10.seconds)
      rows.close()
      writerThread.join(10000)
      allocator.close()
      output.close()
      input.close()
      executionContext.shutdown()
      assert(executionContext.awaitTermination(10, TimeUnit.SECONDS))
    }
    assert(!writerThread.isAlive)
    Option(writerFailure.get()).foreach(error => throw error)
  }

  test("Arrow rows skip empty batches in the same stream") {
    val bytes = arrowStreamBytes(Seq(Seq.empty, Seq(7)))
    val allocator = newReaderAllocator()
    val rows = IncrementalArrowRows(new ByteArrayInputStream(bytes), allocator, schema)
    try {
      assert(rows.nextRow().map(_.getInt(0)).contains(7))
      assert(rows.nextRow().isEmpty)
    } finally {
      rows.close()
      allocator.close()
    }
  }

  test("Arrow rows close vectors after a read error") {
    val (bytes, firstBatchEnd) = arrowStreamBytesWithFirstBatchEnd(Seq(1), Seq(2))
    val allocator = newReaderAllocator()
    val rows = IncrementalArrowRows(
      new FailingInputStream(bytes, firstBatchEnd), allocator, schema)
    try {
      assert(rows.nextRow().map(_.getInt(0)).contains(1))
      intercept[IOException](rows.nextRow())
      assert(allocator.getAllocatedMemory == 0L)
    } finally {
      rows.close()
      allocator.close()
    }
  }

  test("Arrow rows reject transport EOF after a valid batch") {
    val bytesWithoutEndMarker = arrowStreamBytes(Seq(Seq(1))).dropRight(8)
    val allocator = newReaderAllocator()
    val rows = IncrementalArrowRows(
      new ByteArrayInputStream(bytesWithoutEndMarker), allocator, schema)
    try {
      assert(rows.nextRow().map(_.getInt(0)).contains(1))
      intercept[EOFException](rows.nextRow())
      assert(allocator.getAllocatedMemory == 0L)
    } finally {
      rows.close()
      allocator.close()
    }
  }

  test("Arrow rows close vectors when an active response is closed") {
    val bytes = arrowStreamBytes(Seq(Seq(1), Seq(2)))
    val allocator = newReaderAllocator()
    val rows = IncrementalArrowRows(new ByteArrayInputStream(bytes), allocator, schema)
    try {
      assert(rows.nextRow().nonEmpty)
      assert(allocator.getAllocatedMemory > 0L)
      rows.close()
      assert(allocator.getAllocatedMemory == 0L)
      intercept[IllegalStateException](rows.nextRow())
    } finally {
      rows.close()
      allocator.close()
    }
  }

  test("Arrow rows close vectors after a schema mismatch") {
    val bytes = arrowStreamBytes(Seq(Seq(1)))
    val input = new CloseTrackingInputStream(bytes)
    val allocator = newReaderAllocator()
    try {
      val error = intercept[SparkException] {
        IncrementalArrowRows(
          input, allocator, StructType.fromDDL("id STRING"))
      }
      assert(error.getCondition == "ARROW_TYPE_MISMATCH")
      assert(input.closed)
      assert(allocator.getAllocatedMemory == 0L)
    } finally {
      allocator.close()
    }
  }

  test("completed stop wait leaves the worker running until caller cleanup") {
    val stopThread = new Thread(() => ())
    stopThread.start()
    stopThread.join(10000L)
    assert(!stopThread.isAlive)
    PythonRealTimeStopUtils.awaitThread(stopThread, 10000L, () => fail("Unexpected worker stop"))
  }

  Seq(false, true).foreach { interrupted =>
    test(s"stop wait terminates the worker and preserves errors - interrupted=$interrupted") {
      val started = new CountDownLatch(1)
      val release = new CountDownLatch(1)
      val events = new ConcurrentLinkedQueue[String]()
      val stopFailure = new IOException("worker termination failed")
      val stopThread = new Thread(() => {
        started.countDown()
        try release.await() catch { case _: InterruptedException => () }
      })
      stopThread.start()
      try {
        assert(started.await(10, TimeUnit.SECONDS))
        if (interrupted) Thread.currentThread().interrupt()
        val error = intercept[Exception] {
          PythonRealTimeStopUtils.awaitThread(stopThread, 10L, () => {
            events.add("stop worker")
            throw stopFailure
          })
        }
        if (interrupted) {
          assert(error.isInstanceOf[InterruptedException])
          assert(Thread.currentThread().isInterrupted)
        } else {
          assert(error.isInstanceOf[java.util.concurrent.TimeoutException])
        }
        assert(error.getSuppressed.toSeq == Seq(stopFailure))
        assert(events.asScala.toSeq == Seq("stop worker"))
      } finally {
        Thread.interrupted()
        release.countDown()
        stopThread.join(10000L)
        assert(!stopThread.isAlive)
      }
    }
  }

  test("poll completion requires an explicit success trailer") {
    val success = new ByteArrayOutputStream()
    val successOut = new DataOutputStream(success)
    successOut.writeInt(0)
    PythonWorkerUtils.writeUTF("null", successOut)
    assert(PythonRealTimePollCompletion.read(new DataInputStream(
      new ByteArrayInputStream(success.toByteArray))) == "null")
    (4 until success.size()).foreach { length =>
      intercept[EOFException] {
        PythonRealTimePollCompletion.read(new DataInputStream(
          new ByteArrayInputStream(success.toByteArray.take(length))))
      }
    }
    (0 to 3).foreach { length =>
      intercept[EOFException] {
        PythonRealTimePollCompletion.read(
          new DataInputStream(new ByteArrayInputStream(Array.fill(length)(0.toByte))))
      }
    }

    val output = new ByteArrayOutputStream()
    val dataOut = new DataOutputStream(output)
    dataOut.writeInt(SpecialLengths.PYTHON_EXCEPTION_THROWN)
    PythonWorkerUtils.writeUTF("serialization failed", dataOut)
    val error = intercept[SparkException] {
      PythonRealTimePollCompletion.read(
        new DataInputStream(new ByteArrayInputStream(output.toByteArray)))
    }
    assert(error.getCondition == "PYTHON_STREAMING_DATA_SOURCE_RUNTIME_ERROR")
    assert(error.getMessageParameters.get("action") == "complete poll")
    assert(error.getMessageParameters.get("msg") == "serialization failed")
  }

  test("Arrow frames preserve bytes and process permission requests between chunks") {
    import PythonStreamingSourceRunner._
    val output = new ByteArrayOutputStream()
    val dataOut = new DataOutputStream(output)
    dataOut.writeInt(REQUEST_POLL_PERMISSION)
    dataOut.writeInt(POLL_DATA)
    PythonWorkerUtils.writeBytes(Array[Byte](1, 2), dataOut)
    dataOut.writeInt(REQUEST_POLL_PERMISSION)
    dataOut.writeInt(POLL_DATA)
    PythonWorkerUtils.writeBytes(Array[Byte](3), dataOut)
    dataOut.writeInt(POLL_DATA_END)
    dataOut.writeInt(42)
    val dataIn = new DataInputStream(new ByteArrayInputStream(output.toByteArray))
    var permissions = 0
    val input = new PythonRealTimeArrowInput(dataIn, () => permissions += 1)
    val bytes = new Array[Byte](8)
    assert(input.read(bytes, 0, 8) == 2)
    assert(bytes.take(2).toSeq == Seq[Byte](1, 2))
    assert(permissions == 1)
    assert(input.read() == 3)
    assert(permissions == 2)
    assert(input.read() == -1)
    assert(input.read(bytes, 0, 0) == 0)
    assert(dataIn.readInt() == 42)
  }

  test("Arrow frames reject incomplete chunks and connector errors") {
    import PythonStreamingSourceRunner._
    val output = new ByteArrayOutputStream()
    val dataOut = new DataOutputStream(output)
    dataOut.writeInt(POLL_DATA)
    dataOut.writeInt(2)
    dataOut.writeByte(1)
    val input = new PythonRealTimeArrowInput(
      new DataInputStream(new ByteArrayInputStream(output.toByteArray)), () => fail())
    assert(input.read() == 1)
    intercept[EOFException](input.read())
    Seq(0, -7).foreach { length =>
      val invalid = new ByteArrayOutputStream()
      val invalidOut = new DataOutputStream(invalid)
      invalidOut.writeInt(POLL_DATA)
      invalidOut.writeInt(length)
      intercept[Exception] {
        new PythonRealTimeArrowInput(new DataInputStream(
          new ByteArrayInputStream(invalid.toByteArray)), () => fail()).read()
      }
    }
    val error = new ByteArrayOutputStream()
    val errorOut = new DataOutputStream(error)
    errorOut.writeInt(SpecialLengths.PYTHON_EXCEPTION_THROWN)
    PythonWorkerUtils.writeUTF("later poll failed", errorOut)
    assert(intercept[SparkException] {
      new PythonRealTimeArrowInput(new DataInputStream(
        new ByteArrayInputStream(error.toByteArray)), () => fail()).read()
    }.getMessage.contains("later poll failed"))
  }

  test("cancellation during a coalesced poll permission request closes Arrow vectors") {
    import PythonStreamingSourceRunner._
    val (bytes, firstBatchEnd) = arrowStreamBytesWithFirstBatchEnd(Seq(1, 2), Seq(3))
    val output = new ByteArrayOutputStream()
    val dataOut = new DataOutputStream(output)
    dataOut.writeInt(POLL_DATA)
    PythonWorkerUtils.writeBytes(bytes.take(firstBatchEnd), dataOut)
    dataOut.writeInt(REQUEST_POLL_PERMISSION)
    val canceled = new InterruptedIOException("task canceled during coalescing")
    val input = new PythonRealTimeArrowInput(new DataInputStream(
      new ByteArrayInputStream(output.toByteArray)), () => throw canceled)
    val allocator = newReaderAllocator()
    val rows = IncrementalArrowRows(input, allocator, schema)
    try {
      assert(rows.nextRow().get.getInt(0) == 1)
      assert(rows.nextRow().get.getInt(0) == 2)
      assert(intercept[InterruptedIOException](rows.nextRow()) eq canceled)
      assert(allocator.getAllocatedMemory == 0L)
    } finally {
      rows.close()
      allocator.close()
    }
  }

  private def dataInput(value: Int): DataInputStream = {
    val output = new ByteArrayOutputStream()
    val dataOut = new DataOutputStream(output)
    dataOut.writeInt(value)
    new DataInputStream(new ByteArrayInputStream(output.toByteArray))
  }

  private def newReaderAllocator(): BufferAllocator =
    ArrowUtils.rootAllocator.newChildAllocator("Python RTM Arrow rows test", 0, Long.MaxValue)

  private def arrowStreamBytes(batches: Seq[Seq[Int]]): Array[Byte] = {
    val output = new ByteArrayOutputStream()
    withArrowWriter(output) { (streamWriter, arrowWriter) =>
      batches.foreach(values => writeBatch(streamWriter, arrowWriter, values))
    }
    output.toByteArray
  }

  private def arrowStreamBytesWithFirstBatchEnd(
      firstBatch: Seq[Int],
      secondBatch: Seq[Int]): (Array[Byte], Int) = {
    val output = new ByteArrayOutputStream()
    var firstBatchEnd = 0
    withArrowWriter(output) { (streamWriter, arrowWriter) =>
      writeBatch(streamWriter, arrowWriter, firstBatch)
      firstBatchEnd = output.size()
      writeBatch(streamWriter, arrowWriter, secondBatch)
    }
    (output.toByteArray, firstBatchEnd)
  }

  private def withArrowWriter(output: java.io.OutputStream)(
      body: (ArrowStreamWriter, ArrowWriter) => Unit): Unit = {
    val allocator = ArrowUtils.rootAllocator.newChildAllocator(
      "Python RTM Arrow writer test", 0, Long.MaxValue)
    val root = VectorSchemaRoot.create(
      ArrowUtils.toArrowSchema(schema, "UTC", largeVarTypes = false), allocator)
    val arrowWriter = ArrowWriter.create(root)
    val streamWriter = new ArrowStreamWriter(root, null, Channels.newChannel(output))
    try {
      streamWriter.start()
      body(streamWriter, arrowWriter)
      streamWriter.end()
    } finally {
      streamWriter.close()
      root.close()
      allocator.close()
    }
  }

  private def writeBatch(
      streamWriter: ArrowStreamWriter,
      arrowWriter: ArrowWriter,
      values: Seq[Int]): Unit = {
    values.foreach(value => arrowWriter.write(InternalRow(value)))
    arrowWriter.finish()
    streamWriter.writeBatch()
    arrowWriter.reset()
  }

  private class FailingInputStream(bytes: Array[Byte], failAt: Int) extends InputStream {
    private var position = 0

    override def read(): Int = {
      if (position >= failAt) throw new IOException("injected Arrow read failure")
      val result = bytes(position) & 0xff
      position += 1
      result
    }

    override def read(destination: Array[Byte], offset: Int, length: Int): Int = {
      if (position >= failAt) throw new IOException("injected Arrow read failure")
      val count = math.min(length, failAt - position)
      System.arraycopy(bytes, position, destination, offset, count)
      position += count
      count
    }
  }

  private class CloseTrackingInputStream(bytes: Array[Byte]) extends ByteArrayInputStream(bytes) {
    var closed = false

    override def close(): Unit = {
      closed = true
      super.close()
    }
  }
}
