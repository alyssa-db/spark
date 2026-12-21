#
# Licensed to the Apache Software Foundation (ASF) under one or more
# contributor license agreements.  See the NOTICE file distributed with
# this work for additional information regarding copyright ownership.
# The ASF licenses this file to You under the Apache License, Version 2.0
# (the "License"); you may not use this file except in compliance with
# the License.  You may obtain a copy of the License at
#
#    http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.
#

import io
import json
import os
import sys
import unittest
from array import array
from unittest.mock import patch

from pyspark.serializers import SpecialLengths, read_int, write_int, write_long, write_with_length
from pyspark.sql.datasource import DataSource, DataSourceStreamReader, InputPartition
from pyspark.sql.pandas.serializers import ArrowStreamSerializer
from pyspark.sql.streaming.datasource import SupportsRealTimeMode
from pyspark.sql.streaming.real_time_source import _RealTimePartitionReader
from pyspark.sql.types import LongType, StructField, StructType

# Worker protocol tests import these modules in their required worker runtime context.
with patch.dict(os.environ, {"SPARK_PYTHON_RUNTIME": "PYTHON_WORKER"}):
    from pyspark.sql.streaming import python_streaming_source_runner as worker
    from pyspark.sql.streaming.python_streaming_source_runner import poll_func
    from pyspark.worker_util import pickleSer


class RealTimeSourceTests(unittest.TestCase):
    class Reader(SupportsRealTimeMode):
        def __init__(self, results):
            self.results = iter(results)
            self.calls = []
            self.closed = False

        def planInputPartitions(self, start):
            return [InputPartition(start)]

        def open(self, partition):
            self.start = partition.value
            self.partition = partition

        def poll(self, timeout):
            self.calls.append(timeout)
            return next(self.results)

        def close(self):
            self.closed = True

    def test_executor_metric_snapshots_include_lazy_iteration_and_exclude_close(self):
        from pyspark.core.files import SparkFiles
        from pyspark.taskcontext import TaskContext
        from pyspark.worker_metrics import WorkerMetrics

        class Reader(DataSourceStreamReader, SupportsRealTimeMode):
            def initialOffset(self):
                return {"0": 0}

            def read(self, partition):
                raise AssertionError("Use poll")

            def planInputPartitions(self, start):
                return [InputPartition(0)]

            def poll(self, timeout):
                def records():
                    self.lazy_executed = True
                    yield (1,)

                return records(), 1

            def close(self):
                assert self.lazy_executed
                WorkerMetrics().increment("closeOnly", 1)

        class Source(DataSource):
            def streamReader(self, schema):
                return Reader()

        request = io.BytesIO()
        version = f"{sys.version_info.major}.{sys.version_info.minor}"
        write_with_length(version.encode(), request)
        context = dict(
            stageId=0,
            partitionId=0,
            attemptNumber=0,
            taskAttemptId=0,
            cpus=1,
            resources={},
            localProperties={},
        )
        write_with_length(json.dumps(context).encode(), request)
        write_with_length(b"", request)
        write_int(0, request)
        request.write(b"\x00")
        write_int(0, request)
        pickleSer._write_with_length(Source({}), request)
        write_with_length(StructType([StructField("id", LongType())]).json().encode(), request)
        write_int(1, request)
        write_long(0, request)
        write_int(1, request)  # F flag: detailed timing ON (rev5 timer semantics)
        write_int(worker.INITIALIZE_REAL_TIME_PARTITION_FUNC_ID, request)
        pickleSer._write_with_length(InputPartition(0), request)
        for _ in range(2):
            write_int(worker.POLL_FUNC_ID, request)
            write_long(1000, request)
        write_int(worker.STOP_FUNC_ID, request)
        write_int(SpecialLengths.END_OF_STREAM, request)
        request.seek(0)
        response = io.BytesIO()
        old_root, old_path, old_context = SparkFiles._root_directory, sys.path[:], TaskContext.get()
        try:
            # A monotonic fake perf clock (each read advances it by 1ms). We assert that cumulative
            # execution time ACCUMULATES across the two responses, not a brittle exact value tied to
            # how many clock reads the phase timers happen to add. Per-phase boundaries are checked
            # separately (source-read placement, arrow-prep tuple-vs-native, converter output).
            perf_ticks = [0]

            def fake_perf_counter_ns():
                perf_ticks[0] += 1_000_000
                return perf_ticks[0]

            with (
                patch.object(worker, "_WORKER_ROLE", "executor"),
                patch(
                    "pyspark.worker_metrics.time.perf_counter_ns",
                    side_effect=fake_perf_counter_ns,
                ),
                patch(
                    "pyspark.worker_metrics.time.time_ns",
                    side_effect=[100_000_000, 110_000_000, 110_000_000, 120_000_000, 140_000_000],
                ),
            ):
                worker.main(request, response)
        finally:
            SparkFiles._root_directory = old_root
            sys.path[:] = old_path
            TaskContext._setTaskContext(old_context)
        response.seek(0)
        self.assertEqual([read_int(response), read_int(response)], [0, 0])

        def report():
            self.assertEqual(read_int(response), SpecialLengths.METRICS_DATA)
            return json.loads(response.read(read_int(response)))

        initial = report()
        self.assertEqual(initial["bootTimestampMs"], 100)
        self.assertEqual(initial["initTimestampMs"], 110)
        self.assertEqual(initial["finishTimestampMs"], 110)
        self.assertEqual(initial["pythonExecutionDurationMs"], 0)
        executions = []
        for finish in (120, 140):
            self.assertEqual(read_int(response), worker.POLL_RESULT)
            arrow = self._read_arrow_frames(response)
            self.assertEqual(read_int(arrow), worker.NON_EMPTY_PYARROW_RECORD_BATCHES)
            self.assertEqual(read_int(arrow), SpecialLengths.START_ARROW_STREAM)
            batches = list(ArrowStreamSerializer().load_stream(arrow))
            self.assertEqual([b.to_pydict() for b in batches], [{"id": [1]}])
            self.assertEqual(read_int(response), 0)
            self.assertEqual(json.loads(response.read(read_int(response))), 1)
            values = report()
            executions.append(values["pythonExecutionDurationMs"])
            self.assertEqual(values["finishTimestampMs"], finish)
            self.assertNotIn("closeOnly", values)
        # Lazy iteration executed and processing time accumulates across the two responses.
        self.assertGreaterEqual(executions[0], 0)
        self.assertGreater(executions[1], executions[0])
        self.assertEqual(read_int(response), 0)
        self.assertEqual(read_int(response), SpecialLengths.END_OF_STREAM)
        self.assertEqual(response.read(), b"")

    def test_arrow_output_close_does_not_flush_or_close_shared_output(self):
        # The worker loop owns `outfile` and flushes each complete response once. The non-owning
        # _RealTimeArrowOutput view must therefore not flush or close the shared output when it is
        # explicitly closed or finalized by garbage collection; otherwise the response footer and
        # metrics report split into separate socket sends.
        import gc

        from pyspark.sql.streaming.python_streaming_source_runner import _RealTimeArrowOutput

        class Tracker(io.BytesIO):
            def __init__(self):
                super().__init__()
                self.flush_count = 0

            def flush(self):
                self.flush_count += 1
                super().flush()

        out = Tracker()
        wrapper = _RealTimeArrowOutput(out)
        wrapper.write(b"abc")
        self.assertEqual(out.flush_count, 0)
        wrapper.close()
        self.assertEqual(out.flush_count, 0, "close() must not flush the shared output")
        self.assertFalse(out.closed, "close() must not close the shared output")
        del wrapper
        gc.collect()
        self.assertEqual(out.flush_count, 0, "finalization must not flush the shared output")
        self.assertFalse(out.closed, "finalization must not close the shared output")

    class _RecordingOutput:
        """Buffers writes; each non-empty flush records one 'send' (socket write)."""

        def __init__(self):
            self._buf = bytearray()
            self.sends = []
            self.closed = False

        def write(self, data):
            self._buf += bytes(data)
            return len(data)

        def flush(self):
            if self._buf:
                self.sends.append(bytes(self._buf))
                self._buf = bytearray()

        def close(self):
            self.closed = True

    def _record_main_sends(self, reader_cls, poll_grants, cap, batch_delay_ns):
        # Drive the real worker main() with a send-recording output and frozen clocks. poll_grants
        # is one entry per POLL_FUNC call: the list of grant longs fed to that response's
        # authorize_next_poll calls (empty for a single-poll response). Returns the send chunks.
        class Source(DataSource):
            def streamReader(self, schema):
                return reader_cls()

        request = io.BytesIO()
        version = f"{sys.version_info.major}.{sys.version_info.minor}"
        write_with_length(version.encode(), request)
        context = dict(
            stageId=0,
            partitionId=0,
            attemptNumber=0,
            taskAttemptId=0,
            cpus=1,
            resources={},
            localProperties={},
        )
        write_with_length(json.dumps(context).encode(), request)
        write_with_length(b"", request)
        write_int(0, request)
        request.write(b"\x00")
        write_int(0, request)
        pickleSer._write_with_length(Source({}), request)
        write_with_length(StructType([StructField("id", LongType())]).json().encode(), request)
        write_int(cap, request)
        write_long(batch_delay_ns, request)
        write_int(1, request)  # F flag: detailed timing ON (rev5 timer semantics)
        write_int(worker.INITIALIZE_REAL_TIME_PARTITION_FUNC_ID, request)
        pickleSer._write_with_length(InputPartition(0), request)
        for grants in poll_grants:
            write_int(worker.POLL_FUNC_ID, request)
            write_long(1000, request)
            for grant in grants:
                write_long(grant, request)
        write_int(worker.STOP_FUNC_ID, request)
        write_int(SpecialLengths.END_OF_STREAM, request)
        request.seek(0)
        out = self._RecordingOutput()
        with (
            patch.object(worker, "_WORKER_ROLE", "executor"),
            patch("pyspark.worker_metrics.time.perf_counter_ns", return_value=0),
            patch("pyspark.worker_metrics.time.time_ns", return_value=1_700_000_000_000_000_000),
        ):
            try:
                worker.main(request, out)
            except SystemExit:
                pass
        out.flush()
        self.assertFalse(out.closed, "the worker loop must not close its output")
        return out.sends

    @staticmethod
    def _chunk_index(sends, position):
        start = 0
        for index, chunk in enumerate(sends):
            if start <= position < start + len(chunk):
                return index
            start += len(chunk)
        raise AssertionError("position past end of stream")

    def test_per_response_report_rides_the_offset_footer_send(self):
        # Each completed response's offset footer and its metrics report must leave in the SAME
        # socket send: the worker loop's single final flush, not a finalizer flush that splits them.
        import pyarrow as pa  # noqa: F401

        class EmptyReader(DataSourceStreamReader, SupportsRealTimeMode):
            def initialOffset(self):
                return {"0": 0}

            def read(self, partition):
                raise AssertionError("Use poll")

            def planInputPartitions(self, start):
                return [InputPartition(0)]

            def poll(self, timeout):
                return iter([]), 1

        class OneRowReader(EmptyReader):
            def poll(self, timeout):
                return iter([(1,)]), 1

        class GrantReader(EmptyReader):
            def poll(self, timeout):
                self.n = getattr(self, "n", 0) + 1
                return iter([(self.n,)]), self.n

        cases = [
            ("empty", EmptyReader, [[], [], []], 1, 0),
            ("one-row", OneRowReader, [[], [], []], 1, 0),
            # A grant admits one extra connector poll inside a single response; a large batch delay
            # keeps the deadline open. Grant requests still flush on their own (unchanged).
            ("grant", GrantReader, [[1000, 0], [1000, 0], [1000, 0]], 1, 10_000_000_000),
        ]
        for name, reader_cls, poll_grants, cap, delay in cases:
            with self.subTest(fixture=name):
                sends = self._record_main_sends(reader_cls, poll_grants, cap, delay)
                stream = io.BytesIO(b"".join(sends))
                self.assertEqual([read_int(stream), read_int(stream)], [0, 0])
                self.assertEqual(read_int(stream), SpecialLengths.METRICS_DATA)
                json.loads(stream.read(read_int(stream)))  # initial report
                responses = 0
                for _ in poll_grants:
                    self.assertEqual(read_int(stream), worker.POLL_RESULT)
                    footer_pos = None
                    while True:
                        pos = stream.tell()
                        frame = read_int(stream)
                        if frame == worker.POLL_DATA_END:
                            footer_pos = pos
                            break
                        if frame == worker.REQUEST_POLL_PERMISSION:
                            continue
                        self.assertEqual(frame, worker.POLL_DATA)
                        stream.read(read_int(stream))
                    self.assertEqual(read_int(stream), 0)
                    json.loads(stream.read(read_int(stream)))  # offset
                    metrics_pos = stream.tell()
                    self.assertEqual(read_int(stream), SpecialLengths.METRICS_DATA)
                    report = json.loads(stream.read(read_int(stream)))
                    self.assertIn("bootTimestampMs", report)
                    self.assertEqual(
                        self._chunk_index(sends, footer_pos),
                        self._chunk_index(sends, metrics_pos),
                        "offset footer and metrics report must share one send",
                    )
                    responses += 1
                self.assertEqual(read_int(stream), 0)
                self.assertEqual(read_int(stream), SpecialLengths.END_OF_STREAM)
                self.assertEqual(responses, len(poll_grants))

    def test_mid_response_error_frame_rides_the_buffered_response_send(self):
        # When a response fails mid-way (here json.dumps rejects a NaN offset after the Arrow
        # end-of-stream marker is buffered), the buffered tail and the exception frame leave in the
        # exception handler's single flush. Per-batch flushes are preserved, so the earlier batches
        # are their own sends; the point is that no finalizer flush splits the buffered Arrow tail
        # from the exception frame, so the exception frame's send still carries POLL_DATA bytes.
        class NanOffsetReader(DataSourceStreamReader, SupportsRealTimeMode):
            def initialOffset(self):
                return {"0": 0}

            def read(self, partition):
                raise AssertionError("Use poll")

            def planInputPartitions(self, start):
                return [InputPartition(0)]

            def poll(self, timeout):
                return iter([(1,), (2,)]), float("nan")

        sends = self._record_main_sends(NanOffsetReader, [[]], 1, 0)
        error_marker = SpecialLengths.PYTHON_EXCEPTION_THROWN.to_bytes(4, "big", signed=True)
        error_pos = b"".join(sends).find(error_marker)
        self.assertNotEqual(error_pos, -1, "the exception frame must be present")
        error_send = sends[self._chunk_index(sends, error_pos)]
        self.assertIn(
            worker.POLL_DATA.to_bytes(4, "big", signed=True),
            error_send,
            "the buffered Arrow tail and the exception frame must share one send",
        )

    def test_source_read_captures_connector_time_and_excludes_handshake(self):
        # O1 placement proof: source-read is timed inside pollBatch.records() around poll()/next(),
        # so a slow connector poll lands in pythonRtmSourceReadTime. With no grant there is no
        # handshake, so permission wait is 0 (the request write/flush are never in source-read).
        import time as real_time

        from pyspark.worker_metrics import WorkerMetrics

        reader = self.Reader([(iter([(1,)]), 1)])
        connector_poll = reader.poll

        def slow_poll(timeout):
            real_time.sleep(0.02)  # 20ms of connector work
            return connector_poll(timeout)

        reader.poll = slow_poll
        helper = _RealTimePartitionReader(reader, InputPartition(0), 0)
        WorkerMetrics().reset()
        request = io.BytesIO()
        write_long(1000, request)
        request.seek(0)
        poll_func(
            helper,
            DataSource({}),
            StructType([StructField("id", LongType())]),
            1,
            request,
            io.BytesIO(),
            True,
        )
        values = WorkerMetrics().to_dict()
        self.assertGreaterEqual(values["pythonRtmSourceReadTime"], 15)  # ~20ms connector poll
        self.assertEqual(values["pythonRtmPollPermissionWaitTime"], 0)

    def test_arrow_preparation_times_tuple_conversion_only_not_native(self):
        import pyarrow as pa

        from pyspark.sql.worker.plan_data_source_read import records_to_arrow_batches
        from pyspark.worker_metrics import WorkerMetrics

        schema = StructType([StructField("id", LongType())])
        ticks = [0]

        def fake_perf():
            ticks[0] += 1_000_000  # 1ms per clock read, so any timed region registers > 0
            return ticks[0]

        with patch(
            "pyspark.sql.worker.plan_data_source_read.time.perf_counter_ns", side_effect=fake_perf
        ):
            metrics = WorkerMetrics()
            metrics.reset()
            timer = metrics.measure("pythonRtmArrowPreparationTime")
            list(
                records_to_arrow_batches(
                    iter([(1,), (2,)]), 2, schema, DataSource({}), arrow_prep_timer=timer
                )
            )
            self.assertGreater(metrics.to_dict()["pythonRtmArrowPreparationTime"], 0)

            metrics.reset()
            timer = metrics.measure("pythonRtmArrowPreparationTime")
            native = pa.record_batch([pa.array([1, 2], type=pa.int64())], names=["id"])
            list(
                records_to_arrow_batches(
                    iter([native]), 2, schema, DataSource({}), arrow_prep_timer=timer
                )
            )
            # Connector-built native Arrow is passed through without framework conversion: 0.
            self.assertEqual(metrics.to_dict()["pythonRtmArrowPreparationTime"], 0)

    def test_lazy_warm_skipped_for_native_and_empty_connectors(self):
        # N3 (deterministic): the cold-start warm fires only on the tuple-conversion path. A
        # native-IPC connector (first element is a pa.RecordBatch) and an empty connector never
        # reach that path, so they never warm and never pay the one-time import (pythonInitTime
        # unchanged).
        import pyarrow as pa

        import pyspark.sql.worker.plan_data_source_read as pdsr
        from pyspark.sql.worker.plan_data_source_read import records_to_arrow_batches
        from pyspark.worker_metrics import WorkerMetrics

        schema = StructType([StructField("id", LongType())])
        metrics = WorkerMetrics()
        # Native IPC passthrough.
        pdsr._tuple_conversion_warmed = False
        metrics.reset()
        native = pa.record_batch([pa.array([1, 2], type=pa.int64())], names=["id"])
        list(
            records_to_arrow_batches(
                iter([native]),
                2,
                schema,
                DataSource({}),
                arrow_prep_timer=metrics.measure("pythonRtmArrowPreparationTime"),
            )
        )
        self.assertFalse(pdsr._tuple_conversion_warmed, "native IPC must not trigger the warm")
        # Empty connector.
        pdsr._tuple_conversion_warmed = False
        metrics.reset()
        list(
            records_to_arrow_batches(
                iter([]),
                2,
                schema,
                DataSource({}),
                arrow_prep_timer=metrics.measure("pythonRtmArrowPreparationTime"),
            )
        )
        self.assertFalse(pdsr._tuple_conversion_warmed, "empty connector must not trigger the warm")

    def test_lazy_warm_runs_once_and_is_excluded_from_arrow_prep(self):
        # N3 (deterministic -- no wall-clock threshold): the warm runs exactly once per process, on
        # the first TIMED tuple conversion, BEFORE the prep clock starts -- so its conversion work
        # is NOT counted in pythonRtmArrowPreparationTime. A fake perf clock advances 1ms/converter
        # call; the warm does 1 convert (untimed) and the real conversion does 3 (timed at cap 3).
        import pyspark.sql.worker.plan_data_source_read as pdsr
        from pyspark.sql.worker.plan_data_source_read import records_to_arrow_batches
        from pyspark.worker_metrics import WorkerMetrics

        convert_calls = [0]
        fake = [0]
        original = pdsr.LocalDataToArrowConversion._create_converter

        def recording(data_type, *args, **kwargs):
            conv = original(data_type, *args, **kwargs)

            def wrapped(value):
                convert_calls[0] += 1
                fake[0] += 1_000_000
                return conv(value) if conv is not None else value

            return wrapped

        schema = StructType([StructField("id", LongType())])
        rows = [(1,), (2,), (3,)]
        metrics = WorkerMetrics()

        def run_conversion(timer):
            with (
                patch(
                    "pyspark.sql.worker.plan_data_source_read.time.perf_counter_ns", lambda: fake[0]
                ),
                patch.object(
                    pdsr.LocalDataToArrowConversion, "_create_converter", staticmethod(recording)
                ),
            ):
                list(
                    records_to_arrow_batches(
                        iter(rows), 3, schema, DataSource({}), arrow_prep_timer=timer
                    )
                )

        pdsr._tuple_conversion_warmed = False  # force a cold process
        metrics.reset()
        run_conversion(metrics.measure("pythonRtmArrowPreparationTime"))
        self.assertTrue(pdsr._tuple_conversion_warmed, "the first timed tuple conversion must warm")
        self.assertEqual(convert_calls[0], 4, "1 warm convert + 3 real converts")
        # Prep timed ONLY the 3 real converts (3ms); the warm convert ran before the prep clock.
        self.assertEqual(metrics.to_dict()["pythonRtmArrowPreparationTime"], 3)
        # Once per process: a second conversion does NOT warm again (3 real converts, no warm).
        convert_calls[0] = 0
        metrics.reset()
        run_conversion(metrics.measure("pythonRtmArrowPreparationTime"))
        self.assertEqual(convert_calls[0], 3, "no second warm; only the real converts run")
        self.assertEqual(metrics.to_dict()["pythonRtmArrowPreparationTime"], 3)

    def test_lazy_warm_runs_under_first_poll_not_partition_init(self):
        # N3: with the warm moved off partition init, the FIRST converter build in a real worker run
        # now happens lazily under poll_func (inside _warm_tuple_conversion_once), not at init. This
        # pins the relocated boundary: the import cost lands in first-poll processing, off phases.
        import pyspark.sql.worker.plan_data_source_read as pdsr
        from pyspark.core.files import SparkFiles
        from pyspark.taskcontext import TaskContext
        from pyspark.worker_metrics import WorkerMetrics

        def stack_qualnames():
            frame, names = sys._getframe(1), []
            while frame is not None:
                names.append(frame.f_code.co_qualname)
                frame = frame.f_back
            return names

        _pbm_scenario[0] = None
        pdsr._tuple_conversion_warmed = False
        WorkerMetrics().reset()

        request = io.BytesIO()
        version = f"{sys.version_info.major}.{sys.version_info.minor}"
        write_with_length(version.encode(), request)
        context = dict(
            stageId=0,
            partitionId=0,
            attemptNumber=0,
            taskAttemptId=0,
            cpus=1,
            resources={},
            localProperties={},
        )
        write_with_length(json.dumps(context).encode(), request)
        write_with_length(b"", request)
        write_int(0, request)
        request.write(b"\x00")
        write_int(0, request)
        pickleSer._write_with_length(_PhaseBoundarySource({}, "tuples"), request)
        write_with_length(StructType([StructField("id", LongType())]).json().encode(), request)
        write_int(1, request)
        write_long(0, request)  # batch delay 0 -> exactly one connector poll per response
        write_int(1, request)  # F flag: detailed timing ON (rev5 timer semantics)
        write_int(worker.INITIALIZE_REAL_TIME_PARTITION_FUNC_ID, request)
        pickleSer._write_with_length(InputPartition(0), request)
        write_int(worker.POLL_FUNC_ID, request)
        write_long(1000, request)
        write_int(worker.STOP_FUNC_ID, request)
        write_int(SpecialLengths.END_OF_STREAM, request)

        warm_stack = []
        original_warm = pdsr._warm_tuple_conversion_once

        def recording_warm(data_source):
            if not warm_stack:
                warm_stack.extend(stack_qualnames())
            return original_warm(data_source)

        old_root, old_path, old_context = (
            SparkFiles._root_directory,
            sys.path[:],
            TaskContext.get(),
        )
        try:
            with (
                patch.object(worker, "_WORKER_ROLE", "executor"),
                patch.object(pdsr, "_warm_tuple_conversion_once", recording_warm),
            ):
                worker.main(io.BytesIO(request.getvalue()), io.BytesIO())
        finally:
            SparkFiles._root_directory = old_root
            sys.path[:] = old_path
            TaskContext._setTaskContext(old_context)

        self.assertTrue(warm_stack, "the lazy warm never ran during the worker run")
        # The warm now runs under poll_func (lazy, during the first poll), NOT at partition init:
        # its stack goes _warm... <- records_to_arrow_batches <- poll_func, with no init handler.
        self.assertIn(
            "poll_func", warm_stack, "the lazy warm must run under poll_func, not at partition init"
        )
        self.assertTrue(pdsr._tuple_conversion_warmed)
        self.assertIn("pandas", sys.modules)

    def _pollbatch_helper(self, poll_impl):
        # Build a _RealTimePartitionReader over a connector whose poll() is poll_impl. A long batch
        # delay keeps pollBatch willing to loop, so cleanup is driven by the consumer, not timeout.
        class Reader(SupportsRealTimeMode):
            def planInputPartitions(self, start):
                return [InputPartition(start)]

            def open(self, partition):
                pass

            def poll(self, timeout):
                return poll_impl()

            def close(self):
                pass

        return _RealTimePartitionReader(Reader(), InputPartition(0), 10_000_000)

    class _RecordingCloseIterator:
        # A NON-generator iterator whose close() counts calls. Unlike a generator (whose finally
        # also runs on exhaustion or garbage collection), its close() runs ONLY when called
        # explicitly -- so these tests pin exactly when pollBatch closes the connector iterator.
        def __init__(self, rows, error_after=None):
            self._rows = iter(rows)
            self._error_after = error_after
            self._emitted = 0
            self.close_count = 0

        def __iter__(self):
            return self

        def __next__(self):
            if self._error_after is not None and self._emitted >= self._error_after:
                raise RuntimeError("boom")
            value = next(self._rows)  # may raise StopIteration to end iteration
            self._emitted += 1
            return value

        def close(self):
            self.close_count += 1

    def test_pollbatch_no_explicit_close_on_full_drain(self):
        # N5 (matches `yield from`): a normal drain ends via StopIteration and must NOT explicitly
        # close the connector iterator; every record is still yielded. S7 / FM8 (= validator M7):
        # this holds in BOTH timing modes -- a disabled path that closes on drain (FM8) is caught by
        # the time_source_read=False case here.
        for time_source_read in (True, False):
            with self.subTest(time_source_read=time_source_read):
                it = self._RecordingCloseIterator([(1,), (2,), (3,)])
                helper = self._pollbatch_helper(lambda: (it, 7))
                gen = helper.pollBatch(1000, lambda: 0, time_source_read=time_source_read)
                self.assertEqual(list(gen), [(1,), (2,), (3,)])
                self.assertEqual(it.close_count, 0)
                self.assertEqual(helper.offset, 7)

    def test_pollbatch_no_explicit_close_on_connector_error(self):
        # N5 (matches `yield from`): a connector error propagates through the connector's own frame;
        # pollBatch must NOT close here (so the original error is never masked) -> close_count 0.
        # S7: the cleanup contract is UNCONDITIONAL in both timing modes.
        for time_source_read in (True, False):
            with self.subTest(time_source_read=time_source_read):
                it = self._RecordingCloseIterator([(1,)], error_after=1)
                helper = self._pollbatch_helper(lambda: (it, 1))
                gen = helper.pollBatch(1000, lambda: 0, time_source_read=time_source_read)
                self.assertEqual(next(gen), (1,))
                with self.assertRaisesRegex(RuntimeError, "boom"):
                    next(gen)
                self.assertEqual(it.close_count, 0)

    def test_pollbatch_explicit_close_once_on_early_close(self):
        # N5 (matches `yield from`): closing the pollBatch generator early (GeneratorExit) closes
        # the connector iterator exactly once; a second close is an idempotent no-op. S7: the
        # cleanup is UNCONDITIONAL in both timing modes (detailed timing on and off).
        for time_source_read in (True, False):
            with self.subTest(time_source_read=time_source_read):
                it = self._RecordingCloseIterator([(1,), (2,), (3,)])
                helper = self._pollbatch_helper(lambda: (it, 1))
                gen = helper.pollBatch(1000, lambda: 0, time_source_read=time_source_read)
                self.assertEqual(next(gen), (1,))  # suspend the connector mid-iteration
                self.assertEqual(it.close_count, 0)
                gen.close()  # consumer early-close -> one explicit close
                self.assertEqual(it.close_count, 1)
                gen.close()  # idempotent: outer already closed, no second close
                self.assertEqual(it.close_count, 1)

    def test_pollbatch_early_close_runs_retained_generator_finally(self):
        # N5: a connector GENERATOR whose reference is RETAINED (so garbage collection cannot be
        # what runs its finally) must still have its finally run on an early close -- proving that
        # pollBatch closes it explicitly rather than relying on GC. S7: in BOTH timing modes.
        for time_source_read in (True, False):
            with self.subTest(time_source_read=time_source_read):
                events = []

                def connector_rows():
                    try:
                        yield (1,)
                        yield (2,)
                    finally:
                        events.append("closed")

                retained = connector_rows()
                helper = self._pollbatch_helper(lambda: (retained, 1))
                gen = helper.pollBatch(1000, lambda: 0, time_source_read=time_source_read)
                self.assertEqual(next(gen), (1,))
                self.assertEqual(events, [])
                gen.close()
                self.assertEqual(events, ["closed"])
                self.assertIsNotNone(retained)  # keep the reference live through the assertion

    def test_pollbatch_plain_iterator_without_close_is_handled(self):
        # N5: a connector returning a plain iterator (no close()) must still work and drain fully,
        # in BOTH timing modes (a disabled-path drain-close regression would still drain here).
        for time_source_read in (True, False):
            with self.subTest(time_source_read=time_source_read):
                helper = self._pollbatch_helper(lambda: (iter([(1,), (2,)]), 3))
                self.assertEqual(
                    list(helper.pollBatch(1000, lambda: 0, time_source_read=time_source_read)),
                    [(1,), (2,)],
                )

    def test_init_report_carries_all_four_rtm_phase_keys(self):
        # N2 end-to-end (Python): the init report, emitted before any poll, must already carry all
        # four RTM phase keys -- including pythonDataWriteTime registered at partition init -- so
        # the JVM's strict readReport contract never hits a missing key for an init or empty report.
        from pyspark.core.files import SparkFiles
        from pyspark.taskcontext import TaskContext
        from pyspark.worker_metrics import WorkerMetrics

        _pbm_scenario[0] = None
        WorkerMetrics().reset()
        request = io.BytesIO()
        version = f"{sys.version_info.major}.{sys.version_info.minor}"
        write_with_length(version.encode(), request)
        context = dict(
            stageId=0,
            partitionId=0,
            attemptNumber=0,
            taskAttemptId=0,
            cpus=1,
            resources={},
            localProperties={},
        )
        write_with_length(json.dumps(context).encode(), request)
        write_with_length(b"", request)
        write_int(0, request)
        request.write(b"\x00")
        write_int(0, request)
        pickleSer._write_with_length(_PhaseBoundarySource({}, "tuples"), request)
        write_with_length(StructType([StructField("id", LongType())]).json().encode(), request)
        write_int(1, request)
        write_long(0, request)
        write_int(1, request)  # F flag: detailed timing ON (rev5 timer semantics)
        write_int(worker.INITIALIZE_REAL_TIME_PARTITION_FUNC_ID, request)
        pickleSer._write_with_length(InputPartition(0), request)
        write_int(worker.STOP_FUNC_ID, request)
        write_int(SpecialLengths.END_OF_STREAM, request)
        response = io.BytesIO()
        old_root, old_path, old_context = (
            SparkFiles._root_directory,
            sys.path[:],
            TaskContext.get(),
        )
        try:
            with patch.object(worker, "_WORKER_ROLE", "executor"):
                worker.main(io.BytesIO(request.getvalue()), response)
        finally:
            SparkFiles._root_directory = old_root
            sys.path[:] = old_path
            TaskContext._setTaskContext(old_context)
        response.seek(0)
        # startup-success int, then the INITIALIZE success int, then the METRICS_DATA init report.
        self.assertEqual([read_int(response), read_int(response)], [0, 0])
        self.assertEqual(read_int(response), SpecialLengths.METRICS_DATA)
        report = json.loads(response.read(read_int(response)))
        for key in (
            "pythonRtmSourceReadTime",
            "pythonRtmArrowPreparationTime",
            "pythonDataWriteTime",
            "pythonRtmPollPermissionWaitTime",
        ):
            self.assertIn(key, report, f"init report missing {key}")

    def test_converter_arrow_prep_param_does_not_change_output(self):
        from pyspark.sql.worker.plan_data_source_read import records_to_arrow_batches
        from pyspark.worker_metrics import WorkerMetrics

        schema = StructType([StructField("id", LongType())])
        rows = [(1,), (2,), (3,)]
        without = [
            b.to_pydict() for b in records_to_arrow_batches(iter(rows), 2, schema, DataSource({}))
        ]
        metrics = WorkerMetrics()
        metrics.reset()
        timer = metrics.measure("pythonRtmArrowPreparationTime")
        with_timer = [
            b.to_pydict()
            for b in records_to_arrow_batches(
                iter(rows), 2, schema, DataSource({}), arrow_prep_timer=timer
            )
        ]
        self.assertEqual(without, with_timer)
        # The non-RTM path (no timer) records nothing for the metric.
        metrics.reset()
        list(records_to_arrow_batches(iter(rows), 2, schema, DataSource({})))
        self.assertNotIn("pythonRtmArrowPreparationTime", metrics.to_dict())

    def test_worker_metrics_reset_clears_phase_timers_per_task(self):
        from pyspark.worker_metrics import WorkerMetrics

        metrics = WorkerMetrics()
        metrics.reset()
        metrics.measure("pythonRtmSourceReadTime").add_duration_ns(5_000_000)
        self.assertEqual(metrics.to_dict()["pythonRtmSourceReadTime"], 5)
        metrics.reset()  # a reused worker starts the next task's timers fresh
        self.assertNotIn("pythonRtmSourceReadTime", metrics.to_dict())

    def test_public_api_matches_approved_signatures_and_defaults(self):
        import inspect

        self.assertEqual(SupportsRealTimeMode.__abstractmethods__, {"planInputPartitions", "poll"})
        for method, parameters in (
            ("planInputPartitions", ["self", "start"]),
            ("open", ["self", "partition"]),
            ("poll", ["self", "timeout"]),
            ("close", ["self"]),
            ("mergeOffsets", ["self", "offsets"]),
        ):
            self.assertEqual(
                list(inspect.signature(getattr(SupportsRealTimeMode, method)).parameters),
                parameters,
            )
        reader = self.Reader([])
        self.assertIsNone(SupportsRealTimeMode.open(reader, InputPartition("opaque")))
        self.assertIsNone(SupportsRealTimeMode.close(reader))

    def test_default_merge_contains_only_completed_reports_including_null(self):
        reader = self.Reader([])
        self.assertEqual(reader.mergeOffsets([]), {})
        self.assertEqual(reader.mergeOffsets([{"partition": 1, "offset": None}]), {"1": None})
        self.assertEqual(
            reader.mergeOffsets([{"partition": 0, "offset": {"cursor": "opaque"}}]),
            {"0": {"cursor": "opaque"}},
        )
        # The helper stays report-only; the driver overlays only its inherited implementation.
        self.assertNotIn("1", reader.mergeOffsets([{"partition": 0, "offset": 18}]))

    def test_zero_delay_admits_one_complete_poll(self):
        reader = self.Reader([(iter([(1,), (2,), (3,)]), 3)])
        helper = _RealTimePartitionReader(reader, InputPartition(0), 0)
        rows = list(helper.pollBatch(1000, lambda: 0, True))
        offset = helper.offset
        self.assertEqual(list(rows), [(1,), (2,), (3,)])
        self.assertEqual(offset, 3)
        self.assertEqual(len(reader.calls), 1)
        helper.close()
        self.assertTrue(reader.closed)

    def test_unconsumed_response_has_no_completed_offset(self):
        reader = self.Reader([])
        helper = _RealTimePartitionReader(reader, InputPartition(17))
        rows = helper.pollBatch(100, lambda: self.fail(), True)
        rows.close()
        self.assertEqual(reader.calls, [])
        self.assertIsNone(helper.offset)

    def test_coalescing_window_starts_before_lazy_iteration(self):
        reader = self.Reader([(iter([(1,)]), 1)])
        helper = _RealTimePartitionReader(reader, InputPartition(0))
        # Delaying conversion must consume the original response's coalescing window.
        with patch(
            "pyspark.sql.streaming.real_time_source.time.monotonic",
            side_effect=[0.0, 0.02, 0.02],
        ):
            rows = helper.pollBatch(1000, lambda: self.fail(), True)
            self.assertEqual(list(rows), [(1,)])
        self.assertEqual(reader.calls, [0.0])
        self.assertEqual(helper.offset, 1)

    def test_deadline_checked_before_each_additional_poll(self):
        reader = self.Reader([(iter([(1,)]), 1)])
        helper = _RealTimePartitionReader(reader, InputPartition(0))
        # A deterministic clock makes the first admitted poll exceed the admission budget.
        with patch(
            "pyspark.sql.streaming.real_time_source.time.monotonic", side_effect=[0.0, 0.0, 0.020]
        ):
            rows = list(helper.pollBatch(5, lambda: 0, True))
            offset = helper.offset
        self.assertEqual(list(rows), [(1,)])
        self.assertEqual(offset, 1)
        self.assertEqual(reader.calls, [5.0 / 1000])

    def test_completed_null_replaces_start_and_empty_poll_is_valid(self):
        reader = self.Reader([(iter([]), None)])
        helper = _RealTimePartitionReader(reader, InputPartition(17), 0)
        rows = list(helper.pollBatch(100, lambda: 0, True))
        offset = helper.offset
        self.assertEqual(list(rows), [])
        self.assertIsNone(offset)
        self.assertEqual(reader.start, 17)

    def test_submillisecond_delay_is_preserved(self):
        reader = self.Reader([(iter([(1,)]), 1)])
        helper = _RealTimePartitionReader(reader, InputPartition(None), 500000)
        self.assertEqual(helper.batch_delay_seconds, 0.0005)
        with patch(
            "pyspark.sql.streaming.real_time_source.time.monotonic", side_effect=[0.0, 0.0, 0.001]
        ):
            rows = list(helper.pollBatch(1000, lambda: 0, True))
        self.assertEqual(list(rows), [(1,)])
        self.assertEqual(reader.calls, [0.0005])

    def test_invalid_poll_result_fails(self):
        for result in [iter([]), ([], 1), (iter([]), 1, 2)]:
            with self.subTest(result=result):
                reader = self.Reader([result])
                helper = _RealTimePartitionReader(reader, InputPartition(0), 0)
                with self.assertRaises(TypeError):
                    list(helper.pollBatch(100, lambda: 0, True))

    def test_poll_response_finishes_arrow_before_success_status(self):
        position = {"id": "A", "position": None}
        reader = self.Reader([(iter([(1,), (2,)]), position)])
        helper = _RealTimePartitionReader(reader, InputPartition(17), 0)
        request = io.BytesIO()
        write_long(1000, request)
        request.seek(0)
        response = io.BytesIO()
        schema = StructType([StructField("id", LongType())])
        poll_func(helper, DataSource({}), schema, 1, request, response, True)
        response.seek(0)
        self.assertEqual(read_int(response), worker.POLL_RESULT)
        arrow_data = self._read_arrow_frames(response)
        self.assertEqual(read_int(arrow_data), 1)
        self.assertEqual(read_int(arrow_data), SpecialLengths.START_ARROW_STREAM)
        batches = list(ArrowStreamSerializer().load_stream(arrow_data))
        self.assertEqual([batch.to_pydict() for batch in batches], [{"id": [1]}, {"id": [2]}])
        self.assertEqual(read_int(response), 0)
        self.assertEqual(json.loads(response.read(read_int(response))), position)
        self.assertEqual(response.read(), b"")

    def test_delayed_dispatch_preserves_one_admitted_poll_and_denies_the_next(self):
        engine_deadline = 1.000
        engine_receipt_time = 1.003
        for position in (1, None):
            with self.subTest(position=position):
                reader = self.Reader([(iter([(1,)]), position), (iter([(2,)]), 2)])
                helper = _RealTimePartitionReader(reader, InputPartition(17))
                permissions = []

                def authorize():
                    permissions.append(engine_receipt_time)
                    return int(max(0, engine_deadline - engine_receipt_time) * 1000)

                # The Python monotonic origin is unrelated to the engine clock.
                with patch(
                    "pyspark.sql.streaming.real_time_source.time.monotonic", return_value=9000.0
                ):
                    rows = list(helper.pollBatch(2, authorize, True))
                    offset = helper.offset
                self.assertEqual(list(rows), [(1,)])
                self.assertEqual(offset, position)
                self.assertEqual(len(reader.calls), 1)
                self.assertEqual(len(permissions), 1)

    def test_additional_poll_requires_one_grant_and_can_complete_with_none(self):
        reader = self.Reader([(iter([(1,)]), 1), (iter([(2,)]), None)])
        helper = _RealTimePartitionReader(reader, InputPartition(17))
        permissions = []

        def authorize():
            grant = 3 if not permissions else 0
            permissions.append(grant)
            return grant

        with patch("pyspark.sql.streaming.real_time_source.time.monotonic", return_value=0.0):
            rows = list(helper.pollBatch(1000, authorize, True))
            offset = helper.offset
        self.assertEqual(list(rows), [(1,), (2,)])
        self.assertIsNone(offset)
        self.assertEqual(permissions, [3, 0])
        self.assertEqual(reader.calls, [0.01, 0.003])

    def test_positive_grant_delayed_past_local_window_still_admits_one_poll(self):
        reader = self.Reader([(iter([(1,)]), 1), (iter([(2,)]), 2)])
        helper = _RealTimePartitionReader(reader, InputPartition(0))
        permissions = []

        def authorize():
            permissions.append(6)
            return 6

        with patch(
            "pyspark.sql.streaming.real_time_source.time.monotonic",
            side_effect=[0.0, 0.0, 0.002, 0.012, 0.012],
        ):
            rows = list(helper.pollBatch(10, authorize, True))
            offset = helper.offset
        self.assertEqual(list(rows), [(1,), (2,)])
        self.assertEqual(offset, 2)
        self.assertEqual(permissions, [6])
        self.assertEqual(reader.calls, [0.01, 0.0])

    def test_expired_local_window_and_zero_delay_do_not_request_permission(self):
        for delay, last_time in [(0, 0.0), (10_000_000, 0.01)]:
            with self.subTest(delay=delay):
                reader = self.Reader([(iter([(1,)]), 1)])
                helper = _RealTimePartitionReader(reader, InputPartition(0), delay)
                permissions = []

                def authorize():
                    permissions.append(True)
                    return 1000

                with patch(
                    "pyspark.sql.streaming.real_time_source.time.monotonic",
                    side_effect=[0.0, 0.0, last_time],
                ):
                    rows = list(helper.pollBatch(1000, authorize, True))
                    offset = helper.offset
                self.assertEqual(list(rows), [(1,)])
                self.assertEqual(offset, 1)
                self.assertEqual(permissions, [])

    def test_permission_frame_and_success_footer_are_unambiguous(self):
        reader = self.Reader([(iter([(1,)]), 1)])
        helper = _RealTimePartitionReader(reader, InputPartition(0))
        request = io.BytesIO()
        write_long(2, request)
        write_long(0, request)
        request.seek(0)
        response = io.BytesIO()
        schema = StructType([StructField("id", LongType())])
        with patch("pyspark.sql.streaming.real_time_source.time.monotonic", return_value=0.0):
            poll_func(helper, DataSource({}), schema, 2, request, response, True)
        response.seek(0)
        self.assertEqual(read_int(response), worker.POLL_RESULT)
        permissions = []
        arrow_data = self._read_arrow_frames(response, permissions)
        self.assertEqual(permissions, [worker.REQUEST_POLL_PERMISSION])
        self.assertEqual(read_int(arrow_data), worker.NON_EMPTY_PYARROW_RECORD_BATCHES)
        self.assertEqual(read_int(arrow_data), SpecialLengths.START_ARROW_STREAM)
        self.assertEqual(
            [batch.to_pydict() for batch in ArrowStreamSerializer().load_stream(arrow_data)],
            [{"id": [1]}],
        )
        self.assertEqual(read_int(response), 0)
        self.assertEqual(json.loads(response.read(read_int(response))), 1)
        self.assertEqual(response.read(), b"")
        self.assertEqual(request.read(), b"")
        self.assertEqual(len(reader.calls), 1)

    def _read_arrow_frames(self, response, permissions=None):
        chunks = []
        while True:
            frame = read_int(response)
            if frame == worker.POLL_DATA_END:
                return io.BytesIO(b"".join(chunks))
            if frame == worker.REQUEST_POLL_PERMISSION:
                if permissions is not None:
                    permissions.append(frame)
            else:
                self.assertEqual(frame, worker.POLL_DATA)
                chunks.append(response.read(read_int(response)))

    def test_arrow_delivery_precedes_completion_of_later_poll(self):
        class Output(io.BytesIO):
            flushed = b""

            def flush(self):
                self.flushed = self.getvalue()

        response = Output()
        helper = None

        def later_records():
            yield (2,)
            yield (3,)
            yield (4,)
            # Serialization must have written the first full batch before asking for row five.
            prefix = io.BytesIO(response.flushed)
            self.assertEqual(read_int(prefix), worker.POLL_RESULT)
            chunks = []
            while prefix.tell() < len(prefix.getvalue()):
                frame = read_int(prefix)
                if frame == worker.POLL_DATA:
                    chunks.append(prefix.read(read_int(prefix)))
                else:
                    self.assertEqual(frame, worker.REQUEST_POLL_PERMISSION)
            arrow_data = io.BytesIO(b"".join(chunks))
            self.assertEqual(read_int(arrow_data), worker.NON_EMPTY_PYARROW_RECORD_BATCHES)
            self.assertEqual(read_int(arrow_data), SpecialLengths.START_ARROW_STREAM)
            batch = next(ArrowStreamSerializer().load_stream(arrow_data))
            self.assertEqual(batch.to_pydict(), {"id": [1, 2, 3, 4]})
            self.assertIsNone(helper.offset)
            yield (5,)
            yield (6,)
            yield (7,)
            yield (8,)
            yield (9,)

        reader = self.Reader([(iter([(1,)]), 1), (later_records(), None)])
        helper = _RealTimePartitionReader(reader, InputPartition(0))
        request = io.BytesIO()
        write_long(1000, request)
        write_long(1000, request)
        write_long(0, request)
        request.seek(0)
        schema = StructType([StructField("id", LongType())])
        with patch("pyspark.sql.streaming.real_time_source.time.monotonic", return_value=0.0):
            poll_func(helper, DataSource({}), schema, 4, request, response, True)
        response.seek(0)
        self.assertEqual(read_int(response), worker.POLL_RESULT)
        arrow_data = self._read_arrow_frames(response)
        self.assertEqual(read_int(arrow_data), worker.NON_EMPTY_PYARROW_RECORD_BATCHES)
        self.assertEqual(read_int(arrow_data), SpecialLengths.START_ARROW_STREAM)
        batches = list(ArrowStreamSerializer().load_stream(arrow_data))
        self.assertEqual([b.num_rows for b in batches], [4, 4, 1])
        self.assertEqual(read_int(response), 0)
        self.assertIsNone(json.loads(response.read(read_int(response))))
        self.assertEqual(len(reader.calls), 2)

    def test_arrow_batch_size_does_not_limit_time_authorized_polls(self):
        import pyarrow as pa

        for mode in ("tuple", "native", "zero-column", "empty-tuple", "empty-native"):
            for ending in ("denial", "deadline"):
                with self.subTest(mode=mode, ending=ending):
                    clock = [0.0]
                    first_count = 0 if mode.startswith("empty") else 10001
                    second_count = 10002
                    native = mode.endswith("native")
                    schema = (
                        StructType([])
                        if mode == "zero-column"
                        else StructType([StructField("id", LongType())])
                    )

                    def records(start, count, last=False):
                        if last and ending == "deadline":
                            clock[0] = 0.02
                        if native:
                            yield pa.record_batch(
                                [pa.array(range(start, start + count), type=pa.int64())],
                                names=["id"],
                            )
                        else:
                            for value in range(start, start + count):
                                yield () if mode == "zero-column" else (value,)

                    reader = self.Reader(
                        [
                            (records(0, first_count), 1),
                            (records(first_count, second_count, last=True), None),
                        ]
                    )
                    helper = _RealTimePartitionReader(reader, InputPartition(17))
                    request, response = io.BytesIO(), io.BytesIO()
                    write_long(1000, request)
                    write_long(1000, request)
                    if ending == "denial":
                        write_long(0, request)
                    request.seek(0)
                    # The clock changes inside an admitted poll to verify complete consumption.
                    with patch(
                        "pyspark.sql.streaming.real_time_source.time.monotonic",
                        side_effect=lambda: clock[0],
                    ):
                        poll_func(helper, DataSource({}), schema, 10000, request, response, True)
                    response.seek(0)
                    self.assertEqual(read_int(response), worker.POLL_RESULT)
                    permissions = []
                    arrow_data = self._read_arrow_frames(response, permissions)
                    self.assertEqual(read_int(arrow_data), worker.NON_EMPTY_PYARROW_RECORD_BATCHES)
                    self.assertEqual(read_int(arrow_data), SpecialLengths.START_ARROW_STREAM)
                    batches = list(ArrowStreamSerializer().load_stream(arrow_data))
                    expected_count = first_count + second_count
                    expected_sizes = (
                        [first_count, second_count]
                        if native
                        else ([10000] * (expected_count // 10000) + [expected_count % 10000])
                    )
                    self.assertEqual([batch.num_rows for batch in batches], expected_sizes)
                    if mode == "zero-column":
                        self.assertTrue(all(batch.num_columns == 0 for batch in batches))
                    else:
                        self.assertEqual(
                            [value for batch in batches for value in batch.column(0).to_pylist()],
                            list(range(expected_count)),
                        )
                    self.assertEqual(read_int(response), 0)
                    self.assertIsNone(json.loads(response.read(read_int(response))))
                    self.assertEqual(response.read(), b"")
                    self.assertEqual(request.read(), b"")
                    self.assertEqual(len(reader.calls), 2)
                    self.assertEqual(len(permissions), 2 if ending == "denial" else 1)

    def test_poll_formats_can_change_after_an_arrow_batch(self):
        import pyarrow as pa

        class Output(io.BytesIO):
            flushed = b""

            def flush(self):
                self.flushed = self.getvalue()

        def tuple_batch_sizes(count):
            return [10000] * (count // 10000) + ([count % 10000] if count % 10000 else [])

        schema = StructType([StructField("id", LongType())])
        for first_native, second_native in (
            (False, False),
            (True, True),
            (False, True),
            (True, False),
        ):
            for first_count in (0, 1, 10000, 10001):
                with self.subTest(formats=(first_native, second_native), first=first_count):
                    response = Output()
                    second_count = 10003
                    total = first_count + second_count

                    def records(start, count, native, last=False):
                        if last and (first_native or first_count >= 10000):
                            prefix = io.BytesIO(response.flushed)
                            self.assertEqual(read_int(prefix), worker.POLL_RESULT)
                            chunks = []
                            while prefix.tell() < len(prefix.getvalue()):
                                frame = read_int(prefix)
                                if frame == worker.POLL_DATA:
                                    chunks.append(prefix.read(read_int(prefix)))
                                else:
                                    self.assertEqual(frame, worker.REQUEST_POLL_PERMISSION)
                            arrow_data = io.BytesIO(b"".join(chunks))
                            self.assertEqual(
                                read_int(arrow_data), worker.NON_EMPTY_PYARROW_RECORD_BATCHES
                            )
                            self.assertEqual(
                                read_int(arrow_data), SpecialLengths.START_ARROW_STREAM
                            )
                            first = next(ArrowStreamSerializer().load_stream(arrow_data))
                            self.assertEqual(first.num_rows, first_count if first_native else 10000)
                        if native:
                            yield pa.record_batch(
                                [pa.array(range(start, start + count), type=pa.int64())],
                                names=["id"],
                            )
                        else:
                            yield from ((value,) for value in range(start, start + count))

                    reader = self.Reader(
                        [
                            (records(0, first_count, first_native), first_count),
                            (records(first_count, second_count, second_native, last=True), total),
                        ]
                    )
                    helper = _RealTimePartitionReader(reader, InputPartition(0), 1_000_000_000)
                    request = io.BytesIO()
                    for budget in (1000, 1000, 0):
                        write_long(budget, request)
                    request.seek(0)
                    # Fixed time keeps both format transitions inside the coalescing window.
                    with patch(
                        "pyspark.sql.streaming.real_time_source.time.monotonic", return_value=0.0
                    ):
                        poll_func(helper, DataSource({}), schema, 10000, request, response, True)
                    response.seek(0)
                    self.assertEqual(read_int(response), worker.POLL_RESULT)
                    permissions = []
                    arrow_data = self._read_arrow_frames(response, permissions)
                    self.assertEqual(read_int(arrow_data), worker.NON_EMPTY_PYARROW_RECORD_BATCHES)
                    self.assertEqual(read_int(arrow_data), SpecialLengths.START_ARROW_STREAM)
                    batches = list(ArrowStreamSerializer().load_stream(arrow_data))
                    if first_native == second_native:
                        sizes = (
                            [first_count, second_count]
                            if first_native
                            else tuple_batch_sizes(total)
                        )
                    else:
                        sizes = [first_count] if first_native else tuple_batch_sizes(first_count)
                        sizes += (
                            [second_count] if second_native else tuple_batch_sizes(second_count)
                        )
                    self.assertEqual([batch.num_rows for batch in batches], sizes)
                    self.assertEqual(
                        [value for batch in batches for value in batch.column(0).to_pylist()],
                        list(range(total)),
                    )
                    self.assertEqual(read_int(response), 0)
                    self.assertEqual(json.loads(response.read(read_int(response))), total)
                    self.assertEqual(response.read(), b"")
                    self.assertEqual(request.read(), b"")
                    self.assertEqual(permissions, [worker.REQUEST_POLL_PERMISSION] * 2)
                    self.assertEqual(len(reader.calls), 2)

    def test_zero_column_formats_can_change_between_polls(self):
        import pyarrow as pa

        def records(count, native):
            if native:
                yield pa.RecordBatch.from_arrays([pa.nulls(count)], names=["row"]).select([])
            else:
                yield from (() for _ in range(count))

        for first_native in (False, True):
            for first_count in (0, 3):
                with self.subTest(first_native=first_native, first_count=first_count):
                    reader = self.Reader(
                        [
                            (records(first_count, first_native), first_count),
                            (records(5, not first_native), first_count + 5),
                        ]
                    )
                    helper = _RealTimePartitionReader(reader, InputPartition(0))
                    request, response = io.BytesIO(), io.BytesIO()
                    for budget in (1000, 1000, 0):
                        write_long(budget, request)
                    request.seek(0)
                    # Fixed time makes the final denied grant end both polls.
                    with patch(
                        "pyspark.sql.streaming.real_time_source.time.monotonic", return_value=0.0
                    ):
                        poll_func(
                            helper, DataSource({}), StructType([]), 2, request, response, True
                        )
                    response.seek(0)
                    self.assertEqual(read_int(response), worker.POLL_RESULT)
                    permissions = []
                    arrow_data = self._read_arrow_frames(response, permissions)
                    self.assertEqual(read_int(arrow_data), worker.NON_EMPTY_PYARROW_RECORD_BATCHES)
                    self.assertEqual(read_int(arrow_data), SpecialLengths.START_ARROW_STREAM)
                    batches = list(ArrowStreamSerializer().load_stream(arrow_data))
                    sizes = (
                        [first_count, 2, 2, 1]
                        if first_native
                        else ([2, 1, 5] if first_count else [5])
                    )
                    self.assertEqual([batch.num_rows for batch in batches], sizes)
                    self.assertTrue(all(batch.num_columns == 0 for batch in batches))
                    self.assertEqual(read_int(response), 0)
                    self.assertEqual(json.loads(response.read(read_int(response))), first_count + 5)
                    self.assertEqual(response.read(), b"")
                    self.assertEqual(request.read(), b"")
                    self.assertEqual(permissions, [worker.REQUEST_POLL_PERMISSION] * 2)
                    self.assertEqual(len(reader.calls), 2)

    def test_later_native_schema_error_has_no_success_footer(self):
        import pyarrow as pa

        for first_native in (False, True):
            with self.subTest(first_native=first_native):
                first = iter([pa.record_batch([pa.array([1, 2], type=pa.int64())], names=["id"])])
                if not first_native:
                    first = iter([(1,), (2,)])
                bad = pa.record_batch([pa.array(["wrong type"])], names=["id"])
                reader = self.Reader([(first, 2), (iter([bad]), 3)])
                helper = _RealTimePartitionReader(reader, InputPartition(0))
                request, response = io.BytesIO(), io.BytesIO()
                for budget in (1000, 1000, 0):
                    write_long(budget, request)
                request.seek(0)
                # Fixed time admits the poll with the invalid native schema.
                with patch(
                    "pyspark.sql.streaming.real_time_source.time.monotonic", return_value=0.0
                ):
                    with self.assertRaises(Exception) as error:
                        poll_func(
                            helper,
                            DataSource({}),
                            StructType([StructField("id", LongType())]),
                            2,
                            request,
                            response,
                            True,
                        )
                self.assertIn("schema", str(error.exception).lower())
                self.assertIsNone(helper.offset)
                response.seek(0)
                self.assertEqual(read_int(response), worker.POLL_RESULT)
                while response.tell() < len(response.getvalue()):
                    frame = read_int(response)
                    if frame == worker.POLL_DATA:
                        response.read(read_int(response))
                    else:
                        self.assertEqual(frame, worker.REQUEST_POLL_PERMISSION)

    def test_failed_response_has_no_completion_or_offset_footer(self):
        for failure in ("poll", "conversion", "offset"):
            with self.subTest(failure=failure):

                def records():
                    yield (1,)
                    yield (2,)
                    if failure == "poll":
                        raise RuntimeError("later records failed")
                    if failure == "conversion":
                        yield (3, 4)

                offset = float("nan") if failure == "offset" else 2
                reader = self.Reader([(records(), offset)])
                helper = _RealTimePartitionReader(reader, InputPartition(17), 0)
                response = io.BytesIO()
                request = io.BytesIO()
                write_long(1000, request)
                request.seek(0)
                schema = StructType([StructField("id", LongType())])
                with self.assertRaises(Exception):
                    poll_func(helper, DataSource({}), schema, 1, request, response, True)
                response.seek(0)
                self.assertEqual(read_int(response), worker.POLL_RESULT)
                while response.tell() < len(response.getvalue()):
                    self.assertEqual(read_int(response), worker.POLL_DATA)
                    response.read(read_int(response))
                if failure != "offset":
                    self.assertIsNone(helper.offset)
                helper.close()
                self.assertTrue(reader.closed)

    def test_empty_response_and_empty_schema_preserve_final_offset(self):
        for rows, position, schema in [
            ([], None, StructType([StructField("id", LongType())])),
            ([(), (), ()], {}, StructType([])),
        ]:
            with self.subTest(rows=rows):
                reader = self.Reader([(iter(rows), position)])
                helper = _RealTimePartitionReader(reader, InputPartition(17), 0)
                response = io.BytesIO()
                request = io.BytesIO()
                write_long(1000, request)
                request.seek(0)
                poll_func(helper, DataSource({}), schema, 2, request, response, True)
                response.seek(0)
                self.assertEqual(read_int(response), worker.POLL_RESULT)
                arrow_data = self._read_arrow_frames(response)
                if rows:
                    self.assertEqual(read_int(arrow_data), worker.NON_EMPTY_PYARROW_RECORD_BATCHES)
                    self.assertEqual(read_int(arrow_data), SpecialLengths.START_ARROW_STREAM)
                    self.assertEqual(
                        sum(b.num_rows for b in ArrowStreamSerializer().load_stream(arrow_data)), 3
                    )
                else:
                    self.assertEqual(read_int(arrow_data), worker.EMPTY_PYARROW_RECORD_BATCHES)
                self.assertEqual(read_int(response), 0)
                self.assertEqual(json.loads(response.read(read_int(response))), position)
                self.assertEqual(response.read(), b"")

    def test_empty_schema_batches_preserve_row_cap_and_buffered_write_count(self):
        class Output(io.BytesIO):
            writes = 0

            def write(self, data):
                self.writes += 1
                return super().write(data)

        for count, expected in [(1024, [1024]), (2049, [1024, 1024, 1])]:
            with self.subTest(count=count):
                output = Output()
                response = io.BufferedWriter(output)

                def records():
                    for index in range(count):
                        if index == 1024:
                            self.assertGreater(output.writes, 0)
                        yield ()

                reader = self.Reader([(records(), None)])
                helper = _RealTimePartitionReader(reader, InputPartition(17), 0)
                request = io.BytesIO()
                write_long(1000, request)
                request.seek(0)
                poll_func(helper, DataSource({}), StructType([]), 1024, request, response, True)
                response.flush()
                self.assertLessEqual(output.writes, len(expected) + 2)
                result = io.BytesIO(output.getvalue())
                self.assertEqual(read_int(result), worker.POLL_RESULT)
                arrow_data = self._read_arrow_frames(result)
                self.assertEqual(read_int(arrow_data), worker.NON_EMPTY_PYARROW_RECORD_BATCHES)
                self.assertEqual(read_int(arrow_data), SpecialLengths.START_ARROW_STREAM)
                batches = list(ArrowStreamSerializer().load_stream(arrow_data))
                self.assertEqual([batch.num_rows for batch in batches], expected)
                self.assertTrue(all(batch.num_columns == 0 for batch in batches))
                self.assertEqual(read_int(result), 0)
                self.assertIsNone(json.loads(result.read(read_int(result))))
                response.close()

    def test_empty_schema_preserves_native_arrow_batches_between_tuple_rows(self):
        import pyarrow as pa

        native = pa.RecordBatch.from_arrays([pa.nulls(7)], names=["unused"]).select([])
        reader = self.Reader([(iter([(), (), (), native, (), (), ()]), 13)])
        helper = _RealTimePartitionReader(reader, InputPartition(0), 0)
        request = io.BytesIO()
        write_long(1000, request)
        request.seek(0)
        response = io.BytesIO()
        poll_func(helper, DataSource({}), StructType([]), 2, request, response, True)
        response.seek(0)
        self.assertEqual(read_int(response), worker.POLL_RESULT)
        arrow_data = self._read_arrow_frames(response)
        self.assertEqual(read_int(arrow_data), worker.NON_EMPTY_PYARROW_RECORD_BATCHES)
        self.assertEqual(read_int(arrow_data), SpecialLengths.START_ARROW_STREAM)
        batches = list(ArrowStreamSerializer().load_stream(arrow_data))
        self.assertEqual([batch.num_rows for batch in batches], [2, 1, 7, 2, 1])
        self.assertEqual(read_int(response), 0)
        self.assertEqual(json.loads(response.read(read_int(response))), 13)

    def test_arrow_output_accepts_mutable_and_typed_buffers(self):
        response = io.BytesIO()
        output = worker._RealTimeArrowOutput(response)
        values = [bytearray(b"abc"), memoryview(array("i", [1, 2, 3]))]
        for value in values:
            self.assertEqual(output.write(value), memoryview(value).nbytes)
        response.seek(0)
        for value in values:
            self.assertEqual(read_int(response), worker.POLL_DATA)
            self.assertEqual(response.read(read_int(response)), memoryview(value).tobytes())
        self.assertEqual(response.read(), b"")

    def test_native_batches_pass_through_until_permission_is_denied(self):
        import pyarrow as pa

        def batch(count):
            return pa.record_batch([pa.array(range(count), type=pa.int32())], names=["id"])

        for first_sizes in ([0], [2], [3], [7], [2, 5]):
            with self.subTest(first_sizes=first_sizes):
                first = [batch(count) for count in first_sizes]
                second = batch(4)
                reader = self.Reader([(iter(first), 1), (iter([second]), 2)])
                helper = _RealTimePartitionReader(reader, InputPartition(0), 1_000_000_000)
                grants = []

                def authorize():
                    grant = 1000 if not grants else 0
                    grants.append(grant)
                    return grant

                # Fixed time makes permission denial end the response.
                with patch(
                    "pyspark.sql.streaming.real_time_source.time.monotonic", return_value=0.0
                ):
                    actual = list(helper.pollBatch(1000, authorize, True))
                expected = first + [second]
                self.assertEqual(len(actual), len(expected))
                for result, original in zip(actual, expected):
                    self.assertIs(result, original)
                self.assertEqual(reader.calls, [1.0, 1.0])
                self.assertEqual(grants, [1000, 0])
                self.assertEqual(helper.offset, 2)

    def test_native_empty_batches_preserve_response_rows_and_footer(self):
        import pyarrow as pa

        schema = StructType([StructField("id", LongType())])
        empty = pa.record_batch([pa.array([], type=pa.int64())], names=["id"])
        data = pa.record_batch([pa.array([1, 2], type=pa.int64())], names=["id"])
        for batches in [[empty], [empty, data, empty]]:
            with self.subTest(sizes=[batch.num_rows for batch in batches]):
                reader = self.Reader([(iter(batches), None)])
                helper = _RealTimePartitionReader(reader, InputPartition(17), 0)
                request, response = io.BytesIO(), io.BytesIO()
                write_long(1000, request)
                request.seek(0)
                poll_func(helper, DataSource({}), schema, 1, request, response, True)
                response.seek(0)
                self.assertEqual(read_int(response), worker.POLL_RESULT)
                arrow_data = self._read_arrow_frames(response)
                self.assertEqual(read_int(arrow_data), worker.NON_EMPTY_PYARROW_RECORD_BATCHES)
                self.assertEqual(read_int(arrow_data), SpecialLengths.START_ARROW_STREAM)
                actual = list(ArrowStreamSerializer().load_stream(arrow_data))
                self.assertEqual(
                    [batch.num_rows for batch in actual], [batch.num_rows for batch in batches]
                )
                self.assertEqual(read_int(response), 0)
                self.assertIsNone(json.loads(response.read(read_int(response))))
                self.assertEqual(response.read(), b"")

    def test_driver_default_overlay_retains_stable_slots_without_mutating_start(self):
        reader = self.Reader([])
        start = b'{"0":{"cursor":5},"1":9,"8":"inactive"}'
        for reports, expected in [
            ([{"partition": 0, "offset": 10}], {"0": 10, "1": 9, "8": "inactive"}),
            ([{"partition": 1, "offset": None}], {"0": {"cursor": 5}, "1": None, "8": "inactive"}),
            ([{"partition": 1, "offset": 9}], {"0": {"cursor": 5}, "1": 9, "8": "inactive"}),
        ]:
            with self.subTest(reports=reports):
                result = worker._merge_real_time_offsets(reader, reports, start, 2)
                self.assertEqual(json.loads(result), expected)
        self.assertEqual(worker._merge_real_time_offsets(reader, [], start, 2), start)
        self.assertEqual(json.loads(start), {"0": {"cursor": 5}, "1": 9, "8": "inactive"})
        self.assertEqual(
            json.loads(
                worker._merge_real_time_offsets(reader, [{"partition": 2, "offset": 3}], b"{}", 3)
            ),
            {"2": 3},
        )

    def test_custom_merge_and_super_helper_remain_authoritative(self):
        class Reader(self.Reader):
            def __init__(self):
                super().__init__([])
                self.reports = []

            def mergeOffsets(self, offsets):
                self.reports.append(offsets)
                return {"only": super().mergeOffsets(offsets)}

        reader = Reader()
        reports = [{"partition": 0, "offset": None}]
        start = b'{"0":5,"1":9}'
        self.assertEqual(
            json.loads(worker._merge_real_time_offsets(reader, reports, start, 2)),
            {"only": {"0": None}},
        )
        self.assertEqual(reader.reports, [reports])
        self.assertIs(reader.reports[0], reports)
        self.assertEqual(worker._merge_real_time_offsets(reader, [], start, 2), start)
        self.assertEqual(len(reader.reports), 1)
        for custom_start in [b'{"shards":{"A":5,"B":9}}', b'{"0":5,"B":9}']:
            with self.subTest(start=custom_start):
                self.assertEqual(
                    json.loads(worker._merge_real_time_offsets(reader, reports, custom_start, 2)),
                    {"only": {"0": None}},
                )
                self.assertIs(reader.reports[-1], reports)
        self.assertEqual(len(reader.reports), 3)

    def _driver_round_trip(self, data_source, commands):
        request = self._driver_request(data_source, plan=False)
        for operation, payload in commands:
            write_int(operation, request)
            if payload is not None:
                write_with_length(json.dumps(payload).encode(), request)
        write_int(worker.STOP_FUNC_ID, request)
        write_int(SpecialLengths.END_OF_STREAM, request)
        request.seek(0)
        response = io.BytesIO()
        from pyspark.core.files import SparkFiles

        old_root, old_path = SparkFiles._root_directory, sys.path[:]
        try:
            with patch.object(worker, "_WORKER_ROLE", "driver"):
                worker.main(request, response)
        finally:
            SparkFiles._root_directory = old_root
            sys.path[:] = old_path
        response.seek(0)
        self.assertEqual([read_int(response), read_int(response)], [0, 0])
        return response

    def test_driver_plan_snapshot_survives_connector_mutation_merge_latest_and_commit(self):
        class Reader(DataSourceStreamReader, SupportsRealTimeMode):
            def read(self, partition):
                raise AssertionError("The driver must not read")

            def planInputPartitions(self, start):
                partitions = [
                    InputPartition(json.loads(json.dumps(start[key]))) for key in sorted(start)
                ]
                start["0"]["cursor"] = -1
                self.result = start
                return partitions

            def poll(self, timeout):
                raise AssertionError("The driver must not poll")

            def mergeOffsets(self, reports):
                self.result = {"native": {"position": reports[0]["offset"]}}
                return self.result

            def commit(self, end):
                self.result.clear()

        class Source(DataSource):
            def streamReader(self, schema):
                return Reader()

        start = {"0": {"cursor": 5}, "1": 9}
        second = {"0": {"cursor": 20}}
        for _ in range(2):
            response = self._driver_round_trip(
                Source({}),
                [
                    (worker.PLAN_REAL_TIME_PARTITIONS_FUNC_ID, start),
                    (worker.LATEST_OFFSET_FUNC_ID, None),
                    (worker.MERGE_OFFSETS_FUNC_ID, [{"partition": 0, "offset": 10}]),
                    (worker.COMMIT_FUNC_ID, {"old": "interval"}),
                    (worker.LATEST_OFFSET_FUNC_ID, None),
                    (worker.MERGE_OFFSETS_FUNC_ID, []),
                    (worker.PLAN_REAL_TIME_PARTITIONS_FUNC_ID, second),
                    (worker.MERGE_OFFSETS_FUNC_ID, []),
                ],
            )
            self.assertEqual(read_int(response), 2)
            self.assertEqual(pickleSer._read_with_length(response).value, {"cursor": 5})
            self.assertEqual(pickleSer._read_with_length(response).value, 9)

            def read_json():
                return json.loads(response.read(read_int(response)))

            self.assertEqual(read_json(), start)
            self.assertEqual(read_json(), {"native": {"position": 10}})
            self.assertEqual(read_int(response), 0)
            self.assertEqual(read_json(), {"native": {"position": 10}})
            self.assertEqual(read_json(), start)
            self.assertEqual(read_int(response), 1)
            self.assertEqual(pickleSer._read_with_length(response).value, {"cursor": 20})
            self.assertEqual(read_json(), second)
            self.assertEqual(read_int(response), 0)
            self.assertEqual(read_int(response), SpecialLengths.END_OF_STREAM)

    def test_source_native_custom_merge_controls_reorder_new_and_retired_shards(self):
        class Reader(self.Reader):
            def planInputPartitions(self, start):
                self.start = json.loads(json.dumps(start))
                self.order = start["order"]
                return [InputPartition(start["shards"][key]) for key in self.order]

            def mergeOffsets(self, reports):
                self.calls.append(reports)
                result = json.loads(json.dumps(self.start))
                for report in reports:
                    result["shards"][self.order[report["partition"]]] = report["offset"]
                return result

        reader = Reader([])
        initial = {"version": 2, "order": ["B", "A"], "shards": {"A": 5, "B": 9}}
        reader.planInputPartitions(initial)
        reports = [{"partition": 1, "offset": 10}]
        merged = json.loads(
            worker._merge_real_time_offsets(reader, reports, json.dumps(initial).encode(), 2)
        )
        self.assertEqual(merged["shards"], {"A": 10, "B": 9})
        self.assertEqual(reader.calls, [reports])
        next_start = {"version": 2, "order": ["A", "C", "B"], "shards": {"A": 10, "B": 9, "C": 0}}
        reader.planInputPartitions(next_start)
        next_reports = [{"partition": 1, "offset": None}]
        result = json.loads(
            worker._merge_real_time_offsets(
                reader, next_reports, json.dumps(next_start).encode(), 3
            )
        )
        self.assertEqual(result["shards"], {"A": 10, "B": 9, "C": None})
        # Retirement is connector policy; an override may intentionally omit a prior shard.
        result["order"] = ["C", "A"]
        del result["shards"]["B"]
        reader.planInputPartitions(result)
        self.assertEqual(reader.order, ["C", "A"])
        self.assertNotIn("B", reader.start["shards"])

    def test_driver_default_repeated_merges_use_the_original_plan_snapshot(self):
        class Reader(DataSourceStreamReader, SupportsRealTimeMode):
            def read(self, partition):
                raise AssertionError("The driver must not read")

            def planInputPartitions(self, start):
                return [InputPartition(start.get(str(index))) for index in range(2)]

            def poll(self, timeout):
                raise AssertionError("The driver must not poll")

        class Source(DataSource):
            def streamReader(self, schema):
                return Reader()

        start = {"0": 5, "1": 9}
        response = self._driver_round_trip(
            Source({}),
            [
                (worker.PLAN_REAL_TIME_PARTITIONS_FUNC_ID, start),
                (worker.MERGE_OFFSETS_FUNC_ID, [{"partition": 0, "offset": 10}]),
                (worker.MERGE_OFFSETS_FUNC_ID, [{"partition": 1, "offset": None}]),
                (worker.LATEST_OFFSET_FUNC_ID, None),
                (worker.MERGE_OFFSETS_FUNC_ID, []),
            ],
        )
        self.assertEqual(read_int(response), 2)
        self.assertEqual(pickleSer._read_with_length(response).value, 5)
        self.assertEqual(pickleSer._read_with_length(response).value, 9)
        for expected in [{"0": 10, "1": 9}, {"0": 5, "1": None}, {"0": 5, "1": None}, start]:
            self.assertEqual(json.loads(response.read(read_int(response))), expected)
        self.assertEqual(read_int(response), 0)
        self.assertEqual(read_int(response), SpecialLengths.END_OF_STREAM)

    def test_default_opaque_bootstrap_with_no_reports_or_full_coverage(self):
        reader = self.Reader([])
        start = b'{"shards":{"A":5},"version":2}'
        self.assertEqual(worker._merge_real_time_offsets(reader, [], start, 1), start)
        self.assertEqual(
            json.loads(
                worker._merge_real_time_offsets(reader, [{"partition": 0, "offset": 10}], start, 1)
            ),
            {"0": 10},
        )

    def test_default_partial_reports_require_custom_merge_for_custom_start(self):
        reader = self.Reader([])
        reports = [{"partition": 0, "offset": 10}]
        for start in [
            b'{"shards":{"A":5,"B":9},"version":2}',
            b'{"0":5,"B":9}',
            b'{"01":5}',
            b'{"-1":5}',
            b'{"1.0":5}',
        ]:
            with self.subTest(start=start):
                with self.assertRaisesRegex(worker.PySparkException, r"Implement mergeOffsets\(\)"):
                    worker._merge_real_time_offsets(reader, reports, start, 2)
                self.assertEqual(worker._merge_real_time_offsets(reader, [], start, 2), start)
                self.assertEqual(
                    json.loads(
                        worker._merge_real_time_offsets(
                            reader, reports + [{"partition": 1, "offset": None}], start, 2
                        )
                    ),
                    {"0": 10, "1": None},
                )

    def test_driver_reports_custom_start_partial_merge_error_before_success(self):
        from pyspark.core.files import SparkFiles

        class Reader(DataSourceStreamReader, SupportsRealTimeMode):
            def read(self, partition):
                raise AssertionError("The driver must not read")

            def planInputPartitions(self, start):
                return [InputPartition(5), InputPartition(9)]

            def poll(self, timeout):
                raise AssertionError("The driver must not poll")

        class Source(DataSource):
            def streamReader(self, schema):
                return Reader()

        request = self._driver_request(Source({}), plan=False)
        write_int(worker.PLAN_REAL_TIME_PARTITIONS_FUNC_ID, request)
        write_with_length(b'{"shards":{"A":5,"B":9}}', request)
        write_int(worker.MERGE_OFFSETS_FUNC_ID, request)
        write_with_length(b'[{"partition":0,"offset":10}]', request)
        request.seek(0)
        response = io.BytesIO()
        old_root, old_path = SparkFiles._root_directory, sys.path[:]
        try:
            with patch.object(worker, "_WORKER_ROLE", "driver"):
                with self.assertRaises(SystemExit):
                    worker.main(request, response)
        finally:
            SparkFiles._root_directory = old_root
            sys.path[:] = old_path
        response.seek(0)
        self.assertEqual([read_int(response), read_int(response), read_int(response)], [0, 0, 2])
        self.assertEqual(pickleSer._read_with_length(response).value, 5)
        self.assertEqual(pickleSer._read_with_length(response).value, 9)
        self.assertEqual(read_int(response), SpecialLengths.PYTHON_EXCEPTION_THROWN)
        message = response.read(read_int(response)).decode()
        self.assertIn("Implement mergeOffsets()", message)
        self.assertEqual(response.read(), b"")

    def test_inherited_default_callback_runs_once_for_real_reports_and_never_for_empty(self):
        reader = self.Reader([])
        reports = [{"partition": 0, "offset": 10}]
        calls = []
        previous_profile = sys.getprofile()

        def profile(frame, event, arg):
            if event == "call" and frame.f_code is SupportsRealTimeMode.mergeOffsets.__code__:
                calls.append(frame.f_locals["offsets"])

        # Observe the real inherited method without replacing its dispatch or implementation.
        try:
            sys.setprofile(profile)
            result = worker._merge_real_time_offsets(reader, reports, b'{"0":5,"1":9}', 2)
            unchanged = worker._merge_real_time_offsets(reader, [], b'{"0":5,"1":9}', 2)
        finally:
            sys.setprofile(previous_profile)
        self.assertEqual(json.loads(result), {"0": 10, "1": 9})
        self.assertEqual(json.loads(unchanged), {"0": 5, "1": 9})
        self.assertEqual(calls, [reports])
        self.assertIs(calls[0], reports)

    def test_initial_latest_snapshot_does_not_alias_connector_owned_offset(self):
        class Reader(DataSourceStreamReader, SupportsRealTimeMode):
            def read(self, partition):
                raise AssertionError("The driver must not read")

            def initialOffset(self):
                self.initial = {"0": {"cursor": 5}}
                return self.initial

            def planInputPartitions(self, start):
                return []

            def poll(self, timeout):
                raise AssertionError("The driver must not poll")

            def commit(self, end):
                self.initial["0"]["cursor"] = -1

        class Source(DataSource):
            def streamReader(self, schema):
                return Reader()

        response = self._driver_round_trip(
            Source({}),
            [
                (worker.INITIAL_OFFSET_FUNC_ID, None),
                (worker.COMMIT_FUNC_ID, {"previous": True}),
                (worker.LATEST_OFFSET_FUNC_ID, None),
            ],
        )
        self.assertEqual(json.loads(response.read(read_int(response))), {"0": {"cursor": 5}})
        self.assertEqual(read_int(response), 0)
        self.assertEqual(json.loads(response.read(read_int(response))), {"0": {"cursor": 5}})
        self.assertEqual(read_int(response), 0)
        self.assertEqual(read_int(response), SpecialLengths.END_OF_STREAM)

    def _driver_request(self, data_source, plan=True):
        request = io.BytesIO()
        write_with_length(f"{sys.version_info.major}.{sys.version_info.minor}".encode(), request)
        write_with_length(b"", request)
        write_int(0, request)
        pickleSer._write_with_length(data_source, request)
        write_with_length(StructType([StructField("id", LongType())]).json().encode(), request)
        write_int(1, request)
        write_int(worker.PREPARE_FOR_REAL_TIME_MODE_FUNC_ID, request)
        if plan:
            write_int(worker.PLAN_REAL_TIME_PARTITIONS_FUNC_ID, request)
            write_with_length(b'{"A":17,"B":29}', request)
        return request

    def test_driver_transports_partition_embedded_starts_and_merges_opaque_offsets(self):
        class Reader(DataSourceStreamReader, SupportsRealTimeMode):
            def read(self, partition):
                raise AssertionError("The driver must not read records")

            def planInputPartitions(self, start):
                return [InputPartition({"id": key, "position": start[key]}) for key in ("B", "A")]

            def poll(self, timeout):
                raise AssertionError("The driver must not poll")

            def mergeOffsets(self, reports):
                return {r["offset"]["id"]: r["offset"]["position"] for r in reports}

        class Source(DataSource):
            def streamReader(self, schema):
                return Reader()

        request = self._driver_request(Source({}))
        write_int(worker.MERGE_OFFSETS_FUNC_ID, request)
        reports = [
            {"partition": 0, "offset": {"id": "B", "position": None}},
            {"partition": 1, "offset": {"id": "A", "position": 17}},
        ]
        write_with_length(json.dumps(reports).encode(), request)
        write_int(worker.STOP_FUNC_ID, request)
        write_int(SpecialLengths.END_OF_STREAM, request)
        request.seek(0)
        response = io.BytesIO()
        # The worker startup changes SparkFiles state; preserve the test process's state.
        from pyspark.core.files import SparkFiles

        old_root, old_path = SparkFiles._root_directory, sys.path[:]
        try:
            with patch.object(worker, "_WORKER_ROLE", "driver"):
                worker.main(request, response)
        finally:
            SparkFiles._root_directory = old_root
            sys.path[:] = old_path
        response.seek(0)
        self.assertEqual([read_int(response), read_int(response), read_int(response)], [0, 0, 2])
        for key, position in [("B", 29), ("A", 17)]:
            self.assertEqual(
                pickleSer._read_with_length(response).value, {"id": key, "position": position}
            )
        self.assertEqual(json.loads(response.read(read_int(response))), {"B": None, "A": 17})
        self.assertEqual(read_int(response), 0)
        self.assertEqual(read_int(response), SpecialLengths.END_OF_STREAM)

    def test_driver_rejects_unapproved_planning_pairs_before_partition_transport(self):
        class Reader(DataSourceStreamReader, SupportsRealTimeMode):
            def read(self, partition):
                raise AssertionError("The driver must not read records")

            def planInputPartitions(self, start):
                return [(InputPartition(17), 17)]

            def poll(self, timeout):
                raise AssertionError("The driver must not poll")

        class Source(DataSource):
            def streamReader(self, schema):
                return Reader()

        request = self._driver_request(Source({}))
        request.seek(0)
        response = io.BytesIO()
        from pyspark.core.files import SparkFiles

        old_root, old_path = SparkFiles._root_directory, sys.path[:]
        try:
            with patch.object(worker, "_WORKER_ROLE", "driver"):
                with self.assertRaises(SystemExit):
                    worker.main(request, response)
        finally:
            SparkFiles._root_directory = old_root
            sys.path[:] = old_path
        response.seek(0)
        self.assertEqual(read_int(response), 0)
        self.assertEqual(read_int(response), 0)
        self.assertEqual(read_int(response), SpecialLengths.PYTHON_EXCEPTION_THROWN)
        message = response.read(read_int(response)).decode()
        self.assertIn("DATA_SOURCE_TYPE_MISMATCH", message)
        self.assertIn("an InputPartition", message)

    def test_invalid_global_initial_and_merged_offsets_fail_before_success(self):
        from pyspark.core.files import SparkFiles

        for action in ("initial", "merge"):
            for invalid in (None, [], {"position": float("nan")}):
                with self.subTest(action=action, invalid=invalid):

                    class Reader(DataSourceStreamReader, SupportsRealTimeMode):
                        def read(self, partition):
                            raise AssertionError("The driver must not read records")

                        def initialOffset(self):
                            return invalid

                        def planInputPartitions(self, start):
                            return []

                        def poll(self, timeout):
                            raise AssertionError("The driver must not poll")

                        def mergeOffsets(self, offsets):
                            return invalid

                    class Source(DataSource):
                        def streamReader(self, schema):
                            return Reader()

                    request = self._driver_request(Source({}), plan=action == "merge")
                    if action == "initial":
                        write_int(worker.INITIAL_OFFSET_FUNC_ID, request)
                    else:
                        write_int(worker.MERGE_OFFSETS_FUNC_ID, request)
                        write_with_length(b'[{"partition":0,"offset":null}]', request)
                    request.seek(0)
                    response = io.BytesIO()
                    old_root, old_path = SparkFiles._root_directory, sys.path[:]
                    try:
                        with patch.object(worker, "_WORKER_ROLE", "driver"):
                            with self.assertRaises(SystemExit):
                                worker.main(request, response)
                    finally:
                        SparkFiles._root_directory = old_root
                        sys.path[:] = old_path
                    response.seek(0)
                    self.assertEqual(read_int(response), 0)
                    self.assertEqual(read_int(response), 0)
                    if action == "merge":
                        self.assertEqual(read_int(response), 0)
                    self.assertEqual(read_int(response), SpecialLengths.PYTHON_EXCEPTION_THROWN)
                    message = response.read(read_int(response)).decode()
                    self.assertIn(
                        "JSON" if isinstance(invalid, dict) else "DATA_SOURCE_TYPE_MISMATCH",
                        message,
                    )


# --- review-8 P1-1: RTM phase-boundary injection matrix ------------------------------------------
# These helpers drive the REAL executor main() with a fake perf clock that advances at exactly ONE
# protocol operation per scenario, so every injected millisecond must land in precisely the intended
# phase timer (or in none). They are defined at MODULE level on purpose: pickleSer serializes a
# top-level class in this importable module BY REFERENCE, so the in-process unpickled reader shares
# this module's injection state. A reader nested in a test method would be pickled by value and get
# a fresh, unshared copy of that state, so no injection would ever be observed.
_PBM_MS = 1_000_000
_pbm_fake_ns = [0]
_pbm_scenario = [None]
_pbm_injections = [0]


def _pbm_adv(kind, ms):
    # Advance the fake perf clock only when this call site matches the active scenario.
    if _pbm_scenario[0] == kind:
        _pbm_fake_ns[0] += ms * _PBM_MS
        _pbm_injections[0] += 1


def _pbm_stack_names():
    frame, names = sys._getframe(2), []
    while frame is not None:
        names.append(frame.f_code.co_qualname)
        frame = frame.f_back
    return names


class _PhaseBoundaryReader(DataSourceStreamReader, SupportsRealTimeMode):
    def __init__(self, fixture, rows=2):
        self.fixture = fixture
        self.rows = rows

    def initialOffset(self):
        return {"0": 0}

    def read(self, partition):
        raise AssertionError("real-time reader must not use the batch read path")

    def planInputPartitions(self, start):
        return [InputPartition(0)]

    def poll(self, timeout):
        _pbm_adv("poll", 10)
        self.n = getattr(self, "n", 0) + 1
        fixture = self.fixture
        if fixture == "empty":
            return iter([]), self.n
        if fixture == "native":
            import pyarrow as pa

            def native_batch():
                _pbm_adv("next", 1)
                yield pa.record_batch([pa.array([1, 2], type=pa.int64())], names=["id"])

            return native_batch(), self.n

        row_count = self.rows

        def tuple_rows():
            for i in range(row_count):
                _pbm_adv("next", 1)
                yield () if fixture == "zerocol" else (i,)

        return tuple_rows(), self.n


class _PhaseBoundarySource(DataSource):
    def __init__(self, options, fixture="tuples", rows=2):
        super().__init__(options)
        self._fixture = fixture
        self._rows = rows

    def streamReader(self, schema):
        return _PhaseBoundaryReader(self._fixture, self._rows)


class RtmPhaseBoundaryMatrixTests(unittest.TestCase):
    """Operation-isolated fake-clock proof of the four RTM phase-timer boundaries (review-8 P1-1).

    For each (fixture, scenario) the fake perf clock advances only at the named protocol operation,
    so a nonzero phase timer proves that operation is attributed to that phase. This is the
    real-main injection matrix the reviewer asked for; a slow-poll wall-clock test is NOT a
    substitute.

    Boundaries proven: poll()/next() -> source-read; the grant read alone -> permission (the request
    write and request flush of the handshake land in NO phase timer, excluded by placement); tuple
    conversion -> arrow-prep; serializer writes and per-batch flush -> arrow-output. Known limit
    pinned here: a zero-column fixture's empty-row batches are built outside the timed converter, so
    `convert` contributes nothing to arrow-prep (P2-3).
    """

    _RESPONSES = 3
    _RTM_PHASES = {
        "source": "pythonRtmSourceReadTime",
        "permission": "pythonRtmPollPermissionWaitTime",
        "arrowPrep": "pythonRtmArrowPreparationTime",
        "arrowOutput": "pythonDataWriteTime",
    }
    # Per (fixture, scenario): the set of RTM phase timers that must be nonzero. Every other RTM
    # phase must be exactly zero. `pollfunc`/`report`/`finalflush`/`reqwrite`/`reqflush` land in no
    # RTM phase (they may still raise overall processing time, asserted separately below).
    _EXPECTED = {
        "tuples": {
            "none": set(),
            "poll": {"source"},
            "next": {"source"},
            "reqwrite": set(),
            "reqflush": set(),
            "grantread": {"permission"},
            "convert": {"arrowPrep"},
            "outwrite": {"arrowOutput"},
            "outflush": {"arrowOutput"},
            "pollfunc": set(),
            "report": set(),
            "finalflush": set(),
        },
        "native": {
            "none": set(),
            "poll": {"source"},
            "next": {"source"},
            "reqwrite": set(),
            "reqflush": set(),
            "grantread": set(),
            "convert": set(),
            "outwrite": {"arrowOutput"},
            "outflush": {"arrowOutput"},
            "pollfunc": set(),
            "report": set(),
            "finalflush": set(),
        },
        "zerocol": {
            "none": set(),
            "poll": {"source"},
            "next": {"source"},
            "reqwrite": set(),
            "reqflush": set(),
            "grantread": {"permission"},
            "convert": set(),
            "outwrite": {"arrowOutput"},
            "outflush": {"arrowOutput"},
            "pollfunc": set(),
            "report": set(),
            "finalflush": set(),
        },
        "empty": {
            "none": set(),
            "poll": {"source"},
            "next": set(),
            "reqwrite": set(),
            "reqflush": set(),
            "grantread": set(),
            "convert": set(),
            "outwrite": set(),
            "outflush": set(),
            "pollfunc": set(),
            "report": set(),
            "finalflush": set(),
        },
    }

    class _MatrixOut:
        # Attribute each socket write/flush to a protocol operation by call-stack inspection.
        def __init__(self):
            self.buf = bytearray()

        def write(self, data):
            names = _pbm_stack_names()
            if any(n.endswith("authorize_next_poll") for n in names):
                _pbm_adv("reqwrite", 10)
            elif any(n.endswith("report_metrics") for n in names):
                _pbm_adv("report", 10)
            elif "ArrowStreamSerializer.dump_stream" in names:
                _pbm_adv("outwrite", 1)
            elif "poll_func" in names:
                _pbm_adv("pollfunc", 10)
            self.buf += bytes(data)
            return len(data)

        def flush(self):
            names = _pbm_stack_names()
            if any(n.endswith("authorize_next_poll") for n in names):
                _pbm_adv("reqflush", 10)
            elif "ArrowStreamSerializer.dump_stream" in names:
                _pbm_adv("outflush", 10)
            elif names and names[0] == "main":
                _pbm_adv("finalflush", 10)

    class _MatrixIn:
        def __init__(self, data):
            self.stream = io.BytesIO(data)

        def read(self, n=-1):
            if any(x.endswith("authorize_next_poll") for x in _pbm_stack_names()):
                _pbm_adv("grantread", 10)
            return self.stream.read(n)

    def _run(self, fixture, scenario, detailed_timing=True):
        from pyspark.core.files import SparkFiles
        from pyspark.sql.worker import plan_data_source_read as pdsr
        from pyspark.taskcontext import TaskContext
        from pyspark.worker_metrics import WorkerMetrics

        _pbm_scenario[0] = scenario
        _pbm_fake_ns[0] = 0
        _pbm_injections[0] = 0
        # Reset the once-per-process lazy warm flag so each cell exercises the same warm behavior
        # (the warm runs on the first timed tuple conversion, untimed; it never adds to a phase).
        pdsr._tuple_conversion_warmed = False
        WorkerMetrics().reset()
        grants = fixture in ("tuples", "zerocol")
        if fixture == "zerocol":
            schema = StructType([])
        else:
            schema = StructType([StructField("id", LongType())])

        request = io.BytesIO()
        version = f"{sys.version_info.major}.{sys.version_info.minor}"
        write_with_length(version.encode(), request)
        context = dict(
            stageId=0,
            partitionId=0,
            attemptNumber=0,
            taskAttemptId=0,
            cpus=1,
            resources={},
            localProperties={},
        )
        write_with_length(json.dumps(context).encode(), request)
        write_with_length(b"", request)
        write_int(0, request)
        request.write(b"\x00")
        write_int(0, request)
        pickleSer._write_with_length(_PhaseBoundarySource({}, fixture), request)
        write_with_length(schema.json().encode(), request)
        write_int(1, request)  # cap 1: one Arrow batch per record
        write_long(10_000_000_000 if grants else 0, request)
        write_int(1 if detailed_timing else 0, request)  # F flag int, after batch delay
        write_int(worker.INITIALIZE_REAL_TIME_PARTITION_FUNC_ID, request)
        pickleSer._write_with_length(InputPartition(0), request)
        for _ in range(self._RESPONSES):
            write_int(worker.POLL_FUNC_ID, request)
            write_long(1000, request)
            if grants:
                write_long(1000, request)  # admit a second connector poll in the same response
                write_long(0, request)  # then deny
        write_int(worker.STOP_FUNC_ID, request)
        write_int(SpecialLengths.END_OF_STREAM, request)

        original_converter = pdsr.LocalDataToArrowConversion._create_converter

        def timed_converter(data_type, *args, **kwargs):
            converter = original_converter(data_type, *args, **kwargs)

            def wrapped(value):
                _pbm_adv("convert", 1)
                return converter(value) if converter is not None else value

            return wrapped

        # Count every production perf_counter_ns call (while still returning the fake clock), so a
        # disabled run can assert it makes no per-row/phase clock reads beyond the baseline.
        clock_calls = [0]

        def fake_perf():
            clock_calls[0] += 1
            return _pbm_fake_ns[0]

        old_root, old_path, old_context = (
            SparkFiles._root_directory,
            sys.path[:],
            TaskContext.get(),
        )
        try:
            with (
                patch.object(worker, "_WORKER_ROLE", "executor"),
                patch("time.perf_counter_ns", fake_perf),
                patch("time.time_ns", lambda: 1_700_000_000_000_000_000),
                patch.object(
                    pdsr.LocalDataToArrowConversion,
                    "_create_converter",
                    staticmethod(timed_converter),
                ),
            ):
                worker.main(self._MatrixIn(request.getvalue()), self._MatrixOut())
        finally:
            SparkFiles._root_directory = old_root
            sys.path[:] = old_path
            TaskContext._setTaskContext(old_context)

        reported = WorkerMetrics().to_dict()
        nonzero = {short for short, key in self._RTM_PHASES.items() if reported.get(key, 0) > 0}
        processing = reported.get("pythonExecutionDurationMs", 0)
        self._last_reported = reported
        self._last_clock_calls = clock_calls[0]
        return nonzero, processing, _pbm_injections[0]

    # Cells where the scenario's operation legitimately does NOT occur for that fixture, so zero
    # injections is expected (N4 explicit exemptions). Everywhere else the operation MUST fire at
    # least once -- otherwise a phase-set assertion could pass vacuously because the op never ran.
    # "none" never matches any scenario. native/empty request no grants (no second poll) and empty
    # yields no rows/batches; native and empty/zerocol never run the timed tuple converter.
    _INJECTION_EXEMPT = {
        "tuples": {"none"},
        "native": {"none", "reqwrite", "reqflush", "grantread", "convert"},
        "zerocol": {"none", "convert"},
        "empty": {
            "none",
            "next",
            "reqwrite",
            "reqflush",
            "grantread",
            "convert",
            "outwrite",
            "outflush",
        },
    }

    def test_phase_boundary_injection_matrix(self):
        for fixture, scenarios in self._EXPECTED.items():
            exempt = self._INJECTION_EXEMPT[fixture]
            for scenario, expected in scenarios.items():
                with self.subTest(fixture=fixture, scenario=scenario):
                    nonzero, _, injections = self._run(fixture, scenario)
                    self.assertEqual(
                        nonzero,
                        expected,
                        f"{fixture}/{scenario}: nonzero RTM phases {nonzero} != {expected}",
                    )
                    # N4: the operation must actually have fired (not vacuously absent), except
                    # where this fixture legitimately never performs it.
                    if scenario in exempt:
                        self.assertEqual(
                            injections,
                            0,
                            f"{fixture}/{scenario}: expected the op absent but it fired",
                        )
                    else:
                        self.assertGreater(
                            injections,
                            0,
                            f"{fixture}/{scenario}: operation never fired (vacuous cell)",
                        )

    def test_permission_handshake_write_and_flush_excluded_but_time_spent(self):
        # The request write and request flush of the poll-permission handshake must land in NO phase
        # timer (excluded by placement), even though real work happens there -- overall processing
        # time still rises. Only the grant read lands in permission.
        for scenario in ("reqwrite", "reqflush"):
            with self.subTest(scenario=scenario):
                nonzero, processing, injections = self._run("tuples", scenario)
                self.assertEqual(nonzero, set(), f"{scenario} must touch no RTM phase timer")
                self.assertGreater(injections, 0, f"{scenario} op must have fired")
                self.assertGreater(
                    processing, 0, f"{scenario} time must still raise overall processing"
                )
        grant_nonzero, _, _ = self._run("tuples", "grantread")
        self.assertEqual(grant_nonzero, {"permission"}, "grant read alone -> permission")

    # The four phase keys as they appear in the worker report (pythonDataWriteTime backs
    # pythonRtmArrowOutputTime at the JVM seam).
    _PHASE_REPORT_KEYS = (
        "pythonRtmSourceReadTime",
        "pythonRtmArrowPreparationTime",
        "pythonRtmPollPermissionWaitTime",
        "pythonDataWriteTime",
    )

    def test_disabled_flag_collects_no_phase_metrics_and_fewer_clock_reads(self):
        # F default-off: with the flag int 0, the worker collects NONE of the four phase metrics --
        # no key appears in any report slot -- while the broad processing timer is still reported
        # and the executor still runs. The enabled run is the negative control (four keys present).
        # It also makes fewer perf_counter_ns calls (no per-phase clock reads).
        for fixture in ("tuples", "native", "zerocol", "empty"):
            with self.subTest(fixture=fixture):
                self._run(fixture, "none", detailed_timing=False)
                off_reported, off_clocks = self._last_reported, self._last_clock_calls
                self._run(fixture, "none", detailed_timing=True)
                on_reported, on_clocks = self._last_reported, self._last_clock_calls
                for key in self._PHASE_REPORT_KEYS:
                    self.assertNotIn(key, off_reported, f"{fixture}: disabled must omit {key}")
                    self.assertIn(key, on_reported, f"{fixture}: enabled must report {key}")
                # Broad processing timer is unaffected by the flag.
                self.assertIn("pythonExecutionDurationMs", off_reported)
                self.assertIn("pythonExecutionDurationMs", on_reported)
                # Disabled never reads the clock more than enabled; for the tuple path it reads
                # strictly fewer (the per-poll/next/conversion/grant phase reads are gone).
                self.assertLessEqual(off_clocks, on_clocks)
                if fixture == "tuples":
                    self.assertLess(
                        off_clocks, on_clocks, "disabled tuple path must skip phase clock reads"
                    )

    def test_flag_value_does_not_leak_across_main_runs_in_one_process(self):
        # S6: driving main() repeatedly in one process with on, off, on must give each run exactly
        # the keys its own flag dictates -- an enabled run never leaves phase keys for a later off
        # run, and a disabled run never suppresses a later enabled run.
        for detailed_timing in (True, False, True):
            self._run("tuples", "none", detailed_timing=detailed_timing)
            reported = self._last_reported
            for key in self._PHASE_REPORT_KEYS:
                if detailed_timing:
                    self.assertIn(key, reported, f"enabled run missing {key}")
                else:
                    self.assertNotIn(key, reported, f"disabled run leaked {key}")

    def _build_exec_request(self, rows, responses, grants, detailed):
        # One executor request for a tuple source yielding `rows` rows per poll, `responses` polls,
        # and `grants` admitted extra polls per response; detailed timing on/off via the wire int.
        request = io.BytesIO()
        version = f"{sys.version_info.major}.{sys.version_info.minor}"
        write_with_length(version.encode(), request)
        context = dict(
            stageId=0,
            partitionId=0,
            attemptNumber=0,
            taskAttemptId=0,
            cpus=1,
            resources={},
            localProperties={},
        )
        write_with_length(json.dumps(context).encode(), request)
        write_with_length(b"", request)
        write_int(0, request)
        request.write(b"\x00")
        write_int(0, request)
        pickleSer._write_with_length(_PhaseBoundarySource({}, "tuples", rows), request)
        write_with_length(StructType([StructField("id", LongType())]).json().encode(), request)
        write_int(max(rows, 1), request)  # cap: one Arrow batch per poll
        write_long(10_000_000_000 if grants else 0, request)
        write_int(1 if detailed else 0, request)  # F flag int, after batch delay
        write_int(worker.INITIALIZE_REAL_TIME_PARTITION_FUNC_ID, request)
        pickleSer._write_with_length(InputPartition(0), request)
        for _ in range(responses):
            write_int(worker.POLL_FUNC_ID, request)
            write_long(1000, request)
            for _ in range(grants):
                write_long(1000, request)  # admit another connector poll
            if grants:
                write_long(0, request)  # then deny
        write_int(worker.STOP_FUNC_ID, request)
        write_int(SpecialLengths.END_OF_STREAM, request)
        return request.getvalue()

    def _off_run(self, rows, responses, grants):
        # Drive the REAL executor main() with detailed timing OFF, counting every production
        # perf_counter_ns call. Returns (clock_count, phase_keys_in_last_report, warmed_flag).
        from pyspark.core.files import SparkFiles
        from pyspark.sql.worker import plan_data_source_read as pdsr
        from pyspark.taskcontext import TaskContext
        from pyspark.worker_metrics import WorkerMetrics

        _pbm_scenario[0] = None
        pdsr._tuple_conversion_warmed = False
        WorkerMetrics().reset()
        payload = self._build_exec_request(rows, responses, grants, detailed=False)
        clock_calls = [0]

        def fake_perf():
            clock_calls[0] += 1
            return 0

        old_root, old_path, old_context = (
            SparkFiles._root_directory,
            sys.path[:],
            TaskContext.get(),
        )
        try:
            with (
                patch.object(worker, "_WORKER_ROLE", "executor"),
                patch("time.perf_counter_ns", fake_perf),
                patch("time.time_ns", lambda: 1_700_000_000_000_000_000),
            ):
                worker.main(io.BytesIO(payload), io.BytesIO())
        finally:
            SparkFiles._root_directory = old_root
            sys.path[:] = old_path
            TaskContext._setTaskContext(old_context)
        reported = WorkerMetrics().to_dict()
        phase_keys = {k for k in self._PHASE_REPORT_KEYS if k in reported}
        return clock_calls[0], phase_keys, pdsr._tuple_conversion_warmed

    def _drive_main_once_no_reset(self, detailed):
        # Drive main() once WITHOUT resetting the metrics singleton or the warm flag first, so
        # main()'s own executor-start reset is the only thing isolating runs (what FM3 removes).
        from pyspark.core.files import SparkFiles
        from pyspark.taskcontext import TaskContext
        from pyspark.worker_metrics import WorkerMetrics

        _pbm_scenario[0] = None
        payload = self._build_exec_request(rows=2, responses=1, grants=0, detailed=detailed)
        old_root, old_path, old_context = (
            SparkFiles._root_directory,
            sys.path[:],
            TaskContext.get(),
        )
        try:
            with (
                patch.object(worker, "_WORKER_ROLE", "executor"),
                patch("time.time_ns", lambda: 1_700_000_000_000_000_000),
            ):
                worker.main(io.BytesIO(payload), io.BytesIO())
        finally:
            SparkFiles._root_directory = old_root
            sys.path[:] = old_path
            TaskContext._setTaskContext(old_context)
        reported = WorkerMetrics().to_dict()
        return {k for k in self._PHASE_REPORT_KEYS if k in reported}

    def test_disabled_clock_count_invariant_across_rows_and_grants(self):
        # R-F1 / FM1 / FM5 (= validator M6 permission-wait clocks off): with detailed timing OFF the
        # per-response perf_counter_ns count must NOT grow with rows, extra polls or grants. Only
        # the broad pythonExecutionDurationMs timer reads the clock (twice/response). A surviving
        # per-record source clock (FM1) or a timed grant read (FM5) scales the count, so we require
        # exact invariance -- not merely off <= on.
        base, _, _ = self._off_run(rows=1, responses=1, grants=0)
        more_rows, _, _ = self._off_run(rows=50, responses=1, grants=0)
        more_grants, _, _ = self._off_run(rows=1, responses=1, grants=3)
        self.assertEqual(
            more_rows, base, "disabled per-record source clock detected (rows changed)"
        )
        self.assertEqual(more_grants, base, "disabled grant clock detected (grants changed count)")
        self.assertEqual(base, 2, "off response should read the clock only for the broad timer")

    def test_disabled_tuple_run_never_warms_up(self):
        # R-F1 / FM4: the tuple warm-up must NOT run when detailed timing is off.
        _, _, warmed = self._off_run(rows=2, responses=1, grants=0)
        self.assertFalse(warmed, "warm-up ran on the disabled path")

    def test_flag_does_not_leak_across_main_runs_without_harness_reset(self):
        # R-F1 / FM3: drive main() on, off, on in ONE process WITHOUT the harness resetting the
        # metrics singleton or warm flag between runs, so main()'s OWN executor-start reset is what
        # must isolate runs. Remove that reset (FM3) and the on run's phase keys persist into the
        # off run's report -- this catches it; the earlier reuse test (which resets) cannot.
        phase = set(self._PHASE_REPORT_KEYS)
        on1 = self._drive_main_once_no_reset(detailed=True)
        off = self._drive_main_once_no_reset(detailed=False)
        on2 = self._drive_main_once_no_reset(detailed=True)
        self.assertTrue(phase.issubset(on1), "first enabled run missing phase keys")
        self.assertEqual(off & phase, set(), "off run leaked phase keys (main() reset removed?)")
        self.assertTrue(phase.issubset(on2), "second enabled run missing phase keys")


if __name__ == "__main__":
    unittest.main()
