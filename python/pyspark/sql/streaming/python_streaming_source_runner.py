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

import dataclasses
import io
import json
import os
import sys
import time
from itertools import chain, groupby
from typing import IO, TYPE_CHECKING, Iterator, Optional, Sequence, Tuple, Union

import pyarrow as pa

from pyspark.accumulators import _accumulatorRegistry
from pyspark.errors import (
    IllegalArgumentException,
    PySparkAssertionError,
    PySparkTypeError,
    PySparkValueError,
)
from pyspark.errors.exceptions.base import PySparkException
from pyspark.serializers import (
    SpecialLengths,
    read_int,
    read_long,
    write_int,
    write_with_length,
)
from pyspark.sql.datasource import (
    DataSource,
    DataSourceStreamReader,
    InputPartition,
)
from pyspark.sql.datasource_internal import (
    ReadLimitRegistry,
    _SimpleStreamReaderWrapper,
    _streamReader,
)
from pyspark.sql.pandas.serializers import ArrowStreamSerializer
from pyspark.sql.streaming.datasource import (
    SupportsRealTimeMode,
    SupportsTriggerAvailableNow,
)
from pyspark.sql.streaming.real_time_source import (
    _RealTimePartitionReader,
)
from pyspark.sql.types import (
    StructType,
    _parse_datatype_json_string,
)
from pyspark.sql.worker.plan_data_source_read import records_to_arrow_batches
from pyspark.taskcontext import TaskContext
from pyspark.util import handle_worker_exception
from pyspark.worker_metrics import WorkerMetrics, report_metrics
from pyspark.worker_util import (
    check_python_version,
    get_sock_file_to_executor,
    pickleSer,
    read_command,
    send_accumulator_updates,
    setup_broadcasts,
    setup_memory_limits,
    setup_spark_files,
    utf8_deserializer,
)

if TYPE_CHECKING:
    from typing_extensions import Buffer

    from pyspark.worker_metrics import _WorkerTimer

_WORKER_ROLE = os.environ.get("SPARK_PYTHON_STREAMING_SOURCE_ROLE", "driver")

INITIAL_OFFSET_FUNC_ID = 884
LATEST_OFFSET_FUNC_ID = 885
PARTITIONS_FUNC_ID = 886
COMMIT_FUNC_ID = 887
CHECK_SUPPORTED_FEATURES_ID = 888
PREPARE_FOR_TRIGGER_AVAILABLE_NOW_FUNC_ID = 889
LATEST_OFFSET_ADMISSION_CONTROL_FUNC_ID = 890
GET_DEFAULT_READ_LIMIT_FUNC_ID = 891
REPORT_LATEST_OFFSET_FUNC_ID = 892
MERGE_OFFSETS_FUNC_ID = 893
PREPARE_FOR_REAL_TIME_MODE_FUNC_ID = 894
POLL_RESULT = 0
REQUEST_POLL_PERMISSION = 1
POLL_DATA = 2
POLL_DATA_END = 3
POLL_FUNC_ID = 895
STOP_FUNC_ID = 897
PLAN_REAL_TIME_PARTITIONS_FUNC_ID = 898
INITIALIZE_REAL_TIME_PARTITION_FUNC_ID = 899

PREFETCHED_RECORDS_NOT_FOUND = 0
NON_EMPTY_PYARROW_RECORD_BATCHES = 1
EMPTY_PYARROW_RECORD_BATCHES = 2

SUPPORTS_ADMISSION_CONTROL = 1 << 0
SUPPORTS_TRIGGER_AVAILABLE_NOW = 1 << 1
SUPPORTS_REAL_TIME_MODE = 1 << 2

READ_LIMIT_REGISTRY = ReadLimitRegistry()


def initial_offset_func(reader: DataSourceStreamReader, outfile: IO) -> None:
    offset = reader.initialOffset()
    write_with_length(json.dumps(offset).encode("utf-8"), outfile)


def latest_offset_func(reader: DataSourceStreamReader, outfile: IO) -> None:
    offset = reader.latestOffset()  # type: ignore[call-arg]
    write_with_length(json.dumps(offset).encode("utf-8"), outfile)


def partitions_func(
    reader: DataSourceStreamReader,
    data_source: DataSource,
    schema: StructType,
    max_arrow_batch_size: int,
    infile: IO,
    outfile: IO,
) -> None:
    start_offset = json.loads(utf8_deserializer.loads(infile))
    end_offset = json.loads(utf8_deserializer.loads(infile))
    partitions = reader.partitions(start_offset, end_offset)

    # Return the serialized partition values.
    write_int(len(partitions), outfile)
    for partition in partitions:
        pickleSer._write_with_length(partition, outfile)
    if isinstance(reader, _SimpleStreamReaderWrapper):
        it = reader.getCache(start_offset, end_offset)
        if it is None:
            write_int(PREFETCHED_RECORDS_NOT_FOUND, outfile)
        else:
            send_batch_func(it, outfile, schema, max_arrow_batch_size, data_source)
    else:
        write_int(PREFETCHED_RECORDS_NOT_FOUND, outfile)


def commit_func(reader: DataSourceStreamReader, infile: IO, outfile: IO) -> None:
    end_offset = json.loads(utf8_deserializer.loads(infile))
    reader.commit(end_offset)
    write_int(0, outfile)


def send_batch_func(
    rows: Union[Iterator[Tuple], Iterator[pa.RecordBatch]],
    outfile: IO,
    schema: StructType,
    max_arrow_batch_size: int,
    data_source: DataSource,
) -> None:
    batches = list(records_to_arrow_batches(rows, max_arrow_batch_size, schema, data_source))
    if len(batches) != 0:
        write_int(NON_EMPTY_PYARROW_RECORD_BATCHES, outfile)
        write_int(SpecialLengths.START_ARROW_STREAM, outfile)
        serializer = ArrowStreamSerializer()
        serializer.dump_stream(batches, outfile)
    else:
        write_int(EMPTY_PYARROW_RECORD_BATCHES, outfile)


def check_support_func(reader: DataSourceStreamReader, outfile: IO) -> None:
    support_flags = 0
    if isinstance(reader, _SimpleStreamReaderWrapper):
        # We consider the method of `read` in simple_reader to already have admission control
        # into it.
        support_flags |= SUPPORTS_ADMISSION_CONTROL
        if isinstance(reader.simple_reader, SupportsTriggerAvailableNow):
            support_flags |= SUPPORTS_TRIGGER_AVAILABLE_NOW
    else:
        import inspect

        sig = inspect.signature(reader.latestOffset)
        if len(sig.parameters) == 0:
            # old signature of latestOffset()
            pass
        else:
            # we don't check the number/type of parameters here strictly - we leave the python to
            # raise error when calling the method if the types do not match.
            support_flags |= SUPPORTS_ADMISSION_CONTROL
        if isinstance(reader, SupportsTriggerAvailableNow):
            support_flags |= SUPPORTS_TRIGGER_AVAILABLE_NOW
        if isinstance(reader, SupportsRealTimeMode):
            support_flags |= SUPPORTS_REAL_TIME_MODE
    write_int(support_flags, outfile)


def prepare_for_trigger_available_now_func(reader: DataSourceStreamReader, outfile: IO) -> None:
    if isinstance(reader, _SimpleStreamReaderWrapper):
        if isinstance(reader.simple_reader, SupportsTriggerAvailableNow):
            reader.simple_reader.prepareForTriggerAvailableNow()
        else:
            raise PySparkException(
                "prepareForTriggerAvailableNow is not supported by the underlying simple reader."
            )
    else:
        if isinstance(reader, SupportsTriggerAvailableNow):
            reader.prepareForTriggerAvailableNow()
        else:
            raise PySparkException(
                "prepareForTriggerAvailableNow is not supported by the stream reader."
            )
    write_int(0, outfile)


def latest_offset_admission_control_func(
    reader: DataSourceStreamReader,
    infile: IO,
    outfile: IO,
) -> None:
    start_offset_dict = json.loads(utf8_deserializer.loads(infile))

    limit = json.loads(utf8_deserializer.loads(infile))
    limit_obj = READ_LIMIT_REGISTRY.get(limit)

    offset = reader.latestOffset(start_offset_dict, limit_obj)
    write_with_length(json.dumps(offset).encode("utf-8"), outfile)


def get_default_read_limit_func(reader: DataSourceStreamReader, outfile: IO) -> None:
    limit = reader.getDefaultReadLimit()
    limit_as_dict = dataclasses.asdict(limit) | {  # type: ignore[call-overload]
        "_type": limit.__class__.__name__
    }
    write_with_length(json.dumps(limit_as_dict).encode("utf-8"), outfile)


def report_latest_offset_func(reader: DataSourceStreamReader, outfile: IO) -> None:
    if isinstance(reader, _SimpleStreamReaderWrapper):
        # We do not consider providing latest offset on simple stream reader.
        write_int(0, outfile)
    else:
        offset = reader.reportLatestOffset()
        if offset is None:
            write_int(0, outfile)
        else:
            write_with_length(json.dumps(offset).encode("utf-8"), outfile)


class _RealTimeArrowOutput(io.RawIOBase):
    """A non-owning view that frames Arrow bytes onto the shared worker ``outfile``.

    The worker loop -- not this wrapper -- owns ``outfile``: it writes the response footer and the
    per-response metrics report after this view is finalized, then flushes the whole response once
    (``main``'s per-command ``outfile.flush()``; the exception handler on failure). So closing or
    garbage-collecting this view must NOT flush or close ``outfile``; otherwise the base
    ``RawIOBase.close()`` would call ``flush()`` and split one response into an extra socket send
    ahead of the footer and report.
    """

    def __init__(self, output: IO) -> None:
        self.output = output

    def flush(self) -> None:
        self.output.flush()

    def writable(self) -> bool:
        return True

    def write(self, data: "Buffer") -> int:
        view = memoryview(data).cast("B")
        if view:
            write_int(POLL_DATA, self.output)
            write_with_length(view, self.output)
        return len(view)

    def close(self) -> None:
        # Intentionally does not flush or close the shared ``output``: the worker loop owns it and
        # flushes each complete response (footer and report included) exactly once.
        pass


def poll_func(
    partition_reader: _RealTimePartitionReader,
    data_source: DataSource,
    schema: StructType,
    max_arrow_batch_size: int,
    infile: IO,
    outfile: IO,
    detailed_timing_enabled: bool,
    source_read_timer: Optional["_WorkerTimer"] = None,
    arrow_prep_timer: Optional["_WorkerTimer"] = None,
    permission_wait_timer: Optional["_WorkerTimer"] = None,
) -> None:
    # The four RTM phase timers are collected ONLY when detailed_timing_enabled is True. When False
    # (the production default) this poll collects NONE of them: no handles, no perf-clock reads on
    # any path (grant, source-read or conversion), the serializer's detailed timing is off, no
    # warm-up, and no phase publish -- everything else (counters, bytes, offsets, broad timers,
    # socket sends) is exactly as without the flag.
    # When enabled: O1/O3/O4 local accumulators published once per response. source-read is timed
    # inside pollBatch.records() (taken via take_source_read_ns); arrow-prep is fed from the RTM
    # converter path; the 4th phase pythonRtmArrowOutputTime has no Python handle (the serializer
    # records it under the shared pythonDataWriteTime key, JVM-mapped). O5: main() creates the three
    # handles once per task at init and passes them here. detailed_timing_enabled is required (no
    # default) so every caller -- production and tests -- chooses the mode explicitly; a direct
    # caller that enables timing may still omit the handles, which are created here on that path.
    if detailed_timing_enabled:
        worker_metrics = WorkerMetrics()
        if source_read_timer is None:
            source_read_timer = worker_metrics.measure("pythonRtmSourceReadTime")
        if arrow_prep_timer is None:
            arrow_prep_timer = worker_metrics.measure("pythonRtmArrowPreparationTime")
        if permission_wait_timer is None:
            permission_wait_timer = worker_metrics.measure("pythonRtmPollPermissionWaitTime")
    clock = time.perf_counter_ns
    permission_wait_ns = [0]

    def authorize_next_poll() -> int:
        # Time only the blocking grant read for pythonRtmPollPermissionWaitTime (enabled only); the
        # request write and flush are deliberately outside the timed span. The whole handshake runs
        # outside the source-read spans in records(), so it is excluded from source-read.
        write_int(REQUEST_POLL_PERMISSION, outfile)
        outfile.flush()
        if not detailed_timing_enabled:
            return read_long(infile)
        read_start_ns = clock()
        granted = read_long(infile)
        permission_wait_ns[0] += clock() - read_start_ns
        return granted

    records = partition_reader.pollBatch(
        read_long(infile), authorize_next_poll, time_source_read=detailed_timing_enabled
    )
    write_int(POLL_RESULT, outfile)
    arrow_output = _RealTimeArrowOutput(outfile)
    records: Union[Iterator[Tuple], Iterator[pa.RecordBatch]]

    if len(schema) == 0:
        original_records = records

        def empty_batch(count: int) -> pa.RecordBatch:
            return pa.RecordBatch.from_arrays([pa.nulls(count)], names=["__rtm_row"]).select([])

        # P2-3 limitation (pinned by the zerocol case of the phase-boundary injection matrix test):
        # a zero-column schema yields empty () rows coalesced into row-count-only Arrow batches
        # HERE, built directly with pa.nulls. They never pass through the timed tuple->Arrow
        # converter, so pythonRtmArrowPreparationTime stays 0 for a zero-column source. It is
        # deliberate: there is no per-value conversion work to attribute (only a row count), and
        # timing the pa.nulls construction would bill framing overhead as "conversion".
        def normalize_empty_rows() -> Iterator[Union[Tuple, pa.RecordBatch]]:
            pending = 0
            for record in original_records:
                if record == ():
                    pending += 1
                    if pending == max_arrow_batch_size:
                        yield empty_batch(pending)
                        pending = 0
                else:
                    if pending:
                        yield empty_batch(pending)
                        pending = 0
                    yield record
            if pending:
                yield empty_batch(pending)

        records = normalize_empty_rows()
    batches = (
        batch
        for _, run in groupby(records, lambda record: isinstance(record, pa.RecordBatch))
        for batch in records_to_arrow_batches(
            run, max_arrow_batch_size, schema, data_source, arrow_prep_timer=arrow_prep_timer
        )
    )
    first_batch = next(batches, None)
    if first_batch is None:
        write_int(EMPTY_PYARROW_RECORD_BATCHES, arrow_output)
    else:
        write_int(NON_EMPTY_PYARROW_RECORD_BATCHES, arrow_output)
        write_int(SpecialLengths.START_ARROW_STREAM, arrow_output)
        # Phase timer: when enabled, the serializer records its combined Arrow-serialization +
        # stream write/flush time under the shared collector key `pythonDataWriteTime` (the JVM maps
        # it to pythonRtmArrowOutputTime). When disabled the serializer does no timing at all.
        ArrowStreamSerializer(
            flush_per_batch=True, detailed_timing_enabled=detailed_timing_enabled
        ).dump_stream(chain([first_batch], batches), arrow_output)
    # Publish phase totals once per response (the Arrow stream drained all connector pulls),
    # when collecting. O5: reuse the per-task handles created at partition init -- no new handles.
    if detailed_timing_enabled:
        source_read_timer.add_duration_ns(partition_reader.take_source_read_ns())
        permission_wait_timer.add_duration_ns(permission_wait_ns[0])
    position = json.dumps(partition_reader.offset, allow_nan=False).encode("utf-8")
    write_int(POLL_DATA_END, outfile)
    write_int(0, outfile)
    write_with_length(position, outfile)


def _encode_real_time_offset(offset: dict) -> bytes:
    if not isinstance(offset, dict):
        raise PySparkTypeError(
            errorClass="DATA_SOURCE_TYPE_MISMATCH",
            messageParameters={
                "expected": "a dict for the real-time stream offset",
                "actual": type(offset).__name__,
            },
        )
    return json.dumps(offset, allow_nan=False).encode("utf-8")


def _merge_real_time_offsets(
    reader: SupportsRealTimeMode, offsets: Sequence[dict], start: bytes, partition_count: int
) -> bytes:
    if not offsets:
        return start
    merge_offsets = reader.mergeOffsets
    merged = merge_offsets(offsets)
    if getattr(merge_offsets, "__func__", None) is SupportsRealTimeMode.mergeOffsets:
        previous = json.loads(start)
        if all(
            key == "0"
            or (key and key[0] in "123456789" and all(char in "0123456789" for char in key))
            for key in previous
        ):
            previous.update(merged)
            return _encode_real_time_offset(previous)
        if len(offsets) < partition_count:
            raise PySparkException(
                errorClass="PYTHON_STREAMING_DATA_SOURCE_RUNTIME_ERROR",
                messageParameters={
                    "msg": "Implement mergeOffsets() to preserve unreported partitions when "
                    "the interval's starting offset uses a custom format."
                },
            )
    return _encode_real_time_offset(merged)


def main(infile: IO, outfile: IO) -> None:
    metrics = WorkerMetrics()
    if _WORKER_ROLE == "executor":
        metrics.reset()
        metrics.set_current_timestamp("bootTimestampMs")
    try:
        if _WORKER_ROLE not in ("driver", "executor"):
            raise PySparkValueError(
                errorClass="VALUE_NOT_ALLOWED",
                messageParameters={
                    "arg_name": "Python streaming source role",
                    "allowed_values": "'driver', 'executor'",
                },
            )
        is_real_time_executor = _WORKER_ROLE == "executor"
        check_python_version(infile)
        if is_real_time_executor:
            context = TaskContext.from_json(json.loads(utf8_deserializer.loads(infile)))
            TaskContext._setTaskContext(context)
        setup_spark_files(infile)
        if is_real_time_executor:
            setup_broadcasts(infile)

        memory_variable = (
            "PYSPARK_EXECUTOR_MEMORY_MB" if is_real_time_executor else "PYSPARK_PLANNER_MEMORY_MB"
        )
        memory_limit_mb = int(os.environ.get(memory_variable, "-1"))
        setup_memory_limits(memory_limit_mb)

        _accumulatorRegistry.clear()

        # Receive the data source instance.
        data_source = read_command(pickleSer, infile)

        if not isinstance(data_source, DataSource):
            raise PySparkAssertionError(
                errorClass="DATA_SOURCE_TYPE_MISMATCH",
                messageParameters={
                    "expected": "a Python data source instance of type 'DataSource'",
                    "actual": f"'{type(data_source).__name__}'",
                },
            )

        # Receive the data source output schema.
        schema_json = utf8_deserializer.loads(infile)
        schema = _parse_datatype_json_string(schema_json)
        if not isinstance(schema, StructType):
            raise PySparkAssertionError(
                errorClass="DATA_SOURCE_TYPE_MISMATCH",
                messageParameters={
                    "expected": "an output schema of type 'StructType'",
                    "actual": f"'{type(schema).__name__}'",
                },
            )

        max_arrow_batch_size = read_int(infile)
        assert max_arrow_batch_size > 0, (
            "The maximum arrow batch size should be greater than 0, but got "
            f"'{max_arrow_batch_size}'"
        )

        batch_delay_ns = read_long(infile) if is_real_time_executor else 10_000_000
        # One int right after batch_delay_ns, written by the executor runner only (not the
        # driver/planner path). 1 enables the four RTM phase timers; 0 (the default) disables them,
        # and the worker then collects none of them -- no handles, no clock reads, no warm-up.
        detailed_timing_enabled = read_int(infile) != 0 if is_real_time_executor else False

        # Instantiate data source reader.
        real_time_prepared = False
        latest_offset: bytes = b"{}"
        planned_start: bytes = b"{}"
        planned_partition_count = 0
        partition_reader: Optional[_RealTimePartitionReader] = None
        # O5: the three Python-side RTM phase-timer handles, created once at partition init and
        # reused across every poll (the 4th phase, output, has no Python handle -- see poll_func).
        source_read_timer: Optional["_WorkerTimer"] = None
        arrow_prep_timer: Optional["_WorkerTimer"] = None
        permission_wait_timer: Optional["_WorkerTimer"] = None
        try:
            reader = _streamReader(data_source, schema)
            # Initialization succeed.
            write_int(0, outfile)
            outfile.flush()

            # handle method call from socket
            while True:
                try:
                    func_id = read_int(infile)
                except EOFError:
                    if is_real_time_executor:
                        return
                    raise
                if func_id == INITIAL_OFFSET_FUNC_ID:
                    if real_time_prepared:
                        initial = reader.initialOffset()
                        encoded = _encode_real_time_offset(initial)
                        latest_offset = encoded
                        write_with_length(encoded, outfile)
                    else:
                        initial_offset_func(reader, outfile)
                elif func_id == LATEST_OFFSET_FUNC_ID:
                    if real_time_prepared:
                        write_with_length(latest_offset, outfile)
                    else:
                        latest_offset_func(reader, outfile)
                elif func_id == PARTITIONS_FUNC_ID:
                    partitions_func(
                        reader, data_source, schema, max_arrow_batch_size, infile, outfile
                    )
                elif func_id == COMMIT_FUNC_ID:
                    commit_func(reader, infile, outfile)
                elif func_id == CHECK_SUPPORTED_FEATURES_ID:
                    check_support_func(reader, outfile)
                elif func_id == PREPARE_FOR_TRIGGER_AVAILABLE_NOW_FUNC_ID:
                    prepare_for_trigger_available_now_func(reader, outfile)
                elif func_id == LATEST_OFFSET_ADMISSION_CONTROL_FUNC_ID:
                    if real_time_prepared:
                        json.loads(utf8_deserializer.loads(infile))
                        READ_LIMIT_REGISTRY.get(json.loads(utf8_deserializer.loads(infile)))
                        write_with_length(latest_offset, outfile)
                    else:
                        latest_offset_admission_control_func(reader, infile, outfile)
                elif func_id == GET_DEFAULT_READ_LIMIT_FUNC_ID:
                    get_default_read_limit_func(reader, outfile)
                elif func_id == REPORT_LATEST_OFFSET_FUNC_ID:
                    report_latest_offset_func(reader, outfile)
                elif func_id == STOP_FUNC_ID:
                    break
                elif func_id in (
                    MERGE_OFFSETS_FUNC_ID,
                    PREPARE_FOR_REAL_TIME_MODE_FUNC_ID,
                    POLL_FUNC_ID,
                    PLAN_REAL_TIME_PARTITIONS_FUNC_ID,
                    INITIALIZE_REAL_TIME_PARTITION_FUNC_ID,
                ):
                    if not isinstance(reader, SupportsRealTimeMode):
                        raise PySparkException(
                            errorClass="UNSUPPORTED_OPERATION",
                            messageParameters={
                                "operation": "Real-time mode for this stream reader"
                            },
                        )
                    if func_id == PREPARE_FOR_REAL_TIME_MODE_FUNC_ID:
                        real_time_prepared = True
                        write_int(0, outfile)
                    elif func_id == MERGE_OFFSETS_FUNC_ID:
                        offsets = json.loads(utf8_deserializer.loads(infile))
                        encoded = _merge_real_time_offsets(
                            reader, offsets, planned_start, planned_partition_count
                        )
                        latest_offset = encoded
                        write_with_length(encoded, outfile)
                    elif func_id == PLAN_REAL_TIME_PARTITIONS_FUNC_ID:
                        start = json.loads(utf8_deserializer.loads(infile))
                        encoded_start = _encode_real_time_offset(start)
                        partitions = reader.planInputPartitions(start)
                        serialized = []
                        for partition in partitions:
                            if not isinstance(partition, InputPartition):
                                raise PySparkTypeError(
                                    errorClass="DATA_SOURCE_TYPE_MISMATCH",
                                    messageParameters={
                                        "expected": "an InputPartition",
                                        "actual": type(partition).__name__,
                                    },
                                )
                            serialized.append(partition)
                        write_int(len(serialized), outfile)
                        for partition in serialized:
                            pickleSer._write_with_length(partition, outfile)
                        planned_start = encoded_start
                        planned_partition_count = len(serialized)
                        latest_offset = encoded_start
                    elif func_id == INITIALIZE_REAL_TIME_PARTITION_FUNC_ID:
                        partition = read_command(pickleSer, infile)
                        partition_reader = _RealTimePartitionReader(
                            reader, partition, batch_delay_ns
                        )
                        # The four RTM phase timers are collected ONLY when detailed timing is
                        # enabled (default off). When enabled: O5 creates the three Python handles
                        # ONCE here (measure() registers each key at 0 so every report carries it)
                        # and N2 also registers the serializer's shared pythonDataWriteTime key, so
                        # the JVM reads all four with the strict report(key) contract. When disabled
                        # the handles stay None and none of the four keys is registered, so the
                        # worker emits no phase key in any report (option A); no phase clock runs.
                        if detailed_timing_enabled:
                            source_read_timer = metrics.measure("pythonRtmSourceReadTime")
                            arrow_prep_timer = metrics.measure("pythonRtmArrowPreparationTime")
                            permission_wait_timer = metrics.measure(
                                "pythonRtmPollPermissionWaitTime"
                            )
                            metrics.measure("pythonDataWriteTime")
                        # The pandas-backed conversion warm-up is NOT done here. When on it runs
                        # lazily, once per process, before the first TIMED tuple conversion (see
                        # records_to_arrow_batches); native-IPC and empty-only connectors never
                        # tuple-convert, and a disabled task never passes a timer, so neither warms
                        # and pythonInitTime is unchanged.
                        metrics.set_current_timestamp("initTimestampMs")
                        metrics.set_current_timestamp("finishTimestampMs")
                        metrics.measure("pythonExecutionDurationMs")
                        write_int(0, outfile)
                        report_metrics(outfile, metrics.to_dict())
                    elif func_id == POLL_FUNC_ID:
                        assert partition_reader is not None, (
                            "Real-time partition has not been initialized"
                        )
                        # When on, the three handles were created at init; when off they are
                        # None and poll_func collects no phase timing.
                        assert (not detailed_timing_enabled) or (
                            source_read_timer is not None
                            and arrow_prep_timer is not None
                            and permission_wait_timer is not None
                        ), "Real-time phase timers have not been initialized"
                        with metrics.measure("pythonExecutionDurationMs"):
                            poll_func(
                                partition_reader,
                                data_source,
                                schema,
                                max_arrow_batch_size,
                                infile,
                                outfile,
                                detailed_timing_enabled,
                                source_read_timer,
                                arrow_prep_timer,
                                permission_wait_timer,
                            )
                        metrics.set_current_timestamp("finishTimestampMs")
                        report_metrics(outfile, metrics.to_dict())
                else:
                    raise IllegalArgumentException(
                        errorClass="UNSUPPORTED_OPERATION",
                        messageParameters={
                            "operation": "Function call id not recognized by stream reader"
                        },
                    )
                outfile.flush()
        finally:
            if is_real_time_executor:
                if partition_reader is not None:
                    partition_reader.close()
            else:
                reader.stop()
    except BaseException as e:
        handle_worker_exception(e, outfile)
        # ensure that the updates to the socket are flushed
        outfile.flush()
        sys.exit(-1)
    send_accumulator_updates(outfile)

    # check end of stream
    if read_int(infile) == SpecialLengths.END_OF_STREAM:
        write_int(SpecialLengths.END_OF_STREAM, outfile)
    else:
        # write a different value to tell JVM to not reuse this worker
        write_int(SpecialLengths.END_OF_DATA_SECTION, outfile)
        sys.exit(-1)


if __name__ == "__main__":
    with get_sock_file_to_executor(timeout=None) as sock_file:
        main(sock_file, sock_file)
