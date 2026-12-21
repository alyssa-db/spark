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

import time
from collections.abc import Iterator
from typing import TYPE_CHECKING, Any, Callable, Tuple

from pyspark.errors import PySparkTypeError

if TYPE_CHECKING:
    from pyspark.sql.datasource import InputPartition
    from pyspark.sql.streaming.datasource import SupportsRealTimeMode


class _RealTimePartitionReader:
    def __init__(
        self,
        reader: "SupportsRealTimeMode",
        partition: "InputPartition",
        batch_delay_ns: int = 10_000_000,
    ) -> None:
        self.reader = reader
        self.offset: Any = None
        self.reader.open(partition)
        self.batch_delay_seconds = batch_delay_ns / 1_000_000_000.0

    def poll(self, timeout_ms: float) -> Tuple[Iterator[Tuple], Any]:
        result = self.reader.poll(timeout_ms / 1000.0)
        if not isinstance(result, tuple) or len(result) != 2:
            raise PySparkTypeError(
                errorClass="DATA_SOURCE_TYPE_MISMATCH",
                messageParameters={
                    "expected": "an (iterator, offset) tuple",
                    "actual": type(result).__name__,
                },
            )
        records, offset = result
        if not isinstance(records, Iterator):
            raise PySparkTypeError(
                errorClass="DATA_SOURCE_TYPE_MISMATCH",
                messageParameters={
                    "expected": "an iterator of records",
                    "actual": type(records).__name__,
                },
            )
        return records, offset

    def pollBatch(
        self,
        timeout_ms: int,
        authorize_next_poll: Callable[[], int],
        time_source_read: bool,
    ) -> Iterator[Tuple]:
        deadline = time.monotonic() + min(
            max(timeout_ms / 1000.0, 0.0),
            self.batch_delay_seconds,
        )

        def records() -> Iterator[Tuple]:
            # O1 source-read timing (only when time_source_read): a local perf clock and local total
            # around self.poll() and each connector next(). authorize_next_poll (the permission
            # handshake) runs OUTSIDE these timed spans, so it is excluded by placement. Published
            # once per response in the finally. When time_source_read is False (detailed timing off)
            # NO perf_counter_ns is called on this path -- the timing is skipped entirely, matching
            # the counter-only baseline. The GeneratorExit-only connector cleanup is UNCONDITIONAL
            # in both modes (N5): only a consumer close closes the connector iterator (then
            # re-raised); a drain and a connector error are left to the connector's own frame.
            timed = time_source_read
            clock = time.perf_counter_ns
            pulled_ns = 0
            latest_offset = None
            first_poll = True
            try:
                while True:
                    now = time.monotonic()
                    if not first_poll and now >= deadline:
                        break
                    remaining_ms = max(0.0, deadline - now) * 1000.0
                    if not first_poll:
                        authorized_ms = authorize_next_poll()
                        if authorized_ms <= 0:
                            break
                        remaining_ms = min(
                            authorized_ms, max(0.0, deadline - time.monotonic()) * 1000.0
                        )
                    first_poll = False
                    if timed:
                        start_ns = clock()
                        poll_records, offset = self.poll(remaining_ms)
                        iterator = iter(poll_records)
                        pulled_ns += clock() - start_ns
                    else:
                        poll_records, offset = self.poll(remaining_ms)
                        iterator = iter(poll_records)
                    try:
                        if timed:
                            while True:
                                start_ns = clock()
                                try:
                                    record = next(iterator)
                                except StopIteration:
                                    pulled_ns += clock() - start_ns
                                    break
                                pulled_ns += clock() - start_ns
                                yield record
                        else:
                            for record in iterator:
                                yield record
                    except GeneratorExit:
                        close = getattr(iterator, "close", None)
                        if close is not None:
                            close()
                        raise
                    latest_offset = offset
                self.offset = latest_offset
            finally:
                if timed:
                    self._source_read_ns = getattr(self, "_source_read_ns", 0) + pulled_ns

        return records()

    def take_source_read_ns(self) -> int:
        """Return and clear the source-read nanoseconds accumulated since the last call."""
        value = getattr(self, "_source_read_ns", 0)
        self._source_read_ns = 0
        return value

    def close(self) -> None:
        self.reader.close()
