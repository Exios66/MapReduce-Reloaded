from mapreduce_reloaded.gen.mapreduce.v1 import types_pb2 as _types_pb2
from google.protobuf.internal import containers as _containers
from google.protobuf.internal import enum_type_wrapper as _enum_type_wrapper
from google.protobuf import descriptor as _descriptor
from google.protobuf import message as _message
from collections.abc import Iterable as _Iterable, Mapping as _Mapping
from typing import ClassVar as _ClassVar, Optional as _Optional, Union as _Union

DESCRIPTOR: _descriptor.FileDescriptor

class UdfFunction(int, metaclass=_enum_type_wrapper.EnumTypeWrapper):
    __slots__ = ()
    UDF_FUNCTION_UNSPECIFIED: _ClassVar[UdfFunction]
    UDF_FUNCTION_MAP: _ClassVar[UdfFunction]
    UDF_FUNCTION_COMBINE: _ClassVar[UdfFunction]
    UDF_FUNCTION_REDUCE: _ClassVar[UdfFunction]
UDF_FUNCTION_UNSPECIFIED: UdfFunction
UDF_FUNCTION_MAP: UdfFunction
UDF_FUNCTION_COMBINE: UdfFunction
UDF_FUNCTION_REDUCE: UdfFunction

class UdfRequest(_message.Message):
    __slots__ = ("start", "call", "records", "proceed")
    START_FIELD_NUMBER: _ClassVar[int]
    CALL_FIELD_NUMBER: _ClassVar[int]
    RECORDS_FIELD_NUMBER: _ClassVar[int]
    PROCEED_FIELD_NUMBER: _ClassVar[int]
    start: UdfStart
    call: UdfCall
    records: UdfRecords
    proceed: UdfContinue
    def __init__(self, start: _Optional[_Union[UdfStart, _Mapping]] = ..., call: _Optional[_Union[UdfCall, _Mapping]] = ..., records: _Optional[_Union[UdfRecords, _Mapping]] = ..., proceed: _Optional[_Union[UdfContinue, _Mapping]] = ...) -> None: ...

class UdfStart(_message.Message):
    __slots__ = ("job", "attempt", "input")
    JOB_FIELD_NUMBER: _ClassVar[int]
    ATTEMPT_FIELD_NUMBER: _ClassVar[int]
    INPUT_FIELD_NUMBER: _ClassVar[int]
    job: _types_pb2.JobSpec
    attempt: _types_pb2.TaskAttemptId
    input: str
    def __init__(self, job: _Optional[_Union[_types_pb2.JobSpec, _Mapping]] = ..., attempt: _Optional[_Union[_types_pb2.TaskAttemptId, _Mapping]] = ..., input: _Optional[str] = ...) -> None: ...

class UdfCall(_message.Message):
    __slots__ = ("function",)
    FUNCTION_FIELD_NUMBER: _ClassVar[int]
    function: UdfFunction
    def __init__(self, function: _Optional[_Union[UdfFunction, str]] = ...) -> None: ...

class UdfContinue(_message.Message):
    __slots__ = ()
    def __init__(self) -> None: ...

class UdfRecords(_message.Message):
    __slots__ = ("keys", "values", "counts", "first", "continues", "last")
    KEYS_FIELD_NUMBER: _ClassVar[int]
    VALUES_FIELD_NUMBER: _ClassVar[int]
    COUNTS_FIELD_NUMBER: _ClassVar[int]
    FIRST_FIELD_NUMBER: _ClassVar[int]
    CONTINUES_FIELD_NUMBER: _ClassVar[int]
    LAST_FIELD_NUMBER: _ClassVar[int]
    keys: _containers.RepeatedScalarFieldContainer[bytes]
    values: _containers.RepeatedScalarFieldContainer[bytes]
    counts: _containers.RepeatedScalarFieldContainer[int]
    first: int
    continues: bool
    last: bool
    def __init__(self, keys: _Optional[_Iterable[bytes]] = ..., values: _Optional[_Iterable[bytes]] = ..., counts: _Optional[_Iterable[int]] = ..., first: _Optional[int] = ..., continues: _Optional[bool] = ..., last: _Optional[bool] = ...) -> None: ...

class UdfReply(_message.Message):
    __slots__ = ("keys", "values", "partitions", "logs", "counters", "side_outputs", "ready", "more_input", "done", "failure")
    class CountersEntry(_message.Message):
        __slots__ = ("key", "value")
        KEY_FIELD_NUMBER: _ClassVar[int]
        VALUE_FIELD_NUMBER: _ClassVar[int]
        key: str
        value: int
        def __init__(self, key: _Optional[str] = ..., value: _Optional[int] = ...) -> None: ...
    KEYS_FIELD_NUMBER: _ClassVar[int]
    VALUES_FIELD_NUMBER: _ClassVar[int]
    PARTITIONS_FIELD_NUMBER: _ClassVar[int]
    LOGS_FIELD_NUMBER: _ClassVar[int]
    COUNTERS_FIELD_NUMBER: _ClassVar[int]
    SIDE_OUTPUTS_FIELD_NUMBER: _ClassVar[int]
    READY_FIELD_NUMBER: _ClassVar[int]
    MORE_INPUT_FIELD_NUMBER: _ClassVar[int]
    DONE_FIELD_NUMBER: _ClassVar[int]
    FAILURE_FIELD_NUMBER: _ClassVar[int]
    keys: _containers.RepeatedScalarFieldContainer[bytes]
    values: _containers.RepeatedScalarFieldContainer[bytes]
    partitions: _containers.RepeatedScalarFieldContainer[int]
    logs: _containers.RepeatedCompositeFieldContainer[UdfLog]
    counters: _containers.ScalarMap[str, int]
    side_outputs: _containers.RepeatedCompositeFieldContainer[UdfSideOutput]
    ready: UdfReady
    more_input: UdfMoreInput
    done: UdfDone
    failure: UdfFailure
    def __init__(self, keys: _Optional[_Iterable[bytes]] = ..., values: _Optional[_Iterable[bytes]] = ..., partitions: _Optional[_Iterable[int]] = ..., logs: _Optional[_Iterable[_Union[UdfLog, _Mapping]]] = ..., counters: _Optional[_Mapping[str, int]] = ..., side_outputs: _Optional[_Iterable[_Union[UdfSideOutput, _Mapping]]] = ..., ready: _Optional[_Union[UdfReady, _Mapping]] = ..., more_input: _Optional[_Union[UdfMoreInput, _Mapping]] = ..., done: _Optional[_Union[UdfDone, _Mapping]] = ..., failure: _Optional[_Union[UdfFailure, _Mapping]] = ...) -> None: ...

class UdfReady(_message.Message):
    __slots__ = ("has_combiner",)
    HAS_COMBINER_FIELD_NUMBER: _ClassVar[int]
    has_combiner: bool
    def __init__(self, has_combiner: _Optional[bool] = ...) -> None: ...

class UdfMoreInput(_message.Message):
    __slots__ = ()
    def __init__(self) -> None: ...

class UdfDone(_message.Message):
    __slots__ = ()
    def __init__(self) -> None: ...

class UdfFailure(_message.Message):
    __slots__ = ("message", "record", "fatal")
    MESSAGE_FIELD_NUMBER: _ClassVar[int]
    RECORD_FIELD_NUMBER: _ClassVar[int]
    FATAL_FIELD_NUMBER: _ClassVar[int]
    message: str
    record: int
    fatal: bool
    def __init__(self, message: _Optional[str] = ..., record: _Optional[int] = ..., fatal: _Optional[bool] = ...) -> None: ...

class UdfLog(_message.Message):
    __slots__ = ("level", "message")
    LEVEL_FIELD_NUMBER: _ClassVar[int]
    MESSAGE_FIELD_NUMBER: _ClassVar[int]
    level: str
    message: str
    def __init__(self, level: _Optional[str] = ..., message: _Optional[str] = ...) -> None: ...

class UdfSideOutput(_message.Message):
    __slots__ = ("name", "data")
    NAME_FIELD_NUMBER: _ClassVar[int]
    DATA_FIELD_NUMBER: _ClassVar[int]
    name: str
    data: bytes
    def __init__(self, name: _Optional[str] = ..., data: _Optional[bytes] = ...) -> None: ...
