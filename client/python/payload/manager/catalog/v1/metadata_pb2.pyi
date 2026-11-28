import datetime

from google.protobuf import timestamp_pb2 as _timestamp_pb2
from payload.manager.core.v1 import id_pb2 as _id_pb2
from google.protobuf import descriptor as _descriptor
from google.protobuf import message as _message
from collections.abc import Mapping as _Mapping
from typing import ClassVar as _ClassVar, Optional as _Optional, Union as _Union

DESCRIPTOR: _descriptor.FileDescriptor

class PayloadMetadata(_message.Message):
    __slots__ = ("id", "data", "schema")
    ID_FIELD_NUMBER: _ClassVar[int]
    DATA_FIELD_NUMBER: _ClassVar[int]
    SCHEMA_FIELD_NUMBER: _ClassVar[int]
    id: _id_pb2.PayloadID
    data: bytes
    schema: str
    def __init__(self, id: _Optional[_Union[_id_pb2.PayloadID, _Mapping]] = ..., data: _Optional[bytes] = ..., schema: _Optional[str] = ...) -> None: ...

class PayloadMetadataEvent(_message.Message):
    __slots__ = ("id", "ts", "data", "source", "version")
    ID_FIELD_NUMBER: _ClassVar[int]
    TS_FIELD_NUMBER: _ClassVar[int]
    DATA_FIELD_NUMBER: _ClassVar[int]
    SOURCE_FIELD_NUMBER: _ClassVar[int]
    VERSION_FIELD_NUMBER: _ClassVar[int]
    id: _id_pb2.PayloadID
    ts: _timestamp_pb2.Timestamp
    data: bytes
    source: str
    version: str
    def __init__(self, id: _Optional[_Union[_id_pb2.PayloadID, _Mapping]] = ..., ts: _Optional[_Union[datetime.datetime, _timestamp_pb2.Timestamp, _Mapping]] = ..., data: _Optional[bytes] = ..., source: _Optional[str] = ..., version: _Optional[str] = ...) -> None: ...
