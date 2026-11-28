import datetime

from google.protobuf import timestamp_pb2 as _timestamp_pb2
from payload.manager.core.v1 import id_pb2 as _id_pb2
from payload.manager.catalog.v1 import metadata_pb2 as _metadata_pb2
from payload.manager.core.v1 import policy_pb2 as _policy_pb2
from google.protobuf import descriptor as _descriptor
from google.protobuf import message as _message
from collections.abc import Mapping as _Mapping
from typing import ClassVar as _ClassVar, Optional as _Optional, Union as _Union

DESCRIPTOR: _descriptor.FileDescriptor

class UpdatePayloadMetadataRequest(_message.Message):
    __slots__ = ("id", "mode", "metadata", "actor", "reason")
    ID_FIELD_NUMBER: _ClassVar[int]
    MODE_FIELD_NUMBER: _ClassVar[int]
    METADATA_FIELD_NUMBER: _ClassVar[int]
    ACTOR_FIELD_NUMBER: _ClassVar[int]
    REASON_FIELD_NUMBER: _ClassVar[int]
    id: _id_pb2.PayloadID
    mode: _policy_pb2.MetadataUpdateMode
    metadata: _metadata_pb2.PayloadMetadata
    actor: str
    reason: str
    def __init__(self, id: _Optional[_Union[_id_pb2.PayloadID, _Mapping]] = ..., mode: _Optional[_Union[_policy_pb2.MetadataUpdateMode, str]] = ..., metadata: _Optional[_Union[_metadata_pb2.PayloadMetadata, _Mapping]] = ..., actor: _Optional[str] = ..., reason: _Optional[str] = ...) -> None: ...

class UpdatePayloadMetadataResponse(_message.Message):
    __slots__ = ("id", "metadata", "updated_at")
    ID_FIELD_NUMBER: _ClassVar[int]
    METADATA_FIELD_NUMBER: _ClassVar[int]
    UPDATED_AT_FIELD_NUMBER: _ClassVar[int]
    id: _id_pb2.PayloadID
    metadata: _metadata_pb2.PayloadMetadata
    updated_at: _timestamp_pb2.Timestamp
    def __init__(self, id: _Optional[_Union[_id_pb2.PayloadID, _Mapping]] = ..., metadata: _Optional[_Union[_metadata_pb2.PayloadMetadata, _Mapping]] = ..., updated_at: _Optional[_Union[datetime.datetime, _timestamp_pb2.Timestamp, _Mapping]] = ...) -> None: ...

class AppendPayloadMetadataEventRequest(_message.Message):
    __slots__ = ("id", "metadata", "source", "version")
    ID_FIELD_NUMBER: _ClassVar[int]
    METADATA_FIELD_NUMBER: _ClassVar[int]
    SOURCE_FIELD_NUMBER: _ClassVar[int]
    VERSION_FIELD_NUMBER: _ClassVar[int]
    id: _id_pb2.PayloadID
    metadata: _metadata_pb2.PayloadMetadata
    source: str
    version: str
    def __init__(self, id: _Optional[_Union[_id_pb2.PayloadID, _Mapping]] = ..., metadata: _Optional[_Union[_metadata_pb2.PayloadMetadata, _Mapping]] = ..., source: _Optional[str] = ..., version: _Optional[str] = ...) -> None: ...

class AppendPayloadMetadataEventResponse(_message.Message):
    __slots__ = ("id", "event_time")
    ID_FIELD_NUMBER: _ClassVar[int]
    EVENT_TIME_FIELD_NUMBER: _ClassVar[int]
    id: _id_pb2.PayloadID
    event_time: _timestamp_pb2.Timestamp
    def __init__(self, id: _Optional[_Union[_id_pb2.PayloadID, _Mapping]] = ..., event_time: _Optional[_Union[datetime.datetime, _timestamp_pb2.Timestamp, _Mapping]] = ...) -> None: ...
