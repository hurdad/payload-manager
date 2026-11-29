import datetime

from google.protobuf import timestamp_pb2 as _timestamp_pb2
from payload.manager.core.v1 import id_pb2 as _id_pb2
from google.protobuf.internal import containers as _containers
from google.protobuf import descriptor as _descriptor
from google.protobuf import message as _message
from collections.abc import Iterable as _Iterable, Mapping as _Mapping
from typing import ClassVar as _ClassVar, Optional as _Optional, Union as _Union

DESCRIPTOR: _descriptor.FileDescriptor

class StreamID(_message.Message):
    __slots__ = ("name", "namespace")
    NAME_FIELD_NUMBER: _ClassVar[int]
    NAMESPACE_FIELD_NUMBER: _ClassVar[int]
    name: str
    namespace: str
    def __init__(self, name: _Optional[str] = ..., namespace: _Optional[str] = ...) -> None: ...

class StreamEntry(_message.Message):
    __slots__ = ("stream", "offset", "payload_id", "event_time", "append_time", "duration_ns", "tags")
    class TagsEntry(_message.Message):
        __slots__ = ("key", "value")
        KEY_FIELD_NUMBER: _ClassVar[int]
        VALUE_FIELD_NUMBER: _ClassVar[int]
        key: str
        value: str
        def __init__(self, key: _Optional[str] = ..., value: _Optional[str] = ...) -> None: ...
    STREAM_FIELD_NUMBER: _ClassVar[int]
    OFFSET_FIELD_NUMBER: _ClassVar[int]
    PAYLOAD_ID_FIELD_NUMBER: _ClassVar[int]
    EVENT_TIME_FIELD_NUMBER: _ClassVar[int]
    APPEND_TIME_FIELD_NUMBER: _ClassVar[int]
    DURATION_NS_FIELD_NUMBER: _ClassVar[int]
    TAGS_FIELD_NUMBER: _ClassVar[int]
    stream: StreamID
    offset: int
    payload_id: _id_pb2.PayloadID
    event_time: _timestamp_pb2.Timestamp
    append_time: _timestamp_pb2.Timestamp
    duration_ns: int
    tags: _containers.ScalarMap[str, str]
    def __init__(self, stream: _Optional[_Union[StreamID, _Mapping]] = ..., offset: _Optional[int] = ..., payload_id: _Optional[_Union[_id_pb2.PayloadID, _Mapping]] = ..., event_time: _Optional[_Union[datetime.datetime, _timestamp_pb2.Timestamp, _Mapping]] = ..., append_time: _Optional[_Union[datetime.datetime, _timestamp_pb2.Timestamp, _Mapping]] = ..., duration_ns: _Optional[int] = ..., tags: _Optional[_Mapping[str, str]] = ...) -> None: ...

class CreateStreamRequest(_message.Message):
    __slots__ = ("stream", "retention_max_entries", "retention_max_age_sec")
    STREAM_FIELD_NUMBER: _ClassVar[int]
    RETENTION_MAX_ENTRIES_FIELD_NUMBER: _ClassVar[int]
    RETENTION_MAX_AGE_SEC_FIELD_NUMBER: _ClassVar[int]
    stream: StreamID
    retention_max_entries: int
    retention_max_age_sec: int
    def __init__(self, stream: _Optional[_Union[StreamID, _Mapping]] = ..., retention_max_entries: _Optional[int] = ..., retention_max_age_sec: _Optional[int] = ...) -> None: ...

class DeleteStreamRequest(_message.Message):
    __slots__ = ("stream",)
    STREAM_FIELD_NUMBER: _ClassVar[int]
    stream: StreamID
    def __init__(self, stream: _Optional[_Union[StreamID, _Mapping]] = ...) -> None: ...

class AppendRequest(_message.Message):
    __slots__ = ("stream", "items")
    STREAM_FIELD_NUMBER: _ClassVar[int]
    ITEMS_FIELD_NUMBER: _ClassVar[int]
    stream: StreamID
    items: _containers.RepeatedCompositeFieldContainer[AppendItem]
    def __init__(self, stream: _Optional[_Union[StreamID, _Mapping]] = ..., items: _Optional[_Iterable[_Union[AppendItem, _Mapping]]] = ...) -> None: ...

class AppendItem(_message.Message):
    __slots__ = ("payload_id", "event_time", "duration_ns", "tags")
    class TagsEntry(_message.Message):
        __slots__ = ("key", "value")
        KEY_FIELD_NUMBER: _ClassVar[int]
        VALUE_FIELD_NUMBER: _ClassVar[int]
        key: str
        value: str
        def __init__(self, key: _Optional[str] = ..., value: _Optional[str] = ...) -> None: ...
    PAYLOAD_ID_FIELD_NUMBER: _ClassVar[int]
    EVENT_TIME_FIELD_NUMBER: _ClassVar[int]
    DURATION_NS_FIELD_NUMBER: _ClassVar[int]
    TAGS_FIELD_NUMBER: _ClassVar[int]
    payload_id: _id_pb2.PayloadID
    event_time: _timestamp_pb2.Timestamp
    duration_ns: int
    tags: _containers.ScalarMap[str, str]
    def __init__(self, payload_id: _Optional[_Union[_id_pb2.PayloadID, _Mapping]] = ..., event_time: _Optional[_Union[datetime.datetime, _timestamp_pb2.Timestamp, _Mapping]] = ..., duration_ns: _Optional[int] = ..., tags: _Optional[_Mapping[str, str]] = ...) -> None: ...

class AppendResponse(_message.Message):
    __slots__ = ("first_offset", "last_offset")
    FIRST_OFFSET_FIELD_NUMBER: _ClassVar[int]
    LAST_OFFSET_FIELD_NUMBER: _ClassVar[int]
    first_offset: int
    last_offset: int
    def __init__(self, first_offset: _Optional[int] = ..., last_offset: _Optional[int] = ...) -> None: ...

class ReadRequest(_message.Message):
    __slots__ = ("stream", "start_offset", "max_entries", "not_before")
    STREAM_FIELD_NUMBER: _ClassVar[int]
    START_OFFSET_FIELD_NUMBER: _ClassVar[int]
    MAX_ENTRIES_FIELD_NUMBER: _ClassVar[int]
    NOT_BEFORE_FIELD_NUMBER: _ClassVar[int]
    stream: StreamID
    start_offset: int
    max_entries: int
    not_before: _timestamp_pb2.Timestamp
    def __init__(self, stream: _Optional[_Union[StreamID, _Mapping]] = ..., start_offset: _Optional[int] = ..., max_entries: _Optional[int] = ..., not_before: _Optional[_Union[datetime.datetime, _timestamp_pb2.Timestamp, _Mapping]] = ...) -> None: ...

class ReadResponse(_message.Message):
    __slots__ = ("entries",)
    ENTRIES_FIELD_NUMBER: _ClassVar[int]
    entries: _containers.RepeatedCompositeFieldContainer[StreamEntry]
    def __init__(self, entries: _Optional[_Iterable[_Union[StreamEntry, _Mapping]]] = ...) -> None: ...

class SubscribeRequest(_message.Message):
    __slots__ = ("stream", "offset", "from_beginning", "from_latest", "max_inflight")
    STREAM_FIELD_NUMBER: _ClassVar[int]
    OFFSET_FIELD_NUMBER: _ClassVar[int]
    FROM_BEGINNING_FIELD_NUMBER: _ClassVar[int]
    FROM_LATEST_FIELD_NUMBER: _ClassVar[int]
    MAX_INFLIGHT_FIELD_NUMBER: _ClassVar[int]
    stream: StreamID
    offset: int
    from_beginning: bool
    from_latest: bool
    max_inflight: int
    def __init__(self, stream: _Optional[_Union[StreamID, _Mapping]] = ..., offset: _Optional[int] = ..., from_beginning: _Optional[bool] = ..., from_latest: _Optional[bool] = ..., max_inflight: _Optional[int] = ...) -> None: ...

class SubscribeResponse(_message.Message):
    __slots__ = ("entry",)
    ENTRY_FIELD_NUMBER: _ClassVar[int]
    entry: StreamEntry
    def __init__(self, entry: _Optional[_Union[StreamEntry, _Mapping]] = ...) -> None: ...

class CommitRequest(_message.Message):
    __slots__ = ("stream", "consumer_group", "offset")
    STREAM_FIELD_NUMBER: _ClassVar[int]
    CONSUMER_GROUP_FIELD_NUMBER: _ClassVar[int]
    OFFSET_FIELD_NUMBER: _ClassVar[int]
    stream: StreamID
    consumer_group: str
    offset: int
    def __init__(self, stream: _Optional[_Union[StreamID, _Mapping]] = ..., consumer_group: _Optional[str] = ..., offset: _Optional[int] = ...) -> None: ...

class GetCommittedRequest(_message.Message):
    __slots__ = ("stream", "consumer_group")
    STREAM_FIELD_NUMBER: _ClassVar[int]
    CONSUMER_GROUP_FIELD_NUMBER: _ClassVar[int]
    stream: StreamID
    consumer_group: str
    def __init__(self, stream: _Optional[_Union[StreamID, _Mapping]] = ..., consumer_group: _Optional[str] = ...) -> None: ...

class GetCommittedResponse(_message.Message):
    __slots__ = ("offset", "committed")
    OFFSET_FIELD_NUMBER: _ClassVar[int]
    COMMITTED_FIELD_NUMBER: _ClassVar[int]
    offset: int
    committed: bool
    def __init__(self, offset: _Optional[int] = ..., committed: _Optional[bool] = ...) -> None: ...

class GetRangeRequest(_message.Message):
    __slots__ = ("stream", "start_offset", "end_offset")
    STREAM_FIELD_NUMBER: _ClassVar[int]
    START_OFFSET_FIELD_NUMBER: _ClassVar[int]
    END_OFFSET_FIELD_NUMBER: _ClassVar[int]
    stream: StreamID
    start_offset: int
    end_offset: int
    def __init__(self, stream: _Optional[_Union[StreamID, _Mapping]] = ..., start_offset: _Optional[int] = ..., end_offset: _Optional[int] = ...) -> None: ...

class GetRangeResponse(_message.Message):
    __slots__ = ("entries",)
    ENTRIES_FIELD_NUMBER: _ClassVar[int]
    entries: _containers.RepeatedCompositeFieldContainer[StreamEntry]
    def __init__(self, entries: _Optional[_Iterable[_Union[StreamEntry, _Mapping]]] = ...) -> None: ...
