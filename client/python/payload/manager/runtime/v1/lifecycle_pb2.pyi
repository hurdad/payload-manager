from payload.manager.core.v1 import placement_pb2 as _placement_pb2
from payload.manager.core.v1 import id_pb2 as _id_pb2
from payload.manager.core.v1 import types_pb2 as _types_pb2
from payload.manager.core.v1 import policy_pb2 as _policy_pb2
from google.protobuf.internal import containers as _containers
from google.protobuf import descriptor as _descriptor
from google.protobuf import message as _message
from collections.abc import Iterable as _Iterable, Mapping as _Mapping
from typing import ClassVar as _ClassVar, Optional as _Optional, Union as _Union

DESCRIPTOR: _descriptor.FileDescriptor

class AllocatePayloadRequest(_message.Message):
    __slots__ = ("size_bytes", "preferred_tier", "ttl_ms", "no_evict", "eviction_policy", "labels")
    class LabelsEntry(_message.Message):
        __slots__ = ("key", "value")
        KEY_FIELD_NUMBER: _ClassVar[int]
        VALUE_FIELD_NUMBER: _ClassVar[int]
        key: str
        value: str
        def __init__(self, key: _Optional[str] = ..., value: _Optional[str] = ...) -> None: ...
    SIZE_BYTES_FIELD_NUMBER: _ClassVar[int]
    PREFERRED_TIER_FIELD_NUMBER: _ClassVar[int]
    TTL_MS_FIELD_NUMBER: _ClassVar[int]
    NO_EVICT_FIELD_NUMBER: _ClassVar[int]
    EVICTION_POLICY_FIELD_NUMBER: _ClassVar[int]
    LABELS_FIELD_NUMBER: _ClassVar[int]
    size_bytes: int
    preferred_tier: _types_pb2.Tier
    ttl_ms: int
    no_evict: bool
    eviction_policy: _policy_pb2.EvictionPolicy
    labels: _containers.ScalarMap[str, str]
    def __init__(self, size_bytes: _Optional[int] = ..., preferred_tier: _Optional[_Union[_types_pb2.Tier, str]] = ..., ttl_ms: _Optional[int] = ..., no_evict: _Optional[bool] = ..., eviction_policy: _Optional[_Union[_policy_pb2.EvictionPolicy, _Mapping]] = ..., labels: _Optional[_Mapping[str, str]] = ...) -> None: ...

class AllocatePayloadResponse(_message.Message):
    __slots__ = ("payload_descriptor", "object_upload_path")
    PAYLOAD_DESCRIPTOR_FIELD_NUMBER: _ClassVar[int]
    OBJECT_UPLOAD_PATH_FIELD_NUMBER: _ClassVar[int]
    payload_descriptor: _placement_pb2.PayloadDescriptor
    object_upload_path: str
    def __init__(self, payload_descriptor: _Optional[_Union[_placement_pb2.PayloadDescriptor, _Mapping]] = ..., object_upload_path: _Optional[str] = ...) -> None: ...

class ImportPayloadRequest(_message.Message):
    __slots__ = ("id", "size_bytes")
    ID_FIELD_NUMBER: _ClassVar[int]
    SIZE_BYTES_FIELD_NUMBER: _ClassVar[int]
    id: _id_pb2.PayloadID
    size_bytes: int
    def __init__(self, id: _Optional[_Union[_id_pb2.PayloadID, _Mapping]] = ..., size_bytes: _Optional[int] = ...) -> None: ...

class ImportPayloadResponse(_message.Message):
    __slots__ = ()
    def __init__(self) -> None: ...

class CommitPayloadRequest(_message.Message):
    __slots__ = ("id",)
    ID_FIELD_NUMBER: _ClassVar[int]
    id: _id_pb2.PayloadID
    def __init__(self, id: _Optional[_Union[_id_pb2.PayloadID, _Mapping]] = ...) -> None: ...

class CommitPayloadResponse(_message.Message):
    __slots__ = ("payload_descriptor",)
    PAYLOAD_DESCRIPTOR_FIELD_NUMBER: _ClassVar[int]
    payload_descriptor: _placement_pb2.PayloadDescriptor
    def __init__(self, payload_descriptor: _Optional[_Union[_placement_pb2.PayloadDescriptor, _Mapping]] = ...) -> None: ...

class DeleteRequest(_message.Message):
    __slots__ = ("id", "force")
    ID_FIELD_NUMBER: _ClassVar[int]
    FORCE_FIELD_NUMBER: _ClassVar[int]
    id: _id_pb2.PayloadID
    force: bool
    def __init__(self, id: _Optional[_Union[_id_pb2.PayloadID, _Mapping]] = ..., force: _Optional[bool] = ...) -> None: ...

class PayloadSummary(_message.Message):
    __slots__ = ("id", "tier", "state", "size_bytes", "created_at_ms", "expires_at_ms", "active_leases", "labels", "pinned")
    class LabelsEntry(_message.Message):
        __slots__ = ("key", "value")
        KEY_FIELD_NUMBER: _ClassVar[int]
        VALUE_FIELD_NUMBER: _ClassVar[int]
        key: str
        value: str
        def __init__(self, key: _Optional[str] = ..., value: _Optional[str] = ...) -> None: ...
    ID_FIELD_NUMBER: _ClassVar[int]
    TIER_FIELD_NUMBER: _ClassVar[int]
    STATE_FIELD_NUMBER: _ClassVar[int]
    SIZE_BYTES_FIELD_NUMBER: _ClassVar[int]
    CREATED_AT_MS_FIELD_NUMBER: _ClassVar[int]
    EXPIRES_AT_MS_FIELD_NUMBER: _ClassVar[int]
    ACTIVE_LEASES_FIELD_NUMBER: _ClassVar[int]
    LABELS_FIELD_NUMBER: _ClassVar[int]
    PINNED_FIELD_NUMBER: _ClassVar[int]
    id: _id_pb2.PayloadID
    tier: _types_pb2.Tier
    state: _types_pb2.PayloadState
    size_bytes: int
    created_at_ms: int
    expires_at_ms: int
    active_leases: int
    labels: _containers.ScalarMap[str, str]
    pinned: bool
    def __init__(self, id: _Optional[_Union[_id_pb2.PayloadID, _Mapping]] = ..., tier: _Optional[_Union[_types_pb2.Tier, str]] = ..., state: _Optional[_Union[_types_pb2.PayloadState, str]] = ..., size_bytes: _Optional[int] = ..., created_at_ms: _Optional[int] = ..., expires_at_ms: _Optional[int] = ..., active_leases: _Optional[int] = ..., labels: _Optional[_Mapping[str, str]] = ..., pinned: _Optional[bool] = ...) -> None: ...

class ListPayloadsRequest(_message.Message):
    __slots__ = ("tier_filter", "page_size", "page_token", "label_selector")
    class LabelSelectorEntry(_message.Message):
        __slots__ = ("key", "value")
        KEY_FIELD_NUMBER: _ClassVar[int]
        VALUE_FIELD_NUMBER: _ClassVar[int]
        key: str
        value: str
        def __init__(self, key: _Optional[str] = ..., value: _Optional[str] = ...) -> None: ...
    TIER_FILTER_FIELD_NUMBER: _ClassVar[int]
    PAGE_SIZE_FIELD_NUMBER: _ClassVar[int]
    PAGE_TOKEN_FIELD_NUMBER: _ClassVar[int]
    LABEL_SELECTOR_FIELD_NUMBER: _ClassVar[int]
    tier_filter: _types_pb2.Tier
    page_size: int
    page_token: str
    label_selector: _containers.ScalarMap[str, str]
    def __init__(self, tier_filter: _Optional[_Union[_types_pb2.Tier, str]] = ..., page_size: _Optional[int] = ..., page_token: _Optional[str] = ..., label_selector: _Optional[_Mapping[str, str]] = ...) -> None: ...

class ListPayloadsResponse(_message.Message):
    __slots__ = ("payloads", "next_page_token", "total_count")
    PAYLOADS_FIELD_NUMBER: _ClassVar[int]
    NEXT_PAGE_TOKEN_FIELD_NUMBER: _ClassVar[int]
    TOTAL_COUNT_FIELD_NUMBER: _ClassVar[int]
    payloads: _containers.RepeatedCompositeFieldContainer[PayloadSummary]
    next_page_token: str
    total_count: int
    def __init__(self, payloads: _Optional[_Iterable[_Union[PayloadSummary, _Mapping]]] = ..., next_page_token: _Optional[str] = ..., total_count: _Optional[int] = ...) -> None: ...

class UpdatePayloadLabelsRequest(_message.Message):
    __slots__ = ("id", "set", "remove")
    class SetEntry(_message.Message):
        __slots__ = ("key", "value")
        KEY_FIELD_NUMBER: _ClassVar[int]
        VALUE_FIELD_NUMBER: _ClassVar[int]
        key: str
        value: str
        def __init__(self, key: _Optional[str] = ..., value: _Optional[str] = ...) -> None: ...
    ID_FIELD_NUMBER: _ClassVar[int]
    SET_FIELD_NUMBER: _ClassVar[int]
    REMOVE_FIELD_NUMBER: _ClassVar[int]
    id: _id_pb2.PayloadID
    set: _containers.ScalarMap[str, str]
    remove: _containers.RepeatedScalarFieldContainer[str]
    def __init__(self, id: _Optional[_Union[_id_pb2.PayloadID, _Mapping]] = ..., set: _Optional[_Mapping[str, str]] = ..., remove: _Optional[_Iterable[str]] = ...) -> None: ...

class UpdatePayloadLabelsResponse(_message.Message):
    __slots__ = ("id", "labels")
    class LabelsEntry(_message.Message):
        __slots__ = ("key", "value")
        KEY_FIELD_NUMBER: _ClassVar[int]
        VALUE_FIELD_NUMBER: _ClassVar[int]
        key: str
        value: str
        def __init__(self, key: _Optional[str] = ..., value: _Optional[str] = ...) -> None: ...
    ID_FIELD_NUMBER: _ClassVar[int]
    LABELS_FIELD_NUMBER: _ClassVar[int]
    id: _id_pb2.PayloadID
    labels: _containers.ScalarMap[str, str]
    def __init__(self, id: _Optional[_Union[_id_pb2.PayloadID, _Mapping]] = ..., labels: _Optional[_Mapping[str, str]] = ...) -> None: ...
