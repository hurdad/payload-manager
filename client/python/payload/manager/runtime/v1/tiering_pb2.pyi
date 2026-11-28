from payload.manager.core.v1 import placement_pb2 as _placement_pb2
from payload.manager.core.v1 import policy_pb2 as _policy_pb2
from payload.manager.core.v1 import types_pb2 as _types_pb2
from payload.manager.core.v1 import id_pb2 as _id_pb2
from google.protobuf.internal import containers as _containers
from google.protobuf import descriptor as _descriptor
from google.protobuf import message as _message
from collections.abc import Iterable as _Iterable, Mapping as _Mapping
from typing import ClassVar as _ClassVar, Optional as _Optional, Union as _Union

DESCRIPTOR: _descriptor.FileDescriptor

class PromoteRequest(_message.Message):
    __slots__ = ("id", "target_tier", "policy")
    ID_FIELD_NUMBER: _ClassVar[int]
    TARGET_TIER_FIELD_NUMBER: _ClassVar[int]
    POLICY_FIELD_NUMBER: _ClassVar[int]
    id: _id_pb2.PayloadID
    target_tier: _types_pb2.Tier
    policy: _policy_pb2.PromotionPolicy
    def __init__(self, id: _Optional[_Union[_id_pb2.PayloadID, _Mapping]] = ..., target_tier: _Optional[_Union[_types_pb2.Tier, str]] = ..., policy: _Optional[_Union[_policy_pb2.PromotionPolicy, str]] = ...) -> None: ...

class PromoteResponse(_message.Message):
    __slots__ = ("payload_descriptor",)
    PAYLOAD_DESCRIPTOR_FIELD_NUMBER: _ClassVar[int]
    payload_descriptor: _placement_pb2.PayloadDescriptor
    def __init__(self, payload_descriptor: _Optional[_Union[_placement_pb2.PayloadDescriptor, _Mapping]] = ...) -> None: ...

class SpillRequest(_message.Message):
    __slots__ = ("ids", "policy", "wait_for_leases", "fsync", "target_tier")
    IDS_FIELD_NUMBER: _ClassVar[int]
    POLICY_FIELD_NUMBER: _ClassVar[int]
    WAIT_FOR_LEASES_FIELD_NUMBER: _ClassVar[int]
    FSYNC_FIELD_NUMBER: _ClassVar[int]
    TARGET_TIER_FIELD_NUMBER: _ClassVar[int]
    ids: _containers.RepeatedCompositeFieldContainer[_id_pb2.PayloadID]
    policy: _policy_pb2.SpillPolicy
    wait_for_leases: bool
    fsync: bool
    target_tier: _types_pb2.Tier
    def __init__(self, ids: _Optional[_Iterable[_Union[_id_pb2.PayloadID, _Mapping]]] = ..., policy: _Optional[_Union[_policy_pb2.SpillPolicy, str]] = ..., wait_for_leases: _Optional[bool] = ..., fsync: _Optional[bool] = ..., target_tier: _Optional[_Union[_types_pb2.Tier, str]] = ...) -> None: ...

class SpillResponse(_message.Message):
    __slots__ = ("results",)
    class Result(_message.Message):
        __slots__ = ("id", "ok", "error_message", "payload_descriptor")
        ID_FIELD_NUMBER: _ClassVar[int]
        OK_FIELD_NUMBER: _ClassVar[int]
        ERROR_MESSAGE_FIELD_NUMBER: _ClassVar[int]
        PAYLOAD_DESCRIPTOR_FIELD_NUMBER: _ClassVar[int]
        id: _id_pb2.PayloadID
        ok: bool
        error_message: str
        payload_descriptor: _placement_pb2.PayloadDescriptor
        def __init__(self, id: _Optional[_Union[_id_pb2.PayloadID, _Mapping]] = ..., ok: _Optional[bool] = ..., error_message: _Optional[str] = ..., payload_descriptor: _Optional[_Union[_placement_pb2.PayloadDescriptor, _Mapping]] = ...) -> None: ...
    RESULTS_FIELD_NUMBER: _ClassVar[int]
    results: _containers.RepeatedCompositeFieldContainer[SpillResponse.Result]
    def __init__(self, results: _Optional[_Iterable[_Union[SpillResponse.Result, _Mapping]]] = ...) -> None: ...

class PrefetchRequest(_message.Message):
    __slots__ = ("id", "target_tier")
    ID_FIELD_NUMBER: _ClassVar[int]
    TARGET_TIER_FIELD_NUMBER: _ClassVar[int]
    id: _id_pb2.PayloadID
    target_tier: _types_pb2.Tier
    def __init__(self, id: _Optional[_Union[_id_pb2.PayloadID, _Mapping]] = ..., target_tier: _Optional[_Union[_types_pb2.Tier, str]] = ...) -> None: ...

class PinRequest(_message.Message):
    __slots__ = ("id", "duration_ms")
    ID_FIELD_NUMBER: _ClassVar[int]
    DURATION_MS_FIELD_NUMBER: _ClassVar[int]
    id: _id_pb2.PayloadID
    duration_ms: int
    def __init__(self, id: _Optional[_Union[_id_pb2.PayloadID, _Mapping]] = ..., duration_ms: _Optional[int] = ...) -> None: ...

class UnpinRequest(_message.Message):
    __slots__ = ("id",)
    ID_FIELD_NUMBER: _ClassVar[int]
    id: _id_pb2.PayloadID
    def __init__(self, id: _Optional[_Union[_id_pb2.PayloadID, _Mapping]] = ...) -> None: ...
