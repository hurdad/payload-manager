import datetime

from google.protobuf import timestamp_pb2 as _timestamp_pb2
from payload.manager.core.v1 import placement_pb2 as _placement_pb2
from payload.manager.core.v1 import policy_pb2 as _policy_pb2
from payload.manager.core.v1 import types_pb2 as _types_pb2
from payload.manager.core.v1 import id_pb2 as _id_pb2
from google.protobuf.internal import enum_type_wrapper as _enum_type_wrapper
from google.protobuf import descriptor as _descriptor
from google.protobuf import message as _message
from collections.abc import Mapping as _Mapping
from typing import ClassVar as _ClassVar, Optional as _Optional, Union as _Union

DESCRIPTOR: _descriptor.FileDescriptor

class LeaseMode(int, metaclass=_enum_type_wrapper.EnumTypeWrapper):
    __slots__ = ()
    LEASE_MODE_UNSPECIFIED: _ClassVar[LeaseMode]
    LEASE_MODE_READ: _ClassVar[LeaseMode]
LEASE_MODE_UNSPECIFIED: LeaseMode
LEASE_MODE_READ: LeaseMode

class ResolveSnapshotRequest(_message.Message):
    __slots__ = ("id",)
    ID_FIELD_NUMBER: _ClassVar[int]
    id: _id_pb2.PayloadID
    def __init__(self, id: _Optional[_Union[_id_pb2.PayloadID, _Mapping]] = ...) -> None: ...

class ResolveSnapshotResponse(_message.Message):
    __slots__ = ("payload_descriptor",)
    PAYLOAD_DESCRIPTOR_FIELD_NUMBER: _ClassVar[int]
    payload_descriptor: _placement_pb2.PayloadDescriptor
    def __init__(self, payload_descriptor: _Optional[_Union[_placement_pb2.PayloadDescriptor, _Mapping]] = ...) -> None: ...

class AcquireReadLeaseRequest(_message.Message):
    __slots__ = ("id", "min_tier", "promotion_policy", "min_lease_duration_ms", "mode")
    ID_FIELD_NUMBER: _ClassVar[int]
    MIN_TIER_FIELD_NUMBER: _ClassVar[int]
    PROMOTION_POLICY_FIELD_NUMBER: _ClassVar[int]
    MIN_LEASE_DURATION_MS_FIELD_NUMBER: _ClassVar[int]
    MODE_FIELD_NUMBER: _ClassVar[int]
    id: _id_pb2.PayloadID
    min_tier: _types_pb2.Tier
    promotion_policy: _policy_pb2.PromotionPolicy
    min_lease_duration_ms: int
    mode: LeaseMode
    def __init__(self, id: _Optional[_Union[_id_pb2.PayloadID, _Mapping]] = ..., min_tier: _Optional[_Union[_types_pb2.Tier, str]] = ..., promotion_policy: _Optional[_Union[_policy_pb2.PromotionPolicy, str]] = ..., min_lease_duration_ms: _Optional[int] = ..., mode: _Optional[_Union[LeaseMode, str]] = ...) -> None: ...

class AcquireReadLeaseResponse(_message.Message):
    __slots__ = ("payload_descriptor", "lease_id", "lease_expires_at")
    PAYLOAD_DESCRIPTOR_FIELD_NUMBER: _ClassVar[int]
    LEASE_ID_FIELD_NUMBER: _ClassVar[int]
    LEASE_EXPIRES_AT_FIELD_NUMBER: _ClassVar[int]
    payload_descriptor: _placement_pb2.PayloadDescriptor
    lease_id: _id_pb2.LeaseID
    lease_expires_at: _timestamp_pb2.Timestamp
    def __init__(self, payload_descriptor: _Optional[_Union[_placement_pb2.PayloadDescriptor, _Mapping]] = ..., lease_id: _Optional[_Union[_id_pb2.LeaseID, _Mapping]] = ..., lease_expires_at: _Optional[_Union[datetime.datetime, _timestamp_pb2.Timestamp, _Mapping]] = ...) -> None: ...

class ReleaseLeaseRequest(_message.Message):
    __slots__ = ("lease_id",)
    LEASE_ID_FIELD_NUMBER: _ClassVar[int]
    lease_id: _id_pb2.LeaseID
    def __init__(self, lease_id: _Optional[_Union[_id_pb2.LeaseID, _Mapping]] = ...) -> None: ...
