import datetime

from google.protobuf import timestamp_pb2 as _timestamp_pb2
from payload.manager.core.v1 import types_pb2 as _types_pb2
from google.protobuf.internal import containers as _containers
from google.protobuf import descriptor as _descriptor
from google.protobuf import message as _message
from collections.abc import Iterable as _Iterable, Mapping as _Mapping
from typing import ClassVar as _ClassVar, Optional as _Optional, Union as _Union

DESCRIPTOR: _descriptor.FileDescriptor

class AcquireRingSlotRequest(_message.Message):
    __slots__ = ("ring_id",)
    RING_ID_FIELD_NUMBER: _ClassVar[int]
    ring_id: str
    def __init__(self, ring_id: _Optional[str] = ...) -> None: ...

class AcquireRingSlotResponse(_message.Message):
    __slots__ = ("slot_idx", "generation", "shm_name", "capacity_bytes")
    SLOT_IDX_FIELD_NUMBER: _ClassVar[int]
    GENERATION_FIELD_NUMBER: _ClassVar[int]
    SHM_NAME_FIELD_NUMBER: _ClassVar[int]
    CAPACITY_BYTES_FIELD_NUMBER: _ClassVar[int]
    slot_idx: int
    generation: int
    shm_name: str
    capacity_bytes: int
    def __init__(self, slot_idx: _Optional[int] = ..., generation: _Optional[int] = ..., shm_name: _Optional[str] = ..., capacity_bytes: _Optional[int] = ...) -> None: ...

class CommitRingSlotRequest(_message.Message):
    __slots__ = ("ring_id", "slot_idx", "generation", "size_bytes")
    RING_ID_FIELD_NUMBER: _ClassVar[int]
    SLOT_IDX_FIELD_NUMBER: _ClassVar[int]
    GENERATION_FIELD_NUMBER: _ClassVar[int]
    SIZE_BYTES_FIELD_NUMBER: _ClassVar[int]
    ring_id: str
    slot_idx: int
    generation: int
    size_bytes: int
    def __init__(self, ring_id: _Optional[str] = ..., slot_idx: _Optional[int] = ..., generation: _Optional[int] = ..., size_bytes: _Optional[int] = ...) -> None: ...

class CommitRingSlotResponse(_message.Message):
    __slots__ = ("committed_at",)
    COMMITTED_AT_FIELD_NUMBER: _ClassVar[int]
    committed_at: _timestamp_pb2.Timestamp
    def __init__(self, committed_at: _Optional[_Union[datetime.datetime, _timestamp_pb2.Timestamp, _Mapping]] = ...) -> None: ...

class MapRingRequest(_message.Message):
    __slots__ = ("ring_id",)
    RING_ID_FIELD_NUMBER: _ClassVar[int]
    ring_id: str
    def __init__(self, ring_id: _Optional[str] = ...) -> None: ...

class MapRingResponse(_message.Message):
    __slots__ = ("n_slots", "slot_capacity_bytes", "slot_shm_names", "backing_tier")
    N_SLOTS_FIELD_NUMBER: _ClassVar[int]
    SLOT_CAPACITY_BYTES_FIELD_NUMBER: _ClassVar[int]
    SLOT_SHM_NAMES_FIELD_NUMBER: _ClassVar[int]
    BACKING_TIER_FIELD_NUMBER: _ClassVar[int]
    n_slots: int
    slot_capacity_bytes: int
    slot_shm_names: _containers.RepeatedScalarFieldContainer[str]
    backing_tier: _types_pb2.Tier
    def __init__(self, n_slots: _Optional[int] = ..., slot_capacity_bytes: _Optional[int] = ..., slot_shm_names: _Optional[_Iterable[str]] = ..., backing_tier: _Optional[_Union[_types_pb2.Tier, str]] = ...) -> None: ...

class LeaseRingSlotRequest(_message.Message):
    __slots__ = ("ring_id", "slot_idx", "generation")
    RING_ID_FIELD_NUMBER: _ClassVar[int]
    SLOT_IDX_FIELD_NUMBER: _ClassVar[int]
    GENERATION_FIELD_NUMBER: _ClassVar[int]
    ring_id: str
    slot_idx: int
    generation: int
    def __init__(self, ring_id: _Optional[str] = ..., slot_idx: _Optional[int] = ..., generation: _Optional[int] = ...) -> None: ...

class LeaseRingSlotResponse(_message.Message):
    __slots__ = ("lease_id", "slot_idx", "generation")
    LEASE_ID_FIELD_NUMBER: _ClassVar[int]
    SLOT_IDX_FIELD_NUMBER: _ClassVar[int]
    GENERATION_FIELD_NUMBER: _ClassVar[int]
    lease_id: bytes
    slot_idx: int
    generation: int
    def __init__(self, lease_id: _Optional[bytes] = ..., slot_idx: _Optional[int] = ..., generation: _Optional[int] = ...) -> None: ...

class ReleaseRingSlotRequest(_message.Message):
    __slots__ = ("lease_id",)
    LEASE_ID_FIELD_NUMBER: _ClassVar[int]
    lease_id: bytes
    def __init__(self, lease_id: _Optional[bytes] = ...) -> None: ...
