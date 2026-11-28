from google.protobuf.internal import enum_type_wrapper as _enum_type_wrapper
from google.protobuf import descriptor as _descriptor
from google.protobuf import message as _message
from typing import ClassVar as _ClassVar, Optional as _Optional

DESCRIPTOR: _descriptor.FileDescriptor

class RingExhaustionPolicy(int, metaclass=_enum_type_wrapper.EnumTypeWrapper):
    __slots__ = ()
    RING_EXHAUSTION_POLICY_UNSPECIFIED: _ClassVar[RingExhaustionPolicy]
    RING_EXHAUSTION_POLICY_DROP_NEW: _ClassVar[RingExhaustionPolicy]
    RING_EXHAUSTION_POLICY_BLOCK: _ClassVar[RingExhaustionPolicy]
RING_EXHAUSTION_POLICY_UNSPECIFIED: RingExhaustionPolicy
RING_EXHAUSTION_POLICY_DROP_NEW: RingExhaustionPolicy
RING_EXHAUSTION_POLICY_BLOCK: RingExhaustionPolicy

class RingSlotRef(_message.Message):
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
