from google.protobuf.internal import containers as _containers
from google.protobuf import descriptor as _descriptor
from google.protobuf import message as _message
from collections.abc import Iterable as _Iterable, Mapping as _Mapping
from typing import ClassVar as _ClassVar, Optional as _Optional, Union as _Union

DESCRIPTOR: _descriptor.FileDescriptor

class StatsRequest(_message.Message):
    __slots__ = ()
    def __init__(self) -> None: ...

class RingStats(_message.Message):
    __slots__ = ("ring_id", "slots_total", "slots_available", "slots_writing", "slots_leased", "leases_active", "slots_reclaimed", "slot_capacity_bytes")
    RING_ID_FIELD_NUMBER: _ClassVar[int]
    SLOTS_TOTAL_FIELD_NUMBER: _ClassVar[int]
    SLOTS_AVAILABLE_FIELD_NUMBER: _ClassVar[int]
    SLOTS_WRITING_FIELD_NUMBER: _ClassVar[int]
    SLOTS_LEASED_FIELD_NUMBER: _ClassVar[int]
    LEASES_ACTIVE_FIELD_NUMBER: _ClassVar[int]
    SLOTS_RECLAIMED_FIELD_NUMBER: _ClassVar[int]
    SLOT_CAPACITY_BYTES_FIELD_NUMBER: _ClassVar[int]
    ring_id: str
    slots_total: int
    slots_available: int
    slots_writing: int
    slots_leased: int
    leases_active: int
    slots_reclaimed: int
    slot_capacity_bytes: int
    def __init__(self, ring_id: _Optional[str] = ..., slots_total: _Optional[int] = ..., slots_available: _Optional[int] = ..., slots_writing: _Optional[int] = ..., slots_leased: _Optional[int] = ..., leases_active: _Optional[int] = ..., slots_reclaimed: _Optional[int] = ..., slot_capacity_bytes: _Optional[int] = ...) -> None: ...

class StatsResponse(_message.Message):
    __slots__ = ("payloads_gpu", "payloads_ram", "payloads_disk_hot", "payloads_object", "bytes_gpu", "bytes_ram", "bytes_disk_hot", "bytes_object", "rings", "payloads_disk_cold", "bytes_disk_cold")
    PAYLOADS_GPU_FIELD_NUMBER: _ClassVar[int]
    PAYLOADS_RAM_FIELD_NUMBER: _ClassVar[int]
    PAYLOADS_DISK_HOT_FIELD_NUMBER: _ClassVar[int]
    PAYLOADS_OBJECT_FIELD_NUMBER: _ClassVar[int]
    BYTES_GPU_FIELD_NUMBER: _ClassVar[int]
    BYTES_RAM_FIELD_NUMBER: _ClassVar[int]
    BYTES_DISK_HOT_FIELD_NUMBER: _ClassVar[int]
    BYTES_OBJECT_FIELD_NUMBER: _ClassVar[int]
    RINGS_FIELD_NUMBER: _ClassVar[int]
    PAYLOADS_DISK_COLD_FIELD_NUMBER: _ClassVar[int]
    BYTES_DISK_COLD_FIELD_NUMBER: _ClassVar[int]
    payloads_gpu: int
    payloads_ram: int
    payloads_disk_hot: int
    payloads_object: int
    bytes_gpu: int
    bytes_ram: int
    bytes_disk_hot: int
    bytes_object: int
    rings: _containers.RepeatedCompositeFieldContainer[RingStats]
    payloads_disk_cold: int
    bytes_disk_cold: int
    def __init__(self, payloads_gpu: _Optional[int] = ..., payloads_ram: _Optional[int] = ..., payloads_disk_hot: _Optional[int] = ..., payloads_object: _Optional[int] = ..., bytes_gpu: _Optional[int] = ..., bytes_ram: _Optional[int] = ..., bytes_disk_hot: _Optional[int] = ..., bytes_object: _Optional[int] = ..., rings: _Optional[_Iterable[_Union[RingStats, _Mapping]]] = ..., payloads_disk_cold: _Optional[int] = ..., bytes_disk_cold: _Optional[int] = ...) -> None: ...
