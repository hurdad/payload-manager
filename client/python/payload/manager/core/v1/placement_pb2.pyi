import datetime

from google.protobuf import timestamp_pb2 as _timestamp_pb2
from payload.manager.core.v1 import types_pb2 as _types_pb2
from payload.manager.core.v1 import policy_pb2 as _policy_pb2
from payload.manager.core.v1 import id_pb2 as _id_pb2
from google.protobuf.internal import containers as _containers
from google.protobuf import descriptor as _descriptor
from google.protobuf import message as _message
from collections.abc import Mapping as _Mapping
from typing import ClassVar as _ClassVar, Optional as _Optional, Union as _Union

DESCRIPTOR: _descriptor.FileDescriptor

class GpuLocation(_message.Message):
    __slots__ = ("device_id", "ipc_handle", "length_bytes")
    DEVICE_ID_FIELD_NUMBER: _ClassVar[int]
    IPC_HANDLE_FIELD_NUMBER: _ClassVar[int]
    LENGTH_BYTES_FIELD_NUMBER: _ClassVar[int]
    device_id: int
    ipc_handle: bytes
    length_bytes: int
    def __init__(self, device_id: _Optional[int] = ..., ipc_handle: _Optional[bytes] = ..., length_bytes: _Optional[int] = ...) -> None: ...

class RamLocation(_message.Message):
    __slots__ = ("shm_name", "slab_id", "block_index", "length_bytes")
    SHM_NAME_FIELD_NUMBER: _ClassVar[int]
    SLAB_ID_FIELD_NUMBER: _ClassVar[int]
    BLOCK_INDEX_FIELD_NUMBER: _ClassVar[int]
    LENGTH_BYTES_FIELD_NUMBER: _ClassVar[int]
    shm_name: str
    slab_id: int
    block_index: int
    length_bytes: int
    def __init__(self, shm_name: _Optional[str] = ..., slab_id: _Optional[int] = ..., block_index: _Optional[int] = ..., length_bytes: _Optional[int] = ...) -> None: ...

class DiskLocation(_message.Message):
    __slots__ = ("path", "offset_bytes", "length_bytes")
    PATH_FIELD_NUMBER: _ClassVar[int]
    OFFSET_BYTES_FIELD_NUMBER: _ClassVar[int]
    LENGTH_BYTES_FIELD_NUMBER: _ClassVar[int]
    path: str
    offset_bytes: int
    length_bytes: int
    def __init__(self, path: _Optional[str] = ..., offset_bytes: _Optional[int] = ..., length_bytes: _Optional[int] = ...) -> None: ...

class PayloadDescriptor(_message.Message):
    __slots__ = ("payload_id", "tier", "state", "gpu", "ram", "disk", "version", "created_at", "expires_at", "eviction_policy", "labels")
    class LabelsEntry(_message.Message):
        __slots__ = ("key", "value")
        KEY_FIELD_NUMBER: _ClassVar[int]
        VALUE_FIELD_NUMBER: _ClassVar[int]
        key: str
        value: str
        def __init__(self, key: _Optional[str] = ..., value: _Optional[str] = ...) -> None: ...
    PAYLOAD_ID_FIELD_NUMBER: _ClassVar[int]
    TIER_FIELD_NUMBER: _ClassVar[int]
    STATE_FIELD_NUMBER: _ClassVar[int]
    GPU_FIELD_NUMBER: _ClassVar[int]
    RAM_FIELD_NUMBER: _ClassVar[int]
    DISK_FIELD_NUMBER: _ClassVar[int]
    VERSION_FIELD_NUMBER: _ClassVar[int]
    CREATED_AT_FIELD_NUMBER: _ClassVar[int]
    EXPIRES_AT_FIELD_NUMBER: _ClassVar[int]
    EVICTION_POLICY_FIELD_NUMBER: _ClassVar[int]
    LABELS_FIELD_NUMBER: _ClassVar[int]
    payload_id: _id_pb2.PayloadID
    tier: _types_pb2.Tier
    state: _types_pb2.PayloadState
    gpu: GpuLocation
    ram: RamLocation
    disk: DiskLocation
    version: int
    created_at: _timestamp_pb2.Timestamp
    expires_at: _timestamp_pb2.Timestamp
    eviction_policy: _policy_pb2.EvictionPolicy
    labels: _containers.ScalarMap[str, str]
    def __init__(self, payload_id: _Optional[_Union[_id_pb2.PayloadID, _Mapping]] = ..., tier: _Optional[_Union[_types_pb2.Tier, str]] = ..., state: _Optional[_Union[_types_pb2.PayloadState, str]] = ..., gpu: _Optional[_Union[GpuLocation, _Mapping]] = ..., ram: _Optional[_Union[RamLocation, _Mapping]] = ..., disk: _Optional[_Union[DiskLocation, _Mapping]] = ..., version: _Optional[int] = ..., created_at: _Optional[_Union[datetime.datetime, _timestamp_pb2.Timestamp, _Mapping]] = ..., expires_at: _Optional[_Union[datetime.datetime, _timestamp_pb2.Timestamp, _Mapping]] = ..., eviction_policy: _Optional[_Union[_policy_pb2.EvictionPolicy, _Mapping]] = ..., labels: _Optional[_Mapping[str, str]] = ...) -> None: ...
