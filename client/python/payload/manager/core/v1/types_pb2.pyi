from google.protobuf.internal import enum_type_wrapper as _enum_type_wrapper
from google.protobuf import descriptor as _descriptor
from typing import ClassVar as _ClassVar

DESCRIPTOR: _descriptor.FileDescriptor

class Tier(int, metaclass=_enum_type_wrapper.EnumTypeWrapper):
    __slots__ = ()
    TIER_UNSPECIFIED: _ClassVar[Tier]
    TIER_GPU: _ClassVar[Tier]
    TIER_RAM: _ClassVar[Tier]
    TIER_DISK_HOT: _ClassVar[Tier]
    TIER_OBJECT: _ClassVar[Tier]
    TIER_VOID: _ClassVar[Tier]
    TIER_RAM_RING: _ClassVar[Tier]
    TIER_DISK_COLD: _ClassVar[Tier]

class PayloadState(int, metaclass=_enum_type_wrapper.EnumTypeWrapper):
    __slots__ = ()
    PAYLOAD_STATE_UNSPECIFIED: _ClassVar[PayloadState]
    PAYLOAD_STATE_ALLOCATED: _ClassVar[PayloadState]
    PAYLOAD_STATE_ACTIVE: _ClassVar[PayloadState]
    PAYLOAD_STATE_SPILLING: _ClassVar[PayloadState]
    PAYLOAD_STATE_DURABLE: _ClassVar[PayloadState]
    PAYLOAD_STATE_EVICTING: _ClassVar[PayloadState]
    PAYLOAD_STATE_DELETING: _ClassVar[PayloadState]
    PAYLOAD_STATE_EXPIRED: _ClassVar[PayloadState]
    PAYLOAD_STATE_DELETED: _ClassVar[PayloadState]

class EvictionPriority(int, metaclass=_enum_type_wrapper.EnumTypeWrapper):
    __slots__ = ()
    EVICTION_PRIORITY_UNSPECIFIED: _ClassVar[EvictionPriority]
    EVICTION_PRIORITY_LOW: _ClassVar[EvictionPriority]
    EVICTION_PRIORITY_NORMAL: _ClassVar[EvictionPriority]
    EVICTION_PRIORITY_HIGH: _ClassVar[EvictionPriority]
    EVICTION_PRIORITY_NEVER: _ClassVar[EvictionPriority]
TIER_UNSPECIFIED: Tier
TIER_GPU: Tier
TIER_RAM: Tier
TIER_DISK_HOT: Tier
TIER_OBJECT: Tier
TIER_VOID: Tier
TIER_RAM_RING: Tier
TIER_DISK_COLD: Tier
PAYLOAD_STATE_UNSPECIFIED: PayloadState
PAYLOAD_STATE_ALLOCATED: PayloadState
PAYLOAD_STATE_ACTIVE: PayloadState
PAYLOAD_STATE_SPILLING: PayloadState
PAYLOAD_STATE_DURABLE: PayloadState
PAYLOAD_STATE_EVICTING: PayloadState
PAYLOAD_STATE_DELETING: PayloadState
PAYLOAD_STATE_EXPIRED: PayloadState
PAYLOAD_STATE_DELETED: PayloadState
EVICTION_PRIORITY_UNSPECIFIED: EvictionPriority
EVICTION_PRIORITY_LOW: EvictionPriority
EVICTION_PRIORITY_NORMAL: EvictionPriority
EVICTION_PRIORITY_HIGH: EvictionPriority
EVICTION_PRIORITY_NEVER: EvictionPriority
