from payload.manager.core.v1 import types_pb2 as _types_pb2
from google.protobuf.internal import enum_type_wrapper as _enum_type_wrapper
from google.protobuf import descriptor as _descriptor
from google.protobuf import message as _message
from typing import ClassVar as _ClassVar, Optional as _Optional, Union as _Union

DESCRIPTOR: _descriptor.FileDescriptor

class PromotionPolicy(int, metaclass=_enum_type_wrapper.EnumTypeWrapper):
    __slots__ = ()
    PROMOTION_POLICY_UNSPECIFIED: _ClassVar[PromotionPolicy]
    PROMOTION_POLICY_BEST_EFFORT: _ClassVar[PromotionPolicy]
    PROMOTION_POLICY_BLOCKING: _ClassVar[PromotionPolicy]

class SpillPolicy(int, metaclass=_enum_type_wrapper.EnumTypeWrapper):
    __slots__ = ()
    SPILL_POLICY_UNSPECIFIED: _ClassVar[SpillPolicy]
    SPILL_POLICY_BEST_EFFORT: _ClassVar[SpillPolicy]
    SPILL_POLICY_BLOCKING: _ClassVar[SpillPolicy]

class MetadataUpdateMode(int, metaclass=_enum_type_wrapper.EnumTypeWrapper):
    __slots__ = ()
    METADATA_UPDATE_MODE_UNSPECIFIED: _ClassVar[MetadataUpdateMode]
    METADATA_UPDATE_MODE_MERGE: _ClassVar[MetadataUpdateMode]
    METADATA_UPDATE_MODE_REPLACE: _ClassVar[MetadataUpdateMode]
PROMOTION_POLICY_UNSPECIFIED: PromotionPolicy
PROMOTION_POLICY_BEST_EFFORT: PromotionPolicy
PROMOTION_POLICY_BLOCKING: PromotionPolicy
SPILL_POLICY_UNSPECIFIED: SpillPolicy
SPILL_POLICY_BEST_EFFORT: SpillPolicy
SPILL_POLICY_BLOCKING: SpillPolicy
METADATA_UPDATE_MODE_UNSPECIFIED: MetadataUpdateMode
METADATA_UPDATE_MODE_MERGE: MetadataUpdateMode
METADATA_UPDATE_MODE_REPLACE: MetadataUpdateMode

class EvictionPolicy(_message.Message):
    __slots__ = ("priority", "require_durable", "spill_target", "min_residency_tier")
    PRIORITY_FIELD_NUMBER: _ClassVar[int]
    REQUIRE_DURABLE_FIELD_NUMBER: _ClassVar[int]
    SPILL_TARGET_FIELD_NUMBER: _ClassVar[int]
    MIN_RESIDENCY_TIER_FIELD_NUMBER: _ClassVar[int]
    priority: _types_pb2.EvictionPriority
    require_durable: bool
    spill_target: _types_pb2.Tier
    min_residency_tier: _types_pb2.Tier
    def __init__(self, priority: _Optional[_Union[_types_pb2.EvictionPriority, str]] = ..., require_durable: _Optional[bool] = ..., spill_target: _Optional[_Union[_types_pb2.Tier, str]] = ..., min_residency_tier: _Optional[_Union[_types_pb2.Tier, str]] = ...) -> None: ...
