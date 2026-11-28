import datetime

from google.protobuf import timestamp_pb2 as _timestamp_pb2
from payload.manager.core.v1 import id_pb2 as _id_pb2
from payload.manager.catalog.v1 import lineage_pb2 as _lineage_pb2
from payload.manager.core.v1 import placement_pb2 as _placement_pb2
from google.protobuf.internal import containers as _containers
from google.protobuf.internal import enum_type_wrapper as _enum_type_wrapper
from google.protobuf import descriptor as _descriptor
from google.protobuf import message as _message
from collections.abc import Iterable as _Iterable, Mapping as _Mapping
from typing import ClassVar as _ClassVar, Optional as _Optional, Union as _Union

DESCRIPTOR: _descriptor.FileDescriptor

class LineageType(int, metaclass=_enum_type_wrapper.EnumTypeWrapper):
    __slots__ = ()
    LINEAGE_UNKNOWN: _ClassVar[LineageType]
    LINEAGE_DERIVED: _ClassVar[LineageType]
    LINEAGE_SPLIT: _ClassVar[LineageType]
    LINEAGE_MERGED: _ClassVar[LineageType]
    LINEAGE_TRANSFORMED: _ClassVar[LineageType]
    LINEAGE_IMPORTED: _ClassVar[LineageType]

class HashAlgorithm(int, metaclass=_enum_type_wrapper.EnumTypeWrapper):
    __slots__ = ()
    HASH_UNKNOWN: _ClassVar[HashAlgorithm]
    HASH_XXH3_64: _ClassVar[HashAlgorithm]
    HASH_XXH3_128: _ClassVar[HashAlgorithm]
    HASH_SHA256: _ClassVar[HashAlgorithm]

class CompressionType(int, metaclass=_enum_type_wrapper.EnumTypeWrapper):
    __slots__ = ()
    COMPRESSION_NONE: _ClassVar[CompressionType]
    COMPRESSION_ZSTD: _ClassVar[CompressionType]
    COMPRESSION_LZ4: _ClassVar[CompressionType]
    COMPRESSION_GZIP: _ClassVar[CompressionType]
    COMPRESSION_BROTLI: _ClassVar[CompressionType]
    COMPRESSION_BZ2: _ClassVar[CompressionType]
LINEAGE_UNKNOWN: LineageType
LINEAGE_DERIVED: LineageType
LINEAGE_SPLIT: LineageType
LINEAGE_MERGED: LineageType
LINEAGE_TRANSFORMED: LineageType
LINEAGE_IMPORTED: LineageType
HASH_UNKNOWN: HashAlgorithm
HASH_XXH3_64: HashAlgorithm
HASH_XXH3_128: HashAlgorithm
HASH_SHA256: HashAlgorithm
COMPRESSION_NONE: CompressionType
COMPRESSION_ZSTD: CompressionType
COMPRESSION_LZ4: CompressionType
COMPRESSION_GZIP: CompressionType
COMPRESSION_BROTLI: CompressionType
COMPRESSION_BZ2: CompressionType

class PayloadArchiveMetadata(_message.Message):
    __slots__ = ("uuid", "metadata_version", "created_at", "archived_at", "dataset", "producer", "payload_descriptor", "lineage", "integrity", "compression", "statistics", "tags", "reserved_extension")
    class TagsEntry(_message.Message):
        __slots__ = ("key", "value")
        KEY_FIELD_NUMBER: _ClassVar[int]
        VALUE_FIELD_NUMBER: _ClassVar[int]
        key: str
        value: str
        def __init__(self, key: _Optional[str] = ..., value: _Optional[str] = ...) -> None: ...
    UUID_FIELD_NUMBER: _ClassVar[int]
    METADATA_VERSION_FIELD_NUMBER: _ClassVar[int]
    CREATED_AT_FIELD_NUMBER: _ClassVar[int]
    ARCHIVED_AT_FIELD_NUMBER: _ClassVar[int]
    DATASET_FIELD_NUMBER: _ClassVar[int]
    PRODUCER_FIELD_NUMBER: _ClassVar[int]
    PAYLOAD_DESCRIPTOR_FIELD_NUMBER: _ClassVar[int]
    LINEAGE_FIELD_NUMBER: _ClassVar[int]
    INTEGRITY_FIELD_NUMBER: _ClassVar[int]
    COMPRESSION_FIELD_NUMBER: _ClassVar[int]
    STATISTICS_FIELD_NUMBER: _ClassVar[int]
    TAGS_FIELD_NUMBER: _ClassVar[int]
    RESERVED_EXTENSION_FIELD_NUMBER: _ClassVar[int]
    uuid: _id_pb2.PayloadID
    metadata_version: int
    created_at: _timestamp_pb2.Timestamp
    archived_at: _timestamp_pb2.Timestamp
    dataset: str
    producer: str
    payload_descriptor: _placement_pb2.PayloadDescriptor
    lineage: _containers.RepeatedCompositeFieldContainer[_lineage_pb2.LineageEdge]
    integrity: Integrity
    compression: Compression
    statistics: PayloadStatistics
    tags: _containers.ScalarMap[str, str]
    reserved_extension: bytes
    def __init__(self, uuid: _Optional[_Union[_id_pb2.PayloadID, _Mapping]] = ..., metadata_version: _Optional[int] = ..., created_at: _Optional[_Union[datetime.datetime, _timestamp_pb2.Timestamp, _Mapping]] = ..., archived_at: _Optional[_Union[datetime.datetime, _timestamp_pb2.Timestamp, _Mapping]] = ..., dataset: _Optional[str] = ..., producer: _Optional[str] = ..., payload_descriptor: _Optional[_Union[_placement_pb2.PayloadDescriptor, _Mapping]] = ..., lineage: _Optional[_Iterable[_Union[_lineage_pb2.LineageEdge, _Mapping]]] = ..., integrity: _Optional[_Union[Integrity, _Mapping]] = ..., compression: _Optional[_Union[Compression, _Mapping]] = ..., statistics: _Optional[_Union[PayloadStatistics, _Mapping]] = ..., tags: _Optional[_Mapping[str, str]] = ..., reserved_extension: _Optional[bytes] = ...) -> None: ...

class TimeRange(_message.Message):
    __slots__ = ("start", "end")
    START_FIELD_NUMBER: _ClassVar[int]
    END_FIELD_NUMBER: _ClassVar[int]
    start: _timestamp_pb2.Timestamp
    end: _timestamp_pb2.Timestamp
    def __init__(self, start: _Optional[_Union[datetime.datetime, _timestamp_pb2.Timestamp, _Mapping]] = ..., end: _Optional[_Union[datetime.datetime, _timestamp_pb2.Timestamp, _Mapping]] = ...) -> None: ...

class Integrity(_message.Message):
    __slots__ = ("algorithm", "checksum", "chunk_hashes")
    ALGORITHM_FIELD_NUMBER: _ClassVar[int]
    CHECKSUM_FIELD_NUMBER: _ClassVar[int]
    CHUNK_HASHES_FIELD_NUMBER: _ClassVar[int]
    algorithm: HashAlgorithm
    checksum: bytes
    chunk_hashes: _containers.RepeatedCompositeFieldContainer[ChunkHash]
    def __init__(self, algorithm: _Optional[_Union[HashAlgorithm, str]] = ..., checksum: _Optional[bytes] = ..., chunk_hashes: _Optional[_Iterable[_Union[ChunkHash, _Mapping]]] = ...) -> None: ...

class ChunkHash(_message.Message):
    __slots__ = ("offset", "length", "checksum")
    OFFSET_FIELD_NUMBER: _ClassVar[int]
    LENGTH_FIELD_NUMBER: _ClassVar[int]
    CHECKSUM_FIELD_NUMBER: _ClassVar[int]
    offset: int
    length: int
    checksum: bytes
    def __init__(self, offset: _Optional[int] = ..., length: _Optional[int] = ..., checksum: _Optional[bytes] = ...) -> None: ...

class Compression(_message.Message):
    __slots__ = ("type", "level", "block_size")
    TYPE_FIELD_NUMBER: _ClassVar[int]
    LEVEL_FIELD_NUMBER: _ClassVar[int]
    BLOCK_SIZE_FIELD_NUMBER: _ClassVar[int]
    type: CompressionType
    level: int
    block_size: int
    def __init__(self, type: _Optional[_Union[CompressionType, str]] = ..., level: _Optional[int] = ..., block_size: _Optional[int] = ...) -> None: ...

class PayloadStatistics(_message.Message):
    __slots__ = ("min_value", "max_value", "mean_value", "stddev", "sample_count")
    MIN_VALUE_FIELD_NUMBER: _ClassVar[int]
    MAX_VALUE_FIELD_NUMBER: _ClassVar[int]
    MEAN_VALUE_FIELD_NUMBER: _ClassVar[int]
    STDDEV_FIELD_NUMBER: _ClassVar[int]
    SAMPLE_COUNT_FIELD_NUMBER: _ClassVar[int]
    min_value: float
    max_value: float
    mean_value: float
    stddev: float
    sample_count: int
    def __init__(self, min_value: _Optional[float] = ..., max_value: _Optional[float] = ..., mean_value: _Optional[float] = ..., stddev: _Optional[float] = ..., sample_count: _Optional[int] = ...) -> None: ...
