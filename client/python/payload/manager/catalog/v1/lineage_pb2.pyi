from payload.manager.core.v1 import id_pb2 as _id_pb2
from google.protobuf.internal import containers as _containers
from google.protobuf import descriptor as _descriptor
from google.protobuf import message as _message
from collections.abc import Iterable as _Iterable, Mapping as _Mapping
from typing import ClassVar as _ClassVar, Optional as _Optional, Union as _Union

DESCRIPTOR: _descriptor.FileDescriptor

class LineageEdge(_message.Message):
    __slots__ = ("parent", "operation", "role", "parameters")
    PARENT_FIELD_NUMBER: _ClassVar[int]
    OPERATION_FIELD_NUMBER: _ClassVar[int]
    ROLE_FIELD_NUMBER: _ClassVar[int]
    PARAMETERS_FIELD_NUMBER: _ClassVar[int]
    parent: _id_pb2.PayloadID
    operation: str
    role: str
    parameters: bytes
    def __init__(self, parent: _Optional[_Union[_id_pb2.PayloadID, _Mapping]] = ..., operation: _Optional[str] = ..., role: _Optional[str] = ..., parameters: _Optional[bytes] = ...) -> None: ...

class AddLineageRequest(_message.Message):
    __slots__ = ("child", "parents")
    CHILD_FIELD_NUMBER: _ClassVar[int]
    PARENTS_FIELD_NUMBER: _ClassVar[int]
    child: _id_pb2.PayloadID
    parents: _containers.RepeatedCompositeFieldContainer[LineageEdge]
    def __init__(self, child: _Optional[_Union[_id_pb2.PayloadID, _Mapping]] = ..., parents: _Optional[_Iterable[_Union[LineageEdge, _Mapping]]] = ...) -> None: ...

class GetLineageRequest(_message.Message):
    __slots__ = ("id", "upstream", "max_depth")
    ID_FIELD_NUMBER: _ClassVar[int]
    UPSTREAM_FIELD_NUMBER: _ClassVar[int]
    MAX_DEPTH_FIELD_NUMBER: _ClassVar[int]
    id: _id_pb2.PayloadID
    upstream: bool
    max_depth: int
    def __init__(self, id: _Optional[_Union[_id_pb2.PayloadID, _Mapping]] = ..., upstream: _Optional[bool] = ..., max_depth: _Optional[int] = ...) -> None: ...

class GetLineageResponse(_message.Message):
    __slots__ = ("edges", "truncated")
    EDGES_FIELD_NUMBER: _ClassVar[int]
    TRUNCATED_FIELD_NUMBER: _ClassVar[int]
    edges: _containers.RepeatedCompositeFieldContainer[LineageEdge]
    truncated: bool
    def __init__(self, edges: _Optional[_Iterable[_Union[LineageEdge, _Mapping]]] = ..., truncated: _Optional[bool] = ...) -> None: ...
