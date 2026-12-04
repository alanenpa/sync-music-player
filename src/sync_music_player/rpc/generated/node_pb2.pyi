from google.protobuf import descriptor as _descriptor
from google.protobuf import message as _message
from typing import ClassVar as _ClassVar, Optional as _Optional

DESCRIPTOR: _descriptor.FileDescriptor

class PingRequest(_message.Message):
    __slots__ = ("sender_id", "client_send_time")
    SENDER_ID_FIELD_NUMBER: _ClassVar[int]
    CLIENT_SEND_TIME_FIELD_NUMBER: _ClassVar[int]
    sender_id: str
    client_send_time: float
    def __init__(self, sender_id: _Optional[str] = ..., client_send_time: _Optional[float] = ...) -> None: ...

class PingResponse(_message.Message):
    __slots__ = ("responder_id", "server_time", "server_recv_time", "server_send_time")
    RESPONDER_ID_FIELD_NUMBER: _ClassVar[int]
    SERVER_TIME_FIELD_NUMBER: _ClassVar[int]
    SERVER_RECV_TIME_FIELD_NUMBER: _ClassVar[int]
    SERVER_SEND_TIME_FIELD_NUMBER: _ClassVar[int]
    responder_id: str
    server_time: float
    server_recv_time: float
    server_send_time: float
    def __init__(self, responder_id: _Optional[str] = ..., server_time: _Optional[float] = ..., server_recv_time: _Optional[float] = ..., server_send_time: _Optional[float] = ...) -> None: ...

class HealthRequest(_message.Message):
    __slots__ = ("sender_id",)
    SENDER_ID_FIELD_NUMBER: _ClassVar[int]
    sender_id: str
    def __init__(self, sender_id: _Optional[str] = ...) -> None: ...

class HealthResponse(_message.Message):
    __slots__ = ("node_id", "healthy")
    NODE_ID_FIELD_NUMBER: _ClassVar[int]
    HEALTHY_FIELD_NUMBER: _ClassVar[int]
    node_id: str
    healthy: bool
    def __init__(self, node_id: _Optional[str] = ..., healthy: _Optional[bool] = ...) -> None: ...
