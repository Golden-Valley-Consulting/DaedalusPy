# daedaluspy-template: tools/logger/result.py v2.2.0 sha256:e4c3af5a33f07aa0
"""Resultado registrado pelo Logger: status, mensagem, contexto e o correlation_id."""
from __future__ import annotations

import uuid
from dataclasses import dataclass, field
from datetime import datetime, timezone
from enum import Enum
from typing import Any, Dict, Optional

from .redact import scrub


class ResultStatus(Enum):
    SUCCESS = "success"
    ERROR = "error"
    WARNING = "warning"
    INFO = "info"
    DEBUG = "debug"


def _now() -> datetime:
    return datetime.now(timezone.utc)


@dataclass
class Result:
    """Um registro de log."""

    status: ResultStatus
    context: Dict[str, Any] = field(default_factory=dict)
    data: Optional[Dict[str, Any]] = None
    message: Optional[str] = None
    timestamp: datetime = field(default_factory=_now)
    correlation_id: str = field(default_factory=lambda: str(uuid.uuid4()))

    def __post_init__(self) -> None:
        if not isinstance(self.status, ResultStatus):
            raise TypeError("Result.status deve ser um ResultStatus.")
        if not isinstance(self.context, dict):
            raise TypeError("Result.context deve ser um dicionário.")
        if self.data is not None and not isinstance(self.data, dict):
            raise TypeError("Result.data deve ser um dicionário (ou None).")

    @property
    def error_type(self) -> Optional[str]:
        value = self.context.get("error_type")
        return None if value is None else str(value)

    @classmethod
    def _make(cls, status: ResultStatus, context: Optional[Dict[str, Any]] = None, data: Optional[Dict[str, Any]] = None,
              message: Optional[str] = None, correlation_id: Optional[str] = None) -> "Result":
        return cls(status=status, context=dict(context or {}), data=data, message=message,
                   correlation_id=correlation_id or str(uuid.uuid4()))

    @classmethod
    def success(cls, context: Optional[Dict[str, Any]] = None, data: Optional[Dict[str, Any]] = None,
                message: Optional[str] = None, correlation_id: Optional[str] = None) -> "Result":
        return cls._make(ResultStatus.SUCCESS, context, data, message, correlation_id)

    @classmethod
    def error(cls, context: Optional[Dict[str, Any]] = None, data: Optional[Dict[str, Any]] = None,
              message: Optional[str] = None, correlation_id: Optional[str] = None) -> "Result":
        return cls._make(ResultStatus.ERROR, context, data, message, correlation_id)

    @classmethod
    def warning(cls, context: Optional[Dict[str, Any]] = None, data: Optional[Dict[str, Any]] = None,
                message: Optional[str] = None, correlation_id: Optional[str] = None) -> "Result":
        return cls._make(ResultStatus.WARNING, context, data, message, correlation_id)

    @classmethod
    def info(cls, context: Optional[Dict[str, Any]] = None, data: Optional[Dict[str, Any]] = None,
             message: Optional[str] = None, correlation_id: Optional[str] = None) -> "Result":
        return cls._make(ResultStatus.INFO, context, data, message, correlation_id)

    @classmethod
    def debug(cls, context: Optional[Dict[str, Any]] = None, data: Optional[Dict[str, Any]] = None,
              message: Optional[str] = None, correlation_id: Optional[str] = None) -> "Result":
        return cls._make(ResultStatus.DEBUG, context, data, message, correlation_id)

    @classmethod
    def from_exception(cls, exc: BaseException, message: str, context: Optional[Dict[str, Any]] = None,
                       correlation_id: Optional[str] = None) -> "Result":
        """Erro registrado só com o tipo da exceção (SEC-06): sem traceback e sem ``str(exc)``."""
        ctx = dict(context or {})
        ctx["error_type"] = type(exc).__name__
        return cls._make(ResultStatus.ERROR, ctx, None, message, correlation_id)

    def to_dict(self) -> Dict[str, Any]:
        """Registro pronto para gravar: limpo de segredo e de dado pessoal."""
        return {
            "status": self.status.value,
            "message": scrub(self.message) if self.message is not None else None,
            "timestamp": self.timestamp.isoformat(),
            "correlation_id": self.correlation_id,
            "context": scrub(self.context),
            "data": scrub(self.data) if self.data is not None else None,
        }
