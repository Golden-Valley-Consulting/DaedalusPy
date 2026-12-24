# daedaluspy-template: tools/logger/core.py v2.2.0 sha256:5b4e6a70cfff7bb7
"""
Logger da biblioteca: envia cada ``Result`` para os destinos configurados.

Regras de segurança (SEC-05 e SEC-06):

- Erro de função decorada com ``@log`` é registrado só com o tipo da exceção e o
  ``correlation_id``; nunca ``traceback.format_exc()`` nem ``str(exc)``. A exceção
  original continua subindo para quem chamou.
- Todo registro passa por ``scrub`` antes de sair (segredo e dado pessoal viram ``***``).
- Falha de destino não some: o Logger tenta todos e, se algum falhou, levanta
  ``LogDeliveryError`` com os nomes dos destinos e os tipos de erro.
"""
from __future__ import annotations

import time
import uuid
from functools import wraps
from typing import Any, Callable, Dict, List, Sequence, Tuple, TypeVar

from .destinations import LogDestination
from .result import Result

F = TypeVar("F", bound=Callable[..., Any])


class LogDeliveryError(RuntimeError):
    """Um ou mais destinos não receberam o log."""

    def __init__(self, failures: Sequence[Tuple[str, str]]):
        self.failures = tuple(failures)
        detail = ", ".join(f"{name} ({error})" for name, error in self.failures)
        super().__init__(f"Log não entregue em: {detail}.")


class Logger:
    """Envia resultados para uma lista de destinos (storage, e-mail, console, arquivo)."""

    def __init__(self, destinations: Sequence[LogDestination]):
        if not destinations:
            raise ValueError("Logger precisa de pelo menos um destino.")
        for destination in destinations:
            if not isinstance(destination, LogDestination):
                raise TypeError(f"{destination!r} não é um LogDestination.")
        self.destinations: List[LogDestination] = list(destinations)

    def log(self, result: Result) -> None:
        """Entrega em todos os destinos; se algum falhar, levanta ``LogDeliveryError`` depois de tentar todos."""
        failures = []
        for destination in self.destinations:
            try:
                destination.log(result)
            except Exception as exc:  # coleta e relança abaixo: nenhum destino falha em silêncio
                failures.append((type(destination).__name__, type(exc).__name__))
        if failures:
            raise LogDeliveryError(failures)

    def close(self) -> None:
        failures = []
        for destination in self.destinations:
            try:
                destination.close()
            except Exception as exc:  # coleta e relança abaixo
                failures.append((type(destination).__name__, type(exc).__name__))
        if failures:
            raise LogDeliveryError(failures)


def log(logger: Logger, success_message: str, error_message: str) -> Callable[[F], F]:
    """Decorador que registra sucesso ou erro da função."""

    def decorator(func: F) -> F:
        @wraps(func)
        def wrapper(*args: Any, **kwargs: Any) -> Any:
            correlation_id = str(uuid.uuid4())
            started = time.perf_counter()
            context: Dict[str, Any] = {"function": func.__name__, "module": func.__module__}
            try:
                value = func(*args, **kwargs)
            except Exception as exc:
                context["duration_seconds"] = round(time.perf_counter() - started, 4)
                logger.log(Result.from_exception(exc, error_message, context, correlation_id))
                raise
            context["duration_seconds"] = round(time.perf_counter() - started, 4)
            if isinstance(value, Result):
                value.correlation_id = correlation_id
                logger.log(value)
            else:
                logger.log(Result.success(context, {"result_type": type(value).__name__}, success_message, correlation_id))
            return value

        return wrapper  # type: ignore[return-value]

    return decorator
