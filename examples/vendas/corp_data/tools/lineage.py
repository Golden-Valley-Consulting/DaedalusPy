# daedaluspy-template: tools/lineage.py v2.2.0 sha256:c1e0d71f5600ad02
"""
Linhagem de cada run no padrão aberto OpenLineage, que DataHub, OpenMetadata, Marquez e outros catálogos leem.

Exemplo (no notebook ou no job, que monta tudo e passa ao config do pipeline):

    from corp_data.tools.lineage import Lineage, LineageEndpoint, LineageStorage

    lineage = Lineage(
        namespace="corp_data_prod",   # o nome deste ambiente no catálogo
        destinations=[
            LineageEndpoint("https://marquez.empresa.com/api/v1/lineage", token=cofre.get_secret("OPENLINEAGE_API_KEY")),
            LineageStorage(VendaCliente.sample().storage_provider, lake),   # cópia de cada evento no lake
        ],
    )
    config = VendaClienteConfig(lake, mask_key, logger, lineage=lineage)

O evento leva só o que está no código e as contagens: nomes, tipos e descrições das colunas, a marca de dado
pessoal, donos e número de linhas. Nunca um valor, um nome de arquivo de origem ou o texto de um erro.
"""
from __future__ import annotations

import json
from abc import ABC, abstractmethod
from dataclasses import dataclass, fields
from datetime import datetime, timezone
from enum import Enum
from typing import Any, Dict, List, Mapping, Optional, Sequence, Tuple
from urllib.error import HTTPError
from urllib.parse import urlsplit
from urllib.request import HTTPRedirectHandler, Request, build_opener

from .logger.destinations import _log_path
from .logger.redact import register_secret

PRODUCER = "https://github.com/Golden-Valley-Consulting/DaedalusPy"  # quem gera o evento: o padrão pede uma URI
SPEC = "https://openlineage.io/spec/2-0-2/OpenLineage.json#/$defs/RunEvent"


class LineageState(Enum):
    """O momento do run que o evento conta."""

    START = "START"
    COMPLETE = "COMPLETE"
    FAIL = "FAIL"
    ABORT = "ABORT"


def _facet(name: str, version: str, /, **values: Any) -> Dict[str, Any]:
    """Um bloco opcional do evento, com o endereço do schema dele; valor ``None`` fica de fora."""
    return {"_producer": PRODUCER, "_schemaURL": f"https://openlineage.io/spec/facets/{version}/{name}.json#/$defs/{name}",
            **{key: value for key, value in values.items() if value is not None}}


@dataclass(frozen=True)
class LineageOwners:
    """Os papéis responsáveis, do domínio da entidade (nunca o nome de uma pessoa)."""

    owner: Optional[str] = None
    steward: Optional[str] = None

    @classmethod
    def of_entity(cls, entity: Any) -> "LineageOwners":
        domain = entity.domain
        return cls(getattr(getattr(domain, "owner", None), "name", None), getattr(getattr(domain, "steward", None), "name", None))

    def to_list(self) -> List[Dict[str, str]]:
        found = (("OWNER", self.owner), ("STEWARD", self.steward))
        return [{"name": name, "type": kind} for kind, name in found if name]


@dataclass(frozen=True)
class LineageColumn:
    """Uma coluna do contrato; ``personal`` é a categoria do dado pessoal."""

    name: str
    type: str
    description: str = ""
    personal: Optional[str] = None

    def to_dict(self) -> Dict[str, str]:
        found = {"name": self.name, "type": self.type}
        return {**found, "description": self.description} if self.description else found


@dataclass(frozen=True)
class LineageDataset:
    """Uma fonte ou o alvo do run."""

    namespace: str
    name: str
    description: str = ""
    owners: LineageOwners = LineageOwners()
    columns: Tuple[LineageColumn, ...] = ()
    rows: Optional[int] = None  # linhas lidas ou gravadas neste run

    @classmethod
    def of_entity(cls, entity: Any, client: Any, rows: Optional[int] = None) -> "LineageDataset":
        """A entidade no endereço que o cliente recebido aponta."""
        address = entity.address(client)
        info = entity.describe()
        columns = tuple(
            LineageColumn(item["name"], item["dtype"], item["description"] or item["definition"] or "",
                          item["personal"]["category"] if item["personal"] else None)
            for item in info["columns"]
        )
        return cls(address.namespace, address.name, info["description"], LineageOwners.of_entity(entity), columns, rows)

    @classmethod
    def of_service(cls, namespace: str, name: str, model: Any, personal: Mapping[str, Any],
                   rows: Optional[int] = None) -> "LineageDataset":
        """O método de um serviço da lib, que não tem endereço: fica no ``namespace`` do ambiente."""
        columns = tuple(
            LineageColumn(item.name, getattr(item.type, "__name__", None) or str(item.type),
                          personal=personal[item.name].category.value if item.name in personal else None)
            for item in fields(model)
        )
        return cls(namespace, name, columns=columns, rows=rows)

    def _facets(self) -> Dict[str, Any]:
        found: Dict[str, Any] = {}
        if self.columns:
            found["schema"] = _facet("SchemaDatasetFacet", "1-2-0", fields=[column.to_dict() for column in self.columns])
        if self.description:
            found["documentation"] = _facet("DocumentationDatasetFacet", "1-1-0", description=self.description)
        if self.owners.to_list():
            found["ownership"] = _facet("OwnershipDatasetFacet", "1-0-1", owners=self.owners.to_list())
        tags = [{"key": "dado_pessoal", "value": column.personal, "source": "DAEDALUSPY", "field": column.name}
                for column in self.columns if column.personal]
        if tags:
            found["tags"] = _facet("TagsDatasetFacet", "1-0-0", tags=tags)
        return found

    def to_input(self) -> Dict[str, Any]:
        rows = {} if self.rows is None else {
            "inputStatistics": _facet("InputStatisticsInputDatasetFacet", "1-0-0", rowCount=self.rows)}
        return {"namespace": self.namespace, "name": self.name, "facets": self._facets(), "inputFacets": rows}

    def to_output(self) -> Dict[str, Any]:
        rows = {} if self.rows is None else {
            "outputStatistics": _facet("OutputStatisticsOutputDatasetFacet", "1-0-2", rowCount=self.rows)}
        return {"namespace": self.namespace, "name": self.name, "facets": self._facets(), "outputFacets": rows}


@dataclass(frozen=True)
class LineageJob:
    """O pipeline."""

    namespace: str
    name: str
    description: str = ""
    owners: LineageOwners = LineageOwners()

    def to_dict(self) -> Dict[str, Any]:
        facets = {"jobType": _facet("JobTypeJobFacet", "2-0-4", processingType="BATCH", integration="DAEDALUSPY",
                                    jobType="PIPELINE")}
        if self.description:
            facets["documentation"] = _facet("DocumentationJobFacet", "1-1-0", description=self.description)
        if self.owners.to_list():
            facets["ownership"] = _facet("OwnershipJobFacet", "1-0-1", owners=self.owners.to_list())
        return {"namespace": self.namespace, "name": self.name, "facets": facets}


@dataclass(frozen=True)
class LineageRun:
    """Uma execução: o id (o mesmo do início ao fim), a data de referência e o motor."""

    run_id: str
    date_reference: str  # AAAA-MM-DD
    engine: str
    engine_version: str
    error: Optional[str] = None  # tipo do erro e onde; nunca o texto da exceção

    def to_dict(self) -> Dict[str, Any]:
        facets = {
            "nominalTime": _facet("NominalTimeRunFacet", "1-0-1", nominalStartTime=f"{self.date_reference}T00:00:00Z"),
            "processing_engine": _facet("ProcessingEngineRunFacet", "1-1-1", version=self.engine_version, name=self.engine),
        }
        if self.error:
            facets["errorMessage"] = _facet("ErrorMessageRunFacet", "1-0-1", message=self.error, programmingLanguage="PYTHON")
        return {"runId": self.run_id, "facets": facets}


@dataclass(frozen=True)
class LineageEvent:
    """Um evento do OpenLineage (``RunEvent``)."""

    state: LineageState
    moment: datetime
    run: LineageRun
    job: LineageJob
    inputs: Tuple[LineageDataset, ...]
    outputs: Tuple[LineageDataset, ...]

    def to_dict(self) -> Dict[str, Any]:
        return {
            "eventType": self.state.value,
            "eventTime": self.moment.astimezone(timezone.utc).isoformat().replace("+00:00", "Z"),
            "producer": PRODUCER,
            "schemaURL": SPEC,
            "run": self.run.to_dict(),
            "job": self.job.to_dict(),
            "inputs": [item.to_input() for item in self.inputs],
            "outputs": [item.to_output() for item in self.outputs],
        }

    def to_json(self) -> bytes:
        return json.dumps(self.to_dict(), ensure_ascii=False).encode("utf-8")


class LineageDestination(ABC):
    """Destino da linhagem. ``send`` levanta exceção quando não consegue entregar."""

    @abstractmethod
    def send(self, event: LineageEvent) -> None:
        """Entrega o evento."""


class LineageRefused(RuntimeError):
    """O catálogo respondeu com erro. A mensagem só tem o código HTTP."""


class _NoRedirect(HTTPRedirectHandler):
    """Redirecionamento é erro: o token iria junto para outro endereço."""

    def redirect_request(self, *args: Any, **kwargs: Any) -> None:
        return None


class LineageEndpoint(LineageDestination):
    """Um catálogo que recebe OpenLineage por HTTP: ``url`` é o endereço completo; ``token`` vai como Bearer."""

    def __init__(self, url: str, token: Optional[str] = None, timeout: float = 10, allow_http: bool = False):
        parts = urlsplit(url)
        if parts.scheme not in ("http", "https") or not parts.netloc or "@" in parts.netloc:
            raise ValueError("LineageEndpoint: url deve ser o endereço completo, sem usuário nem senha "
                             "(ex.: https://marquez.empresa.com/api/v1/lineage).")
        if token and parts.scheme == "http" and not allow_http:
            raise ValueError("LineageEndpoint: token só vai por https. Numa rede interna sem TLS, passe allow_http=True.")
        register_secret(token)
        self.url = url
        self.timeout = timeout
        self._token = token

    def send(self, event: LineageEvent) -> None:
        headers = {"Content-Type": "application/json"}
        if self._token:
            headers["Authorization"] = f"Bearer {self._token}"
        request = Request(self.url, data=event.to_json(), headers=headers, method="POST")  # noqa: S310  (http ou https, conferido)
        try:
            with build_opener(_NoRedirect).open(request, timeout=self.timeout):
                return
        except HTTPError as exc:
            exc.close()
            raise LineageRefused(f"HTTP {exc.code}") from None


class LineageStorage(LineageDestination):
    """Guarda cada evento como JSON no lake: ``<prefix>/<pipeline>/AAAA/MM/AAAA.MM.DD/...``."""

    def __init__(self, storage_provider: Any, client: Any, prefix: str = "logs/lineage"):
        if not prefix or ".." in prefix.split("/"):
            raise ValueError("LineageStorage: prefix inválido.")
        storage_provider.validate_client(client)
        self.storage_provider = storage_provider
        self.client = client
        self.prefix = prefix

    def send(self, event: LineageEvent) -> None:
        path = _log_path(f"{self.prefix}/{event.job.name}", event.job.name, event.moment)
        self.storage_provider.save_data_buffer(event.to_json(), path, self.client)


class LineageDeliveryError(RuntimeError):
    """Um ou mais destinos não receberam o evento."""

    def __init__(self, failures: Sequence[Tuple[str, str]]):
        self.failures = tuple(failures)
        super().__init__(", ".join(f"{name} ({error})" for name, error in self.failures))


class Lineage:
    """Para onde a linhagem vai. ``namespace`` separa os ambientes no catálogo (ex.: ``corp_data_prod``)."""

    def __init__(self, namespace: str, destinations: Sequence[LineageDestination]):
        if not isinstance(namespace, str) or not namespace.strip():
            raise ValueError("Lineage: namespace vazio. Passe o nome deste ambiente no catálogo (ex.: corp_data_prod).")
        if not destinations:
            raise ValueError("Lineage precisa de pelo menos um destino.")
        for destination in destinations:
            if not isinstance(destination, LineageDestination):
                raise TypeError(f"{type(destination).__name__} não é um LineageDestination.")
        self.namespace = namespace.strip()
        self.destinations = tuple(destinations)

    def send(self, event: LineageEvent) -> None:
        """Entrega em todos os destinos; se algum falhar, levanta ``LineageDeliveryError`` depois de tentar todos."""
        failures = []
        for destination in self.destinations:
            try:
                destination.send(event)
            except Exception as exc:  # coleta e relança abaixo: nenhum destino falha em silêncio
                failures.append((type(destination).__name__, str(exc) if isinstance(exc, LineageRefused) else type(exc).__name__))
        if failures:
            raise LineageDeliveryError(failures)


__all__ = [
    "Lineage",
    "LineageColumn",
    "LineageDataset",
    "LineageDeliveryError",
    "LineageDestination",
    "LineageEndpoint",
    "LineageEvent",
    "LineageJob",
    "LineageOwners",
    "LineageRefused",
    "LineageRun",
    "LineageState",
    "LineageStorage",
]
