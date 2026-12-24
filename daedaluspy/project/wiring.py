"""
Monta o config e o flow de um pipeline a partir das classes, como o ``main`` monta.

O config de cada pipeline recebe os clientes no ``__init__`` (``VendaClienteConfig(lake,
meuerp)``) e o flow recebe o config (``VendaClienteFlow(config, run_results_dir)``). O CLI é
quem chama quando roda localmente, então ele também é quem monta:

- para ler a declaração (``check``, ``ls``, ``lineage``, ``docs``), cada parâmetro do config
  recebe um ``Unconnected``: nada conecta e nada é lido;
- para rodar (``run``, ``build``, ``backfill``), cada parâmetro recebe o cliente que as
  fontes e o alvo dele usam: o do storage da entidade (``open_client``, a configuração da
  própria lib) ou a instância do serviço da lib. O parâmetro que vira ``logger``,
  ``mask_key``, ``spark_session`` ou ``lineage`` do config recebe o que o ``Runtime`` monta do ambiente
  (logger no lake do alvo, chave da máscara, sessão do Spark).

O mesmo objeto ``Unconnected`` em mais de uma fonte diz que elas usam o mesmo parâmetro.
"""
import inspect
from pathlib import Path
from typing import Any, Callable, Dict, List, Optional

from daedaluspy._validation import DaedalusError


class Unconnected:
    """O lugar do cliente quando o CLI só lê a declaração do pipeline. Não conecta nem lê."""

    def __init__(self, parameter: str):
        self.parameter = parameter
        self.client_label = f"parâmetro '{parameter}' do config"

    def __repr__(self) -> str:
        return f"Unconnected({self.parameter!r})"


def init_parameters(cls: type) -> List[str]:
    """Os parâmetros do ``__init__`` da classe (sem ``self``), na ordem."""
    signature = inspect.signature(cls)  # o __init__ sem o self
    names = []
    for parameter in signature.parameters.values():
        if parameter.kind in (parameter.VAR_POSITIONAL, parameter.VAR_KEYWORD):
            continue
        names.append(parameter.name)
    return names


def declared_config(config_class: type) -> Any:
    """O config com um ``Unconnected`` em cada parâmetro: a declaração, sem conexão."""
    return config_class(**{name: Unconnected(name) for name in init_parameters(config_class)})


def build_flow(flow_class: type, config: Any, run_results_dir: Optional[Path] = None) -> Any:
    """O flow com o config; a pasta do ``run_results.json`` vai pelo parâmetro, quando o flow o recebe."""
    parameters = init_parameters(flow_class)
    if "run_results_dir" in parameters:
        return flow_class(config, run_results_dir=None if run_results_dir is None else str(run_results_dir))
    flow = flow_class(config)
    if run_results_dir is not None:
        flow.run_results_dir = str(run_results_dir)
    return flow


def parameter_uses(config: Any) -> Dict[str, List[Any]]:
    """Parâmetro do config → as fontes e o alvo que receberam o ``Unconnected`` dele."""
    uses: Dict[str, List[Any]] = {}
    items = list(config.sources.values()) + [config.target]
    for item in items:
        client = getattr(item, "client", None)
        if isinstance(client, Unconnected):
            uses.setdefault(client.parameter, []).append(item)
    return uses


RUNTIME_ATTRIBUTES = ("logger", "mask_key", "spark_session", "lineage")


def parameter_roles(config: Any) -> Dict[str, str]:
    """Parâmetro do config → o atributo do ``PipelineConfig`` que ele virou (logger, mask_key, spark_session, lineage)."""
    roles: Dict[str, str] = {}
    for attribute in RUNTIME_ATTRIBUTES:
        value = getattr(config, attribute, None)
        if isinstance(value, Unconnected):
            roles[value.parameter] = attribute
    return roles


def _has_lake(item: Any) -> bool:
    """A fonte ou o alvo mora num storage que guarda arquivos (banco e catálogo Iceberg não guardam)?"""
    entity = getattr(item, "entity", None)
    return entity is not None and bool(getattr(entity.sample().storage_provider, "stores_files", True))


def connected_config(config_class: type, open_storage: Callable[[Any], Any], runtime: Any) -> Any:
    """
    O config com os clientes de verdade: ``open_storage(entidade)`` abre o storage de uma
    entidade; fonte de serviço recebe a instância do serviço (``Servico()``); logger, chave
    da máscara e sessão do Spark vêm do ``runtime`` (``daedaluspy.project.runtime.Runtime``).
    """
    from daedaluspy.project.runtime import lib_of

    declared = declared_config(config_class)
    uses = parameter_uses(declared)
    roles = parameter_roles(declared)
    target = declared.target
    clients: Dict[str, Any] = {}
    wants_logger: List[str] = []
    lineage = runtime.lineage(lib_of(target.entity))
    for name in init_parameters(config_class):
        role = roles.get(name)
        if role == "logger":
            wants_logger.append(name)
            continue
        if role == "mask_key":
            clients[name] = runtime.mask_key(lib_of(target.entity))
            continue
        if role == "lineage":
            clients[name] = lineage
            continue
        if role == "spark_session":
            clients[name] = runtime.spark_session()
            continue
        items = uses.get(name, [])
        if not items:
            clients[name] = None
            continue
        services = [item for item in items if getattr(item, "kind", "") == "service"]
        if services:
            service_class = services[0].service_class
            try:
                clients[name] = service_class()
            except TypeError as exc:
                raise DaedalusError(
                    f"o CLI não sabe montar {service_class.__name__} para o parâmetro '{name}' de "
                    f"{config_class.__name__}: {exc}.",
                    code="CONNECTION_MISSING",
                    fix=f"rode pelo main do pipeline, passando o {service_class.__name__} já montado",
                    not_done="Nada foi lido nem gravado.",
                ) from None
            continue
        clients[name] = open_storage(items[0].entity)
    if wants_logger:  # o logger grava em logs/<pipeline>/ no lake do alvo, ou no da primeira fonte que tem lake
        home = next((item for item in (target, *declared.sources.values()) if _has_lake(item)), None)
        if home is None:
            logger = runtime.logger(declared.name, target.entity, None)
        else:
            parameter = home.client.parameter if isinstance(home.client, Unconnected) else None
            lake = clients.get(parameter) if parameter else None
            logger = runtime.logger(declared.name, home.entity, lake if lake is not None else open_storage(home.entity))
        for name in wants_logger:
            clients[name] = logger
    config = config_class(**clients)
    if lineage is not None:  # vale também para o config de antes da 2.2, que não tem o parâmetro
        if not hasattr(config, "lineage"):
            raise DaedalusError(f"a base do pipeline {declared.name} é anterior à linhagem.", code="LIB_OUTDATED",
                                fix="daedaluspy upgrade", not_done="Nada foi lido nem gravado.")
        config.lineage = lineage
    return config


__all__ = [
    "RUNTIME_ATTRIBUTES",
    "Unconnected",
    "build_flow",
    "connected_config",
    "declared_config",
    "init_parameters",
    "parameter_roles",
    "parameter_uses",
]
