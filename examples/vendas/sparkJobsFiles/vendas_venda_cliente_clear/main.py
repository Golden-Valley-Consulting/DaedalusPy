"""
Entrypoint do pipeline vendas_venda_cliente_clear. Quem chama monta os clientes e passa aqui:
o notebook do Synapse ou do Databricks, o job, ou o ``daedaluspy run`` no dev.
"""
from __future__ import annotations

from datetime import date, datetime
from pathlib import Path
from typing import Any

from corp_data.governance.masks import MaskKey
from corp_data.service.api.meuerp.meuerp_service import MeuerpService
from corp_data.tools.lineage import Lineage
from corp_data.tools.logger import Logger

from .base import MissingDateReference, RunResult
from .config import VendaClienteConfig
from .flowbuilder import VendaClienteFlow


def main(
    date_reference: date | datetime | str | None,
    lake: Any,
    meuerp: MeuerpService,
    mask_key: MaskKey | None,
    logger: Logger,
    run_results_dir: str | Path | None = None,
    lineage: Lineage | None = None,
) -> RunResult:
    """
    Roda o pipeline para a data que o agendador passa (parâmetro do pipeline no Synapse ou
    no ADF, parâmetro do job no Databricks). Sem data, falha: nada de date.today() escondido.
    Os clientes, a chave e o logger chegam prontos; nada aqui lê variável de ambiente. No fim
    do run o logger recebe o resumo (sucesso ou erro). Levanta exceção se falhar; nada é
    gravado quando um step falha.

    Devolve o RunResult: ``result.summary`` tem as métricas (steps, linhas lidas e gravadas,
    métricas dos steps) e ``result.format()`` mostra o run como o terminal.

    Args:
        date_reference: a data de referência do run.
        lake: cliente do storage das entidades (ContainerClient, SparkFileSystem ou LocalContainer).
        meuerp: o serviço do ERP.
        mask_key: chave da máscara do dado pessoal: MaskConfig(env_source=EnvSource...).mask_key().
        logger: Logger da lib com os destinos do run (storage em todo run, e-mail só em erro).
        run_results_dir: pasta do run_results.json; sem ela, o resultado só volta no RunResult.
        lineage: Lineage da lib com o catálogo que recebe a linhagem do run (OpenLineage); sem ele, nada é enviado.
    """
    if date_reference is None:
        raise MissingDateReference(
            "main() pede a data de referência: main(date(2026, 12, 18), lake=..., meuerp=..., mask_key=..., "
            "logger=...). Nada foi executado."
        )
    config = VendaClienteConfig(lake=lake, meuerp=meuerp, mask_key=mask_key, logger=logger, lineage=lineage)
    return VendaClienteFlow(config, run_results_dir=run_results_dir).run(date_reference)


if __name__ == "__main__":
    import sys

    print("vendas_venda_cliente_clear: o main recebe prontos os clientes do config (o lake e os serviços), a chave da "
          "máscara e o logger. No dev, rode 'daedaluspy run vendas_venda_cliente_clear --date AAAA-MM-DD'; no notebook ou "
          "no job, monte-os e chame main(data, ...) com eles. Nada foi executado.", file=sys.stderr)
    sys.exit(2)
