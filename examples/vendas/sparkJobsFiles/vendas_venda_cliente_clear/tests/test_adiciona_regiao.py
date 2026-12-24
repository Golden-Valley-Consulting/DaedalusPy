"""Teste do step AdicionaRegiao, gerado pelo create-step. Roda sem lake, com dados falsos (Entidade.fake)."""
import polars as pl

from corp_data.data.clear.venda_cliente import VendaCliente
from corp_data.service.api.meuerp.meuerp_models import MeuerpModel
from corp_data.service.api.meuerp.meuerp_service import MeuerpService

from ..base import PipelineData, Source
from ..steps import AdicionaRegiao


def test_adiciona_regiao():
    venda = VendaCliente.fake(rows=3, seed=1).drop("regiao").with_columns(uf=pl.Series(["SP", "BA", "RS"]))
    fonte = Source.service(MeuerpService.listar_regioes, model=MeuerpModel)
    regioes = pl.DataFrame(MeuerpService().listar_regioes())
    data = PipelineData.for_test(target=venda).add(fonte, regioes)
    result = AdicionaRegiao(regioes=fonte).run(data)
    assert result.success
    assert list(result.output["regiao"]) == ["Sudeste", "Nordeste", "Sul"]
