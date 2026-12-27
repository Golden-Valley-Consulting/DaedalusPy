"""
Coluna fora do contrato sai oculta (AUD-20; regra 6, UX-25, MSK-01 e MSK-09).

A lib só sabe o que é pessoal pelo contrato. Coluna que o contrato não declara (coluna
nova no raw de origem, Parquet do clear gravado fora da lib, coluna de trabalho de um
step) pode ter qualquer coisa: falha fechado, ela sai ``***`` em toda leitura pela lib e
em toda amostra, com um aviso que diz a coluna e como declará-la. Nunca sai aberta.
O CPF e o e-mail dos testes são fictícios (dígito calculado, domínio example.com).
"""
from __future__ import annotations

import io
import warnings
from dataclasses import dataclass
from datetime import date, datetime

import polars as pl
import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from daedaluspy.lib_template.data.base import (
    BaseEntity,
    Column,
    ContractError,
    DataLayerOptions,
    HandlerFactory,
    LocalStorageProvider,
    SaveByDate,
    check,
)
from daedaluspy.lib_template.governance import LGPD, Category, Domain, MaskKey, Personal, Purpose, Role
from daedaluspy.lib_template.governance import masks as M
from daedaluspy.lib_template.tools.frames import frame_attrs
from daedaluspy.pipeline_template.base import (
    DataCheckFailed,
    FlowBuilder,
    PipelineConfig,
    PipelineConfigError,
    PipelineFailed,
    ProcessStep,
    Source,
    Target,
)
from tests.frame_helpers import dump, put
from tests.governance_helpers import cpf
from tests.lib_fixtures import recording_logger

KEY = "chave-de-teste-com-mais-de-16"
MASK = MaskKey(KEY, origin="teste")  # recebida por parâmetro, como o MaskConfig entrega
DIA = datetime(2026, 12, 18)
CPF_ABERTO = cpf("271828182")  # fictício, dígitos calculados
CPF_FORMATADO = cpf("271828182", formatted=True)
EMAIL_ABERTO = "titular.extra@example.com"
NOME_ABERTO = "Canarina Coluna-Extra"  # nome fictício: o scrub de mensagens não reconhece nome, só a máscara esconde
COBRANCA = Purpose("Cobrar o cliente", legal_basis=LGPD.CONTRATO)


class Domains:
    """Registro de domínios do teste, como o governance/domains.py da lib (GOV-01: quem grava cobra o dono)."""

    VENDAS = Domain(
        "vendas",
        description="Pedidos e clientes.",
        owner=Role("Gerência comercial", contact="dados-vendas@example.com"),
        steward=Role("Engenharia de dados de vendas", contact="eng-dados@example.com"),
    )


class Pessoa(BaseEntity):
    """Pessoa no raw (csv): o conform do raw guarda coluna a mais por desenho."""

    root = "."

    class Columns:
        ID = Column("id", int, nullable=False)
        CPF = Column("cpf", str, personal=Personal(Category.IDENTIFIER, purposes=[COBRANCA]))
        UF = Column("uf", str)

    def __init__(self, date_reference: datetime):
        """Configurações da entidade"""
        self.data_layer = DataLayerOptions.RAW
        self.path_prefix = "pessoa"
        self.filename = "pessoa"
        self.file_handler = HandlerFactory.get_file_handler("csv")
        self.storage_provider = LocalStorageProvider(Pessoa.root, container="datalake")
        self.save_by = SaveByDate(date_reference)
        self.domain = Domains.VENDAS
        self.primary_key = (self.Columns.ID,)


class PedidoPessoa(BaseEntity):
    """Pedido com o titular no clear (Parquet): o conform recusa coluna a mais na gravação."""

    class Columns:
        ID = Column("id", int, nullable=False)
        CPF = Column("cpf", str, personal=Personal(Category.IDENTIFIER, purposes=[COBRANCA]))
        UF = Column("uf", str)

    def __init__(self, date_reference: datetime):
        """Configurações da entidade"""
        self.data_layer = DataLayerOptions.CLEAR
        self.path_prefix = "pedido_pessoa"
        self.filename = "pedido_pessoa"
        self.file_handler = HandlerFactory.get_file_handler("parquet")
        self.storage_provider = LocalStorageProvider(Pessoa.root, container="datalake")
        self.save_by = SaveByDate(date_reference)
        self.domain = Domains.VENDAS
        self.primary_key = (self.Columns.ID,)


class Ocorrencia(BaseEntity):
    """Raw sem chave primária e com um @check: a amostra do @check pega as primeiras colunas."""

    class Columns:
        ID = Column("id", int)
        UF = Column("uf", str)

    def __init__(self, date_reference: datetime):
        """Configurações da entidade"""
        self.data_layer = DataLayerOptions.RAW
        self.path_prefix = "ocorrencia"
        self.filename = "ocorrencia"
        self.file_handler = HandlerFactory.get_file_handler("csv")
        self.storage_provider = LocalStorageProvider(Pessoa.root, container="datalake")
        self.save_by = SaveByDate(date_reference)
        self.domain = Domains.VENDAS

    @check(severity="error")
    def uf_conhecida(self, df):
        """UF tem de ser SP."""
        return df.filter(df[self.Columns.UF] != "SP")


@pytest.fixture
def lake(tmp_path):
    Pessoa.root = str(tmp_path)
    return Pessoa.sample().storage_provider.client()


def _sem_canario(*texts: str) -> None:
    for text in texts:
        for canario in (CPF_ABERTO, CPF_FORMATADO, EMAIL_ABERTO, NOME_ABERTO):
            assert canario not in text, "valor pessoal aberto na saída"


def _pessoas() -> pl.DataFrame:
    return pl.DataFrame({"id": [1, 2], "cpf": [CPF_ABERTO, CPF_FORMATADO], "uf": ["SP", "BA"],
                         "observacao": [CPF_FORMATADO, None]})


def _parquet_fora_da_lib(lake, entity, frame: pl.DataFrame) -> None:
    buffer = io.BytesIO()
    pq.write_table(frame.to_arrow(), buffer)
    lake.write_bytes(entity.path_by_date(), buffer.getvalue())


# ---------------------------------------------------------------------------
# Leitura pela lib (read_data_by_*)
# ---------------------------------------------------------------------------
class TestLeitura:
    def test_raw_com_coluna_extra_volta_oculta_e_avisa(self, lake):
        Pessoa(DIA).write_data_by_date(_pessoas(), lake, MASK)  # o raw guarda a coluna a mais
        with pytest.warns(M.UndeclaredColumns) as caught:
            df = Pessoa(DIA).read_data_by_date(lake, MASK)
        assert df["observacao"].to_list() == [M.REDACTED, None]  # nulo continua nulo
        assert df["uf"].to_list() == ["SP", "BA"]  # coluna declarada e não pessoal sai como está
        assert all(value.startswith("h1:") for value in df["cpf"])
        _sem_canario(dump(df), df.write_json())
        message = str(caught[0].message)
        assert "observacao" in message and "Pessoa.Columns" in message and "Personal(" in message
        assert "não saiu aberto" in message
        assert frame_attrs(df)[M.MASKED_ATTR]["observacao"] == "redact"

    def test_parquet_clear_gravado_fora_da_lib_com_coluna_extra(self, lake):
        frame = pl.DataFrame({"id": [1], "cpf": [CPF_ABERTO], "uf": ["SP"], "documento": [CPF_FORMATADO],
                              "contato": [EMAIL_ABERTO]})
        _parquet_fora_da_lib(lake, PedidoPessoa(DIA), frame)
        with pytest.warns(M.UndeclaredColumns, match="documento, contato"):
            df = PedidoPessoa(DIA).read_data_by_date(lake, MASK)
        assert df["documento"].to_list() == [M.REDACTED] and df["contato"].to_list() == [M.REDACTED]
        _sem_canario(dump(df))

    def test_coluna_extra_nao_textual_tambem_sai_oculta(self, lake):
        frame = pl.DataFrame({"id": [1, 2], "cpf": [CPF_ABERTO, None], "uf": ["SP", None],
                              "cpf_numero": [int(CPF_ABERTO), None]})
        _parquet_fora_da_lib(lake, PedidoPessoa(DIA), frame)
        with pytest.warns(M.UndeclaredColumns):
            df = PedidoPessoa(DIA).read_data_by_date(lake, MASK)
        assert df["cpf_numero"].to_list() == [M.REDACTED, None]

    def test_mask_publico_e_apply_masks_ocultam_fora_do_contrato(self):
        frame = pl.DataFrame({"id": [1], "cpf": [CPF_ABERTO], "uf": ["SP"], "observacao": [EMAIL_ABERTO]})
        with pytest.warns(M.UndeclaredColumns):
            masked = Pessoa(DIA).mask(frame, MASK)
        assert masked["observacao"].to_list() == [M.REDACTED]
        assert frame["observacao"].to_list() == [EMAIL_ABERTO]  # o original não muda
        with warnings.catch_warnings():
            warnings.simplefilter("error")  # sem coluna fora do contrato: nenhum aviso
            M.apply_masks(frame.drop(["observacao"]), Pessoa, MASK)

    def test_sem_coluna_pessoal_tambem_oculta_fora_do_contrato(self):
        frame = pl.DataFrame({"id": [1], "uf": ["SP"], "documento": [CPF_ABERTO]})
        with pytest.warns(M.UndeclaredColumns):
            masked = M.apply_masks(frame, Ocorrencia, MASK)
        assert masked["documento"].to_list() == [M.REDACTED] and masked["uf"].to_list() == ["SP"]


# ---------------------------------------------------------------------------
# Amostras (show, run --until, test, main, erros de validação e de step)
# ---------------------------------------------------------------------------
class TestAmostras:
    def test_redact_personal_oculta_pessoal_e_fora_do_contrato(self):
        frame = pl.DataFrame({"id": [1], "cpf": ["h1:x"], "uf": ["SP"], "observacao": [CPF_ABERTO],
                              "_arquivo": ["n1.csv"]})
        with pytest.warns(M.UndeclaredColumns, match="observacao"):
            shown = M.redact_personal(frame, Pessoa)
        assert shown.to_dicts() == [
            {"id": 1, "cpf": M.REDACTED, "uf": "SP", "observacao": M.REDACTED, "_arquivo": "n1.csv"},
        ]
        assert M.undeclared_columns(frame, Pessoa, allow=M.LIB_COLUMNS) == ["observacao"]
        assert M.undeclared_columns(frame, Pessoa) == ["observacao", "_arquivo"]  # na leitura, nada é liberado

    def test_amostra_de_validacao_nao_mostra_coluna_fora_do_contrato(self, lake):
        frame = pl.DataFrame({"id": [1, 2], "uf": ["SP", "BA"], "observacao": [CPF_ABERTO, CPF_FORMATADO]})
        with pytest.raises(ContractError) as caught:
            Ocorrencia(DIA).write_data_by_date(frame, lake, MASK)
        report = caught.value.report
        failed = [r for r in report.results if r.rule == "uf_conhecida"][0]
        assert failed.sample and failed.sample[0]["observacao"] == M.REDACTED
        _sem_canario(str(caught.value), str(report.to_dict()))


@dataclass
class Regiao:
    uf: str
    regiao: str


class Erp:
    """Serviço falso: devolve uma chave a mais que o model não declara."""

    def listar(self):
        return [{"uf": "SP", "regiao": "Sudeste", "responsavel_cpf": CPF_ABERTO}]


class PessoaFlowConfig(PipelineConfig):
    """Pedidos do titular a partir da pessoa do raw."""

    def __init__(self, lake, erp, mask_key, logger):
        super().__init__(name="loja_pedido_pessoa_clear", logger=logger, success_message="Success: teste.",
                         error_message="Error: teste.", mask_key=mask_key)
        self.pessoas = Source(Pessoa, client=lake)
        self.regioes = Source.service(erp.listar, model=Regiao)
        self.target = Target(PedidoPessoa, client=lake)


class TrazPessoas(ProcessStep):
    """Começa o alvo com as pessoas, sem tirar coluna nenhuma (a região fica para outro step)."""

    def __init__(self, pessoas, regioes):
        super().__init__(reads=[pessoas, regioes])
        self.pessoas = pessoas

    def execute(self, data):
        return data.read(self.pessoas)


class AnotaDeFora(ProcessStep):
    """Simula um step que traz valor de fora da lib (arquivo lido à mão, constante)."""

    def execute(self, data):
        return put(data.target, anotacao=NOME_ABERTO)


class ConfereAnotacao(ProcessStep):
    """Para o pipeline e mostra a amostra com a coluna de trabalho."""

    def execute(self, data):
        raise DataCheckFailed("anotação inesperada", sample=data.target[["id", "anotacao"]])


class PessoaFlow(FlowBuilder):
    """Pipeline de teste."""

    def __init__(self, config, run_results_dir=None):
        super().__init__(config, steps=[TrazPessoas(config.pessoas, config.regioes), AnotaDeFora()],
                         run_results_dir=run_results_dir)


class PessoaFlowQueFalha(FlowBuilder):
    """Pipeline de teste que para num DataCheckFailed."""

    def __init__(self, config, run_results_dir=None):
        super().__init__(config, steps=[TrazPessoas(config.pessoas, config.regioes), AnotaDeFora(), ConfereAnotacao()],
                         run_results_dir=run_results_dir)


def _config(lake):
    """O config montado como o main monta: o lake, o serviço, a chave e o logger recebidos."""
    return PessoaFlowConfig(lake=lake, erp=Erp(), mask_key=MASK, logger=recording_logger())


class TestPipeline:
    def test_fontes_do_pipeline_chegam_com_a_coluna_extra_oculta(self, lake):
        Pessoa(DIA).write_data_by_date(_pessoas(), lake, MASK)
        flow = PessoaFlow(_config(lake))
        flow.set_date_reference(DIA.date())
        with pytest.warns(M.UndeclaredColumns):
            flow.collect()
        pessoas = flow.data.read(flow.config.pessoas)
        assert pessoas["observacao"].to_list() == [M.REDACTED, None]
        regioes = flow.data.read(flow.config.regioes)  # chave a mais do serviço, fora do model
        assert regioes["responsavel_cpf"].to_list() == [M.REDACTED] and regioes["regiao"].to_list() == ["Sudeste"]
        _sem_canario(dump(pessoas), dump(regioes))

    def test_preview_run_until_e_main_until_ocultam_coluna_de_trabalho(self, lake, capsys):
        Pessoa(DIA).write_data_by_date(_pessoas(), lake, MASK)
        flow = PessoaFlow(_config(lake))
        data = flow.run_until("AnotaDeFora", DIA.date())
        assert data.target["anotacao"].to_list() == [NOME_ABERTO] * 2  # o step vê o que ele mesmo pôs
        with pytest.warns(M.UndeclaredColumns, match="anotacao"):
            preview = flow.preview()
        assert set(preview["anotacao"]) == {M.REDACTED}
        _sem_canario(dump(preview))
        assert PessoaFlow(_config(lake)).cli(["--date", DIA.date().isoformat(), "--until", "AnotaDeFora"]) == 0
        out = capsys.readouterr()
        assert M.REDACTED in out.out
        _sem_canario(out.out, out.err)

    def test_amostra_do_data_check_failed_oculta_coluna_de_trabalho(self, lake):
        Pessoa(DIA).write_data_by_date(_pessoas(), lake, MASK)
        with pytest.raises(PipelineFailed) as caught:
            PessoaFlowQueFalha(_config(lake)).run(DIA.date())
        text = str(caught.value) + " ".join(str(r.error) for r in caught.value.run_result.results)
        assert "anotacao=***" in text
        _sem_canario(text)

    def test_fonte_de_servico_sem_model_e_recusada(self):
        with pytest.raises(PipelineConfigError, match="model"):
            Source.service(Erp().listar)


def test_data_sem_canario_no_arquivo_de_run_results(lake, tmp_path):
    """O run_results do main também não guarda a coluna fora do contrato aberta."""
    Pessoa(DIA).write_data_by_date(_pessoas(), lake, MASK)
    with pytest.raises(PipelineFailed):
        PessoaFlowQueFalha(_config(lake), run_results_dir=tmp_path / "run_results").run(date(2026, 12, 18))
    assert (tmp_path / "run_results" / "run_results.json").is_file()
    for path in (tmp_path / "run_results").rglob("*"):
        if path.is_file():
            _sem_canario(path.read_text(encoding="utf-8"))


# ---------------------------------------------------------------------------
# CLI sobre o exemplo vendas: show, show --json, run --until e a amostra do test
# ---------------------------------------------------------------------------
class TestCli:
    @pytest.fixture
    def project(self, tmp_path, monkeypatch):
        from daedaluspy.project.discovery import purge_modules
        from tests.governance_helpers import copy_example
        from tests.test_example_vendas import MASK_KEY, PIPELINE

        root = copy_example(tmp_path, monkeypatch, MASK_KEY)
        yield root
        purge_modules("corp_data")
        purge_modules(PIPELINE)

    @staticmethod
    def _seed(root, observacao_first: bool = False):
        """Raw do exemplo com uma coluna a mais em pedidos e clientes (CPF e nome abertos nela)."""
        from tests.test_example_vendas import lib, seed

        seed(root)
        with lib(root) as (lake, PedidoVenda, Cliente, _):
            client = lake.client
            pedidos = PedidoVenda(DIA).read_data_by_date(client, lake.mask_key)  # sem coluna pessoal: volta como gravou
            PedidoVenda(DIA).write_data_by_date(put(pedidos, observacao=CPF_FORMATADO), client, lake.mask_key)
            path = Cliente(DIA).path_by_date()
            frame = pl.read_csv(io.BytesIO(client.read_bytes(path)), infer_schema=False)
            frame = put(frame, observacao=[CPF_FORMATADO, NOME_ABERTO, EMAIL_ABERTO])
            if observacao_first:
                frame = frame[["observacao", *[c for c in frame.columns if c != "observacao"]]]
            client.write_bytes(path, frame.write_csv().encode("utf-8"))
        return root

    def test_show_texto_e_json_do_raw_com_coluna_extra(self, project, cli_runner):
        import json

        self._seed(project)
        text = cli_runner(["show", "Cliente", "--date", "2026-12-18"], cwd=project)
        assert text["returncode"] == 0, text["stdout"] + text["stderr"]
        _sem_canario(text["stdout"], text["stderr"])
        assert "fora do contrato" in text["stdout"] and "observacao" in text["stdout"]
        result = cli_runner(["show", "Cliente", "--date", "2026-12-18", "--json"], cwd=project)
        assert result["returncode"] == 0
        _sem_canario(result["stdout"], result["stderr"])
        envelope = json.loads(result["stdout"])
        data = envelope["data"]
        assert {row["observacao"] for row in data["rows"]} == {M.REDACTED}
        assert data["undeclared_columns"] == ["observacao"]
        assert any("Cliente.Columns" in w for w in envelope["warnings"])

    def test_show_do_clear_gravado_fora_da_lib_com_coluna_extra(self, project, cli_runner):
        from tests.test_example_vendas import PIPELINE, lib, seed

        seed(project)
        assert cli_runner(["run", PIPELINE, "--date", "2026-12-18"], cwd=project)["returncode"] == 0
        with lib(project) as (lake, _, __, VendaCliente):
            client = lake.client
            path = VendaCliente(DIA).path_by_date()
            table = pq.read_table(io.BytesIO(client.read_bytes(path)))
            table = table.append_column("documento", pa.array([CPF_FORMATADO] * table.num_rows))
            buffer = io.BytesIO()
            pq.write_table(table, buffer)  # metadata da lib preservado: só a coluna nova é de fora
            client.write_bytes(path, buffer.getvalue())
        for argv in ([], ["--json"]):
            result = cli_runner(["show", "VendaCliente", "--date", "2026-12-18", *argv], cwd=project)
            assert result["returncode"] == 0, result["stdout"] + result["stderr"]
            _sem_canario(result["stdout"], result["stderr"])
            assert "documento" in result["stdout"]

    def test_run_until_nao_mostra_coluna_extra_da_fonte(self, project, cli_runner):
        from tests.test_example_vendas import PIPELINE

        steps = project / "sparkJobsFiles" / PIPELINE / "steps.py"
        text = steps.read_text(encoding="utf-8")
        old = ("        return pedidos.select(\n"
               "            P.ID_PEDIDO, P.ITEM, P.CLIENTE_ID, P.PRODUTO, P.QUANTIDADE, P.DESCONTO, P.STATUS, P.DATA_PEDIDO,\n")
        assert old in text
        steps.write_text(text.replace(old, "        return pedidos.with_columns(  # passa tudo adiante, coluna a mais incluída\n"),
                         encoding="utf-8")
        self._seed(project)
        for argv in ([], ["--json"]):
            result = cli_runner(["run", PIPELINE, "--date", "2026-12-18", "--until", "CriaVendaPorItem", *argv],
                                cwd=project)
            assert result["returncode"] == 0, result["stdout"] + result["stderr"]
            _sem_canario(result["stdout"], result["stderr"])
            assert "observacao" in result["stdout"] and M.REDACTED in result["stdout"]

    def test_amostra_do_test_nao_mostra_coluna_extra(self, project, cli_runner):
        self._seed(project, observacao_first=True)  # antes do @check, que reprovaria a própria semente
        entity = project / "corp_data" / "data" / "raw" / "cliente.py"
        text = entity.read_text(encoding="utf-8")
        text = text.replace("        self.primary_key = (self.Columns.ID_CLIENTE,)\n", "        self.primary_key = ()\n")
        text = text.replace("    SaveByDate,\n", "    SaveByDate,\n    check,\n")
        text += (
            "\n    @check(severity=\"error\")\n"
            "    def so_do_sul(self, df):\n"
            "        \"\"\"Cliente do Sul (falha de propósito: a amostra pega as primeiras colunas).\"\"\"\n"
            "        return df.filter(df[self.Columns.UF] != \"RS\")\n"
        )
        entity.write_text(text, encoding="utf-8")
        for argv in ([], ["--json"]):
            result = cli_runner(["test", "Cliente", "--date", "2026-12-18", *argv], cwd=project)
            assert result["returncode"] == 3, result["stdout"] + result["stderr"]
            _sem_canario(result["stdout"], result["stderr"])
            assert "observacao=***" in result["stdout"] or '"observacao": "***"' in result["stdout"]
