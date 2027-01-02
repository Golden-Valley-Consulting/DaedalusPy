"""Gravação direta pelo Spark em Parquet: contrato, máscara e gravação em cada nó, publicadas de uma vez."""
from __future__ import annotations

import io
import warnings
from datetime import date, datetime
from decimal import Decimal as PyDecimal

import polars as pl
import pyarrow.parquet as pq
import pytest

from daedaluspy.lib_template.data.base import (
    AzureStorageProvider,
    BaseEntity,
    Column,
    ContractError,
    DataLayerOptions,
    Decimal,
    DriverCheck,
    HandlerFactory,
    LocalContainer,
    LocalStorageProvider,
    Rule,
    SaveByDate,
    SparkWriter,
    StorageError,
    check,
    rules,
)
from daedaluspy.lib_template.governance import Category, Personal
from daedaluspy.lib_template.governance import masks as M
from daedaluspy.lib_template.governance.masks import MaskKeyMissing
from daedaluspy.pipeline_template.base import Engine, PipelineError, Source, SparkEngine, Target, WriteMode
from tests.lib_fixtures import FATURAMENTO, MASK
from tests.test_cloud_spark import DAY, lib, pytestmark, spark_writes  # noqa: F401  (a sessão do Spark e as condições dela)

NOME, NOME_2 = "Canarina Spark-Direto", "Bruno Ficticio-Lima"


class Saldo(BaseEntity):
    """Saldo por conta e dia."""

    class Columns:
        CONTA = Column("conta", int, nullable=False)
        TITULAR = Column("titular", str, personal=Personal(Category.IDENTIFIER, purposes=[FATURAMENTO]))
        VALOR = Column("valor", Decimal(12, 2), rules=[rules.ge(0)])
        LIMITE = Column("limite", Decimal(12, 2))
        ABERTURA = Column("abertura", date)
        MOVIMENTO = Column("movimento", datetime)
        APELIDO = Column("apelido", str, rules=[rules.unique()])

    def __init__(self, date_reference: datetime):
        """Configurações da entidade"""
        self.data_layer = DataLayerOptions.CLEAR
        self.path_prefix = "contas/saldo"
        self.filename = "saldo"
        self.file_handler = HandlerFactory.get_file_handler("parquet")
        self.storage_provider = AzureStorageProvider(container="datalake")
        self.save_by = SaveByDate(date_reference)
        self.primary_key = (self.Columns.CONTA,)

    @check(severity="error", each_row=True)
    def dentro_do_limite(self, df):
        """O valor não passa do limite."""
        return df.filter(pl.col("valor") > pl.col("limite"))


class SaldoRaw(Saldo):
    """O mesmo saldo, aberto no raw."""

    def __init__(self, date_reference: datetime):
        super().__init__(date_reference)
        self.data_layer = DataLayerOptions.RAW


class SaldoConferido(Saldo):
    """Com uma regra que olha o conjunto."""

    @check(severity="error")
    def soma_positiva(self, df):
        """A soma do dia é positiva."""
        return df if df["valor"].sum() <= 0 else df.clear()


@pytest.fixture
def lake(tmp_path):
    return LocalContainer(tmp_path / "lake", "datalake")


def _rows(*contas, **columns):
    size = len(contas)
    data = {
        "conta": list(contas), "titular": [NOME, NOME_2, None][:size] + [NOME] * (size - 3),
        "valor": [PyDecimal("10.50")] * size, "limite": [PyDecimal("100.00")] * size,
        "abertura": [date(2026, 12, 18)] * size, "movimento": [datetime(2026, 12, 18, 23, 59, 58, 123456)] * size,
        "apelido": [f"conta {c}" for c in contas],
    }
    return pl.DataFrame({name: values for name, values in {**data, **columns}.items() if values is not None})


def _write(lib, lake, frame, entity=Saldo, mode=WriteMode.OVERWRITE_PARTITION, mask=MASK):  # noqa: F811
    """Grava como o FlowBuilder grava: o alvo no Spark, em duas partes."""
    engine = SparkEngine(lib.spark)
    target = Target(entity, client=lake, mode=mode)
    data = engine.from_polars(frame).repartition(2) if isinstance(frame, pl.DataFrame) else frame
    return target.write(data, DAY.date(), lake, mask, spark=engine.writer(entity(DAY), lake))[0]


def _files(lake):
    return lake.list_paths("clear/contas/saldo") + lake.list_paths("raw/contas/saldo")


@spark_writes
def test_parts_are_masked_published_and_read_by_every_engine(lib, lake):  # noqa: F811
    entity = _write(lib, lake, _rows(1, 2, 3))
    path = entity.path_by_date()
    parts = entity.part_paths(path, lake)
    assert parts and not lake.exists(path)
    assert set(_files(lake)) == {*parts, path.removesuffix(".parquet") + "/_partes.json"}
    on_disk = [pq.read_table(io.BytesIO(lake.read_bytes(p))) for p in parts]
    assert NOME not in str([t.to_pylist() for t in on_disk])
    assert all(M.PARQUET_METADATA_KEY in M.parquet_marks(t.schema.metadata) for t in on_disk)  # o audit lake lê a marca no rodapé
    token = M.hmac_token(NOME, MASK.value, Category.IDENTIFIER)

    got = Saldo(DAY).read_data_by_date(lake, MASK).sort("conta")
    assert got["conta"].to_list() == [1, 2, 3] and got["titular"][0] == token and got["titular"][2] is None
    assert got["valor"].to_list() == [PyDecimal("10.50")] * 3 and got["abertura"][0] == date(2026, 12, 18)
    assert got["movimento"][0] == datetime(2026, 12, 18, 23, 59, 58, 123456)
    read = SparkEngine(lib.spark).read_source(Source(Saldo, client=lake), DAY.date(), lake, MASK)
    assert sorted((r.conta, r.titular) for r in read.collect())[0] == (1, token)
    assert entity.last_report.ok and entity.last_report.rows == 3
    names = {(r.column, r.rule) for r in entity.last_report.results}
    assert {("valor", "ge(0)"), ("apelido", "unique"), (None, "dentro_do_limite")} <= names


@spark_writes
def test_new_write_replaces_the_parts_and_a_single_file_replaces_them_all(lib, lake):  # noqa: F811
    first = _write(lib, lake, _rows(1, 2)).part_paths(Saldo(DAY).path_by_date(), lake)
    second = _write(lib, lake, _rows(7, 8)).part_paths(Saldo(DAY).path_by_date(), lake)
    assert second and not set(first) & set(second) and not set(first) & set(_files(lake))
    Saldo(DAY).write_data_by_date(_rows(9), lake, MASK)  # outro motor grava o arquivo único
    assert _files(lake) == [Saldo(DAY).path_by_date()]
    _write(lib, lake, _rows(4))  # e de volta: o arquivo único sai
    assert not lake.exists(Saldo(DAY).path_by_date())
    assert Saldo(DAY).read_data_by_date(lake, MASK)["conta"].to_list() == [4]


@spark_writes
def test_append_and_merge(lib, lake):  # noqa: F811
    Saldo(DAY).write_data_by_date(_rows(1, 2), lake, MASK)  # arquivo único gravado pelo Polars
    _write(lib, lake, _rows(3), mode=WriteMode.APPEND)
    _write(lib, lake, _rows(2, 4, valor=[PyDecimal("99.00")] * 2), mode=WriteMode.MERGE)
    got = Saldo(DAY).read_data_by_date(lake, MASK).sort("conta")
    assert dict(zip(got["conta"], got["valor"], strict=True)) == {
        1: PyDecimal("10.50"), 2: PyDecimal("99.00"), 3: PyDecimal("10.50"), 4: PyDecimal("99.00")}
    assert got["titular"][0] == M.hmac_token(NOME, MASK.value, Category.IDENTIFIER)  # não mascara de novo
    before = _files(lake)
    with pytest.raises(ContractError, match="duplicada em 1 chave"):
        _write(lib, lake, _rows(4, apelido=["outra"]), mode=WriteMode.APPEND)
    assert _files(lake) == before


@pytest.mark.parametrize("columns, message", [
    ({"conta": ["1", NOME, "3"]}, "1 de 3 linhas não converte para int"),
    ({"valor": [PyDecimal("-1"), PyDecimal("1"), PyDecimal("-2")]}, r"ge\(0\)"),
    ({"conta": [1, 1, 2]}, r"duplicada em 1 chave \(2 de 3 linhas\)"),
    ({"conta": [1, None, 2]}, "conta"),
    ({"apelido": ["a", "a", "b"]}, "unique"),
    ({"limite": [PyDecimal("1"), PyDecimal("1"), PyDecimal("100")]}, "dentro_do_limite"),
    ({"sobra": [1, 2, 3]}, "colunas fora do contrato: sobra"),
    ({"conta": None}, "coluna 'conta' do contrato não veio"),
])
@spark_writes
def test_contract_error_writes_nothing_and_keeps_what_was_there(lib, lake, columns, message):  # noqa: F811
    _write(lib, lake, _rows(9))
    before = _files(lake)
    with pytest.raises(ContractError, match=message) as caught:
        _write(lib, lake, _rows(1, 2, 3, **columns))
    assert NOME not in str(caught.value) and NOME not in str(caught.value.report.to_dict())
    assert _files(lake) == before and Saldo(DAY).read_data_by_date(lake, MASK)["conta"].to_list() == [9]


def test_same_report_as_the_write_without_spark(lib, lake):  # noqa: F811
    frame = _rows(1, 1, 2, valor=[PyDecimal("-1"), PyDecimal("500"), PyDecimal("3")], apelido=["a", "a", "a"])
    found = {}
    for name, write in (("spark", lambda: _write(lib, lake, frame)),
                        ("polars", lambda: Saldo(DAY).write_data_by_date(frame, lake, MASK))):
        with pytest.raises(ContractError) as caught:
            write()
        found[name] = sorted((r.rule, r.column, r.failed_rows, r.total_rows, r.severity) for r in caught.value.report.errors)
    assert found["spark"] == found["polars"] and len(found["spark"]) == 4


@spark_writes
def test_only_a_check_over_the_whole_target_comes_to_the_driver(lib, lake):  # noqa: F811
    with warnings.catch_warnings():
        warnings.simplefilter("error", DriverCheck)
        _write(lib, lake, _rows(1, 2))
    with pytest.warns(DriverCheck, match="soma_positiva"):
        _write(lib, lake, _rows(1, 2), entity=SaldoConferido)
    with pytest.warns(DriverCheck), pytest.raises(ContractError, match="soma_positiva"):
        _write(lib, lake, _rows(1, valor=[PyDecimal("0")]), entity=SaldoConferido)


@spark_writes
def test_raw_stays_open_on_disk_and_masked_when_read(lib, lake):  # noqa: F811
    entity = _write(lib, lake, _rows(1), entity=SaldoRaw)
    [saved] = [r for p in entity.part_paths(entity.path_by_date(), lake)
               for r in pq.read_table(io.BytesIO(lake.read_bytes(p))).to_pylist()]
    assert saved["titular"] == NOME
    token = M.hmac_token(NOME, MASK.value, Category.IDENTIFIER)
    assert SaldoRaw(DAY).read_data_by_date(lake, MASK)["titular"].to_list() == [token]
    read = SparkEngine(lib.spark).read_source(Source(SaldoRaw, client=lake), DAY.date(), lake, MASK)
    assert [r.titular for r in read.collect()] == [token]


@spark_writes
def test_entity_written_in_the_notebook_keeps_the_contract_on_the_nodes(lib, lake):  # noqa: F811
    """A classe que os nós não importam vai inteira: sem a classificação pessoal, o valor sairia aberto."""
    class NoNotebook(Saldo):
        """Entidade declarada no próprio notebook."""

        class Columns:
            CONTA = Column("conta", int, nullable=False)
            TITULAR = Column("titular", str, personal=Personal(Category.IDENTIFIER, purposes=[FATURAMENTO]))
            VALOR = Column("valor", Decimal(12, 2), rules=[rules.ge(0)])
            LIMITE = Column("limite", Decimal(12, 2))

    frame = _rows(1, 2).select("conta", "titular", "valor", "limite")
    entity = _write(lib, lake, frame, entity=NoNotebook)
    saved = str([pq.read_table(io.BytesIO(lake.read_bytes(p))).to_pylist() for p in entity.part_paths(entity.path_by_date(), lake)])
    assert NOME not in saved and NOME_2 not in saved and "h1:" in saved
    with pytest.raises(ContractError, match=r"ge\(0\)"):
        _write(lib, lake, frame.with_columns(valor=pl.lit(PyDecimal("-1"))), entity=NoNotebook)

    class RawNoNotebook(NoNotebook):
        """A leitura mascara do mesmo jeito."""

        def __init__(self, date_reference):
            super().__init__(date_reference)
            self.data_layer = DataLayerOptions.RAW

    RawNoNotebook(DAY).write_data_by_date(frame, lake, MASK)
    read = SparkEngine(lib.spark).read_source(Source(RawNoNotebook, client=lake), DAY.date(), lake, MASK).collect()
    assert all(r.titular.startswith("h1:") for r in read)


def test_node_with_another_contract_stops():
    from daedaluspy.lib_template.data.base.spark import WriteBatches

    batches = WriteBatches(Saldo(DAY), MASK, None)
    batches.personal = ("titular", "cpf")  # o driver conhece uma coluna pessoal que o contrato do nó não tem
    with pytest.raises(RuntimeError, match="versão da lib"):
        next(batches(iter(())))


@spark_writes
def test_failed_write_keeps_the_partition_and_leaves_nothing(lib, lake, monkeypatch):  # noqa: F811
    _write(lib, lake, _rows(9))
    before = _files(lake)

    def broken(self, batches):
        raise RuntimeError(f"disco cheio com {NOME}")
        yield

    from daedaluspy.lib_template.data.base import spark as module

    class Quebra(module.WriteBatches):
        __call__ = broken

    monkeypatch.setattr(module, "WriteBatches", Quebra)
    with pytest.raises(StorageError, match="A partição ficou como estava") as caught:
        _write(lib, lake, _rows(1, 2))
    assert NOME not in str(caught.value) and _files(lake) == before


@spark_writes
def test_empty_target_and_missing_key(lib, lake):  # noqa: F811
    entity = _write(lib, lake, SparkEngine(lib.spark).empty_frame(Saldo(DAY)))
    assert entity.part_paths(entity.path_by_date(), lake) and len(Saldo(DAY).read_data_by_date(lake, MASK)) == 0
    with pytest.raises(MaskKeyMissing):
        _write(lib, lake, _rows(1), mask=None)


@spark_writes
def test_merge_without_key_is_refused(lib, lake):  # noqa: F811
    class SemChave(Saldo):
        """Sem primary_key."""

        def __init__(self, date_reference):
            super().__init__(date_reference)
            self.primary_key = ()

    _write(lib, lake, _rows(1), entity=SemChave, mode=WriteMode.MERGE)  # partição nova: não há o que casar
    with pytest.raises(PipelineError, match="primary_key"):
        _write(lib, lake, _rows(2), entity=SemChave, mode=WriteMode.MERGE)


def test_targets_that_go_through_the_driver(lib, lake):  # noqa: F811
    writer = SparkWriter(lib.spark)
    csv = Saldo(DAY)
    csv.file_handler = HandlerFactory.get_file_handler("csv")
    assert writer.supports(Saldo(DAY), lake) and not writer.supports(csv, lake)

    class SemUri(LocalContainer):
        """Um emulador: só atende por HTTP."""

        def spark_uri(self, path):
            return f"http://127.0.0.1:10000/{path}"

    assert not writer.supports(Saldo(DAY), SemUri(lake.root, "datalake"))
    delta = Saldo(DAY)
    delta.file_handler = HandlerFactory.get_file_handler("delta")
    with pytest.warns(DriverCheck, match="delta-spark"):
        assert not writer.supports(delta, lake)
    assert Engine.SPARK.value == "spark"


class SaldoPorTitular(Saldo):
    """A chave é dado pessoal: o que está gravado é o token, e o que chega vem aberto."""

    def __init__(self, date_reference: datetime):
        super().__init__(date_reference)
        self.primary_key = (self.Columns.TITULAR,)


@pytest.mark.parametrize("motor", ["polars", pytest.param("spark", marks=spark_writes)])
def test_personal_key_matches_what_is_saved_as_token(lib, lake, motor):  # noqa: F811
    def write(frame, mode):
        if motor == "spark":
            return _write(lib, lake, frame, SaldoPorTitular, mode)
        return Target(SaldoPorTitular, client=lake, mode=mode).write(frame, DAY.date(), lake, MASK)

    write(_rows(1, 2), WriteMode.OVERWRITE_PARTITION)
    write(_rows(5), WriteMode.MERGE)
    got = SaldoPorTitular(DAY).read_data_by_date(lake, MASK)
    assert sorted(got["conta"]) == [2, 5] and got["titular"].n_unique() == 2
    with pytest.raises(ContractError, match="duplicada"):
        write(_rows(6, apelido=["outra"]), WriteMode.APPEND)


def _com_regra(attribute, rule, kind=str, column_rules=()):
    """Um saldo com uma regra sobre a coluna pessoal, que no arquivo só existe em token."""
    class Conta(BaseEntity):
        """Conta."""

        class Columns:
            CONTA = Column("conta", int, nullable=False)
            TITULAR = Column("titular", kind, rules=list(column_rules),
                             personal=Personal(Category.IDENTIFIER, purposes=[FATURAMENTO]))

        def __init__(self, date_reference: datetime):
            self.data_layer = DataLayerOptions.CLEAR
            self.path_prefix, self.filename = "contas/regra", "regra"
            self.file_handler = HandlerFactory.get_file_handler("parquet")
            self.storage_provider = AzureStorageProvider(container="datalake")
            self.save_by = SaveByDate(date_reference)
            self.primary_key = (self.Columns.CONTA,)

    if rule is not None:
        setattr(Conta, attribute, rule)
    return Conta


def _repetido(self, df):
    """Titular repetido."""
    return df.filter(pl.col("titular").is_duplicated())


def _de_teste_na_coluna(values):
    return values.str.contains("TESTE")


def _igual(values):
    return values.is_duplicated()


def _curto_demais(values):
    return values.str.len_chars() < 3


def _nome_curto(values):
    return values.str.len_chars() < 5


def _de_teste(self, df):
    """Titular de teste."""
    return df.filter(pl.col("titular").str.contains("TESTE"))


def _no_futuro(self, df):
    """Data no futuro."""
    return df.filter(pl.col("titular") > date(2026, 12, 18))


@pytest.mark.parametrize("mode", [WriteMode.APPEND, WriteMode.MERGE])
@pytest.mark.parametrize("rule, kind, column_rules, first, bad, good, message", [
    (check()(_repetido), str, (), NOME, NOME, NOME_2, "Titular repetido"),
    (None, str, (rules.unique(),), NOME, NOME, NOME_2, "unique"),
    (None, str, (Rule("nome_curto", "proprio", _nome_curto),), NOME, "Ana", NOME_2, "nome_curto"),
    (check()(_de_teste), str, (), NOME, "Conta TESTE", NOME_2, "Titular de teste"),
    (check(each_row=True)(_de_teste), str, (), NOME, "Conta TESTE", NOME_2, "Titular de teste"),
    (check(each_row=True)(_no_futuro), date, (), date(1990, 1, 1), date(2030, 1, 1), date(1991, 1, 1), "Data no futuro"),
], ids=["repetido", "unique", "regra própria", "valor", "por linha", "data"])
@pytest.mark.filterwarnings("ignore::daedaluspy.lib_template.data.base.DriverCheck")
def test_rule_on_a_personal_column_sees_old_and_new_rows(lib, lake, mode, rule, kind, column_rules, first, bad, good, message):  # noqa: F811
    """Era: a linha nova aberta nunca era igual ao token da antiga, e o Spark gravava o repetido sem aviso."""
    entity = _com_regra("regra", rule, kind, column_rules)
    entity(DAY).write_data_by_date(pl.DataFrame({"conta": [1], "titular": [first]}), lake, MASK)
    with pytest.raises(ContractError, match=message) as error:
        _write(lib, lake, pl.DataFrame({"conta": [2], "titular": [bad]}), entity, mode)
    assert str(bad) not in str(error.value)
    _write(lib, lake, pl.DataFrame({"conta": [3], "titular": [good]}), entity, mode)
    got = entity(DAY).read_data_by_date(lake, MASK).sort("conta")
    assert got["conta"].to_list() == [1, 3] and all(token.startswith("h1:") for token in got["titular"])


@pytest.mark.parametrize("bad", ["TESTE", "Io"])
def test_two_rules_with_the_same_name_both_count(lib, lake, bad):  # noqa: F811
    """Era: só a última regra de cada nome valia, e a linha que a primeira recusa era gravada sem aviso."""
    same = (Rule("f", "proprio", _de_teste_na_coluna), Rule("f", "proprio", _curto_demais))
    entity = _com_regra("mesmo_nome", None, str, same)
    entity(DAY).write_data_by_date(pl.DataFrame({"conta": [1], "titular": [NOME]}), lake, MASK)
    with pytest.raises(ContractError, match="f falhou"):
        _write(lib, lake, pl.DataFrame({"conta": [2], "titular": [bad]}), entity, WriteMode.APPEND)


def test_rule_on_the_token_counts_beside_another_of_the_same_name(lib, lake):  # noqa: F811
    """Era: a regra que vale no token era pulada, porque outra de mesmo nome já tinha rodado no valor aberto."""
    same = (Rule("f", "proprio", _de_teste_na_coluna), Rule("f", "proprio", _igual, applies_to_masked=True))
    entity = _com_regra("token", None, str, same)
    entity(DAY).write_data_by_date(pl.DataFrame({"conta": [1], "titular": [NOME]}), lake, MASK)
    with pytest.raises(ContractError, match="f falhou"):
        _write(lib, lake, pl.DataFrame({"conta": [2], "titular": [NOME]}), entity, WriteMode.APPEND)


@pytest.mark.filterwarnings("ignore::daedaluspy.lib_template.data.base.DriverCheck")
def test_whole_check_reads_the_saved_rows_in_the_type_of_the_contract(lib, lake):  # noqa: F811
    """Era: a coluna gravada como texto, e hoje inteira no contrato, chegava como texto à regra, que parava."""
    def alto(self, df):
        """Saldo alto demais."""
        return df.filter(pl.col("saldo") > 5)

    def entity(kind, rule):
        found = _com_regra("regra", rule)
        found.Columns.SALDO = Column("saldo", kind)
        return found

    entity(str, None)(DAY).write_data_by_date(pl.DataFrame({"conta": [1], "titular": [NOME], "saldo": ["1"]}), lake, MASK)
    now = entity(int, check()(alto))
    _write(lib, lake, pl.DataFrame({"conta": [2], "titular": [NOME_2], "saldo": [2]}), now, WriteMode.APPEND)
    assert now(DAY).read_data_by_date(lake, MASK).sort("conta")["saldo"].to_list() == [1, 2]


class SaldoComRegraQuebrada(Saldo):
    """A regra falha com o texto do valor na exceção."""

    @check(each_row=True)
    def titular_e_ano(self, df):
        """Nunca roda."""
        return df.filter(pl.col("titular").str.to_date("%Y").is_null())


@pytest.mark.parametrize("motor", ["polars", "spark"])
def test_error_inside_a_rule_never_shows_the_value(lib, lake, motor):  # noqa: F811
    with pytest.raises((TypeError, StorageError), match="titular_e_ano") as error:
        if motor == "spark":
            _write(lib, lake, _rows(1, 2), SaldoComRegraQuebrada)
        else:
            SaldoComRegraQuebrada(DAY).write_data_by_date(_rows(1, 2), lake, MASK)
    assert "Canarina" not in str(error.value) and error.value.__cause__ is None


def test_raw_keeps_the_column_the_contract_does_not_declare(lib, lake):  # noqa: F811
    """O raw é o dado de origem: acrescentar pelo Spark não pode apagar a coluna que já estava lá."""
    seen = {"observacao": ["veio da origem"], "quando": [datetime(2026, 12, 18, 23, 30)], "lista": [[1, 2]]}
    _write(lib, lake, _rows(1, **seen), entity=SaldoRaw)
    for number, mode in ((2, WriteMode.APPEND), (3, WriteMode.MERGE)):
        _write(lib, lake, _rows(number, observacao=[f"linha {number}"]), entity=SaldoRaw, mode=mode)
    files = [p for p in _files(lake) if p.endswith(".parquet")]
    kept = pl.concat([pl.read_parquet(io.BytesIO(lake.read_bytes(p))) for p in files], how="diagonal_relaxed").sort("conta")
    assert kept["observacao"].to_list() == ["veio da origem", "linha 2", "linha 3"]
    assert kept["quando"][0] == datetime(2026, 12, 18, 23, 30) and kept["lista"][0].to_list() == [1, 2]


@pytest.mark.parametrize("before, sql, expected", [
    ([{"cidade": "SP", "uf": "SP"}], "named_struct('uf', 'RJ', 'cidade', 'Niterói', 'pais', 'BR')",
     [{"cidade": "SP", "uf": "SP", "pais": None}, {"cidade": "Niterói", "uf": "RJ", "pais": "BR"}]),
    ([[1, 2]], "array(3, 4)", [[1, 2], [3, 4]]),
    ([123456789012345677], "5", [123456789012345677, 5]),
], ids=["campo novo", "lista", "inteiro"])
def test_append_keeps_the_nested_value_and_the_big_number(lib, tmp_path, before, sql, expected):  # noqa: F811
    """O que o Spark gravaria ao acrescentar: o campo entra pelo nome, e nenhum número muda."""
    client = LocalStorageProvider(tmp_path, "datalake").client()
    entity, writer = SaldoRaw(DAY), SparkWriter(lib.spark)
    entity.write_data_by_date(_rows(1, extra=before), client, MASK)
    arrived = lib.spark.createDataFrame(_rows(2).to_pandas()).selectExpr("*", f"{sql} as extra")
    combined = writer._combined(entity, arrived, entity.path_by_date(), client, "append", MASK)
    saved = writer._output(entity, combined, None, set()).orderBy("conta").toArrow().to_pylist()
    assert [row["extra"] for row in saved] == expected
