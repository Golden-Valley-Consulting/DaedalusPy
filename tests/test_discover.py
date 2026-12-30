"""``daedaluspy discover``: o rascunho das entidades a partir de um lake ou banco que já existe."""
import json
from datetime import date
from pathlib import Path

import polars as pl
import pytest

from daedaluspy.governance.discover import (
    NotDescribed,
    class_name,
    csv_format,
    describe_columns,
    infer_text,
    json_columns,
    personal_note,
)
from daedaluspy.lib_template import TEMPLATE_VERSION
from tests.governance_helpers import cpf

pytest_plugins = ["tests.cli_fixtures"]
pytestmark = pytest.mark.usefixtures("cli_env")

CPFS = [cpf(n) for n in ("123456789", "987654321", "111222333")]
EMAILS = ["ana@example.com", "bruno@example.com", "carla@example.com"]
DAY = "2026/12/2026.12.18"


def _write(root: Path, path: str, frame: pl.DataFrame) -> None:
    target = root / "lake" / "datalake" / path
    target.parent.mkdir(parents=True, exist_ok=True)
    frame.write_parquet(target) if path.endswith(".parquet") else frame.write_csv(target)


@pytest.fixture
def lib(temp_workspace, cli_runner, tmp_path, monkeypatch):
    monkeypatch.setenv("LAKE_LOCAL_ROOT", str(temp_workspace / "lake"))
    assert cli_runner(["create-lib", "shop"])["success"]
    return temp_workspace


@pytest.fixture
def lake(lib):
    people = pl.DataFrame({"id": [1, 2, 3], "doc": CPFS, "ctt": EMAILS, "valor": ["10.50", "3.10", "7"],
                           "codigo": ["001", "002", "003"], "dt": ["25/12/2026", "01/12/2026", "02/12/2026"]})
    _write(lib, f"raw/erp/pessoas/{DAY}/pessoas.csv", people)
    _write(lib, f"clear/erp/vendas/{DAY}/vendas.parquet", pl.DataFrame({"id": [1], "dia": [date(2026, 12, 18)], "total": [1.5]}))
    _write(lib, f"raw/erp/extratos/{DAY}/extrato_{CPFS[0]}.csv", people)
    _write(lib, f"raw/erp/extratos/{DAY}/extrato_{CPFS[1]}.csv", people)
    _write(lib, "exportacoes/clientes_2025.csv", people)
    _write(lib, "exportacoes/clientes_2026.csv", people)
    return lib


def _discover(cli_runner, *args, cloud="azure", container="datalake"):
    result = cli_runner(["discover", "--cloud", cloud, "--container", container, *args, "--json"])
    text = result["stdout"] + result["stderr"]
    for secret in (*CPFS, *EMAILS):
        assert secret not in text
    assert result["success"], text
    return json.loads(result["stdout"])["result"]


def test_lake_drafts_outside_and_no_value_leaks(lake, cli_runner):
    found = {f["where"]: f for f in _discover(cli_runner)["found"]}

    people = found["raw/erp/pessoas"]
    assert (people["status"], people["entity"], people["tier"]) == ("draft", "Pessoas", "raw")
    types = {c["name"]: (c["type"], c["personal"]) for c in people["columns"]}
    assert types == {"id": ("int", False), "doc": ("str", True), "ctt": ("str", True), "valor": ("decimal(18, 2)", False),
                     "codigo": ("str", False), "dt": ("date", False)}
    assert found["clear/erp/vendas"]["entity"] == "Vendas"
    outside = found["exportacoes"]
    assert (outside["status"], outside["files"]) == ("outside", 2) and "raw/" in outside["reason"]

    code = (lake / "shop" / "data" / "raw" / "pessoas.py").read_text(encoding="utf-8")
    assert 'DT = Column("dt", date, date_format="%d/%m/%Y")' in code
    assert "personal=Personal(Category.TODO)" in code and "Decimal(18, 2)" in code
    files = (lake / "shop" / "data" / "raw" / "extratos.py").read_text(encoding="utf-8")
    assert "SaveByFile(date_reference)" in files and "self.filename = None" in files
    for path in (lake / "shop").rglob("*.py"):
        assert not any(secret in path.read_text(encoding="utf-8") for secret in (*CPFS, *EMAILS))


def test_drafts_load_read_the_data_and_are_declared_the_second_time(lake, cli_runner):
    _discover(cli_runner)
    unit = cli_runner(["test", "--unit"])
    assert unit["success"], unit["stdout"] + unit["stderr"]
    shown = cli_runner(["show", "Pessoas", "--date", "2026-12-18"])
    assert shown["success"], shown["stdout"] + shown["stderr"]
    assert "***" in shown["stdout"] and CPFS[0] not in shown["stdout"]
    again = {f["where"]: f["status"] for f in _discover(cli_runner)["found"]}
    assert again["raw/erp/pessoas"] == "declared" and "draft" not in again.values()


def test_dry_run_and_existing_file_are_left_alone(lake, cli_runner):
    result = _discover(cli_runner, "--dry-run")
    assert result["dry_run"] and result["files"]
    assert not (lake / "shop" / "data" / "raw" / "pessoas.py").exists()
    assert not (lake / ".daedaluspy" / "discover.json").exists()

    mine = lake / "shop" / "data" / "raw" / "pessoas.py"
    mine.parent.mkdir(parents=True, exist_ok=True)
    mine.write_text("# meu\n", encoding="utf-8")
    assert _discover(cli_runner)["existing"] == ["Pessoas"]
    assert mine.read_text(encoding="utf-8") == "# meu\n"


def test_metadata_only_reads_no_value(lake, cli_runner):
    result = _discover(cli_runner, "--metadata-only", "--dry-run", "--prefix", "raw/erp/pessoas")
    (people,) = result["found"]
    assert not people["values_sampled"]
    assert {c["type"] for c in people["columns"]} == {"str"} and not any(c["personal"] for c in people["columns"])


def test_unreadable_file_stays_in_the_inventory(lib, cli_runner):
    target = lib / "lake" / "datalake" / "raw" / "erp" / "ruim" / DAY / "ruim.parquet"
    target.parent.mkdir(parents=True)
    target.write_bytes(b"nada")
    (bad,) = _discover(cli_runner)["found"]
    assert bad["status"] == "outside" and "não abriu" in bad["reason"]


def _write_bytes(root: Path, path: str, content: bytes) -> None:
    target = root / "lake" / "datalake" / path
    target.parent.mkdir(parents=True, exist_ok=True)
    target.write_bytes(content)


@pytest.mark.parametrize("separator, encoding, code", [
    (";", "cp1252", 'get_file_handler("csv", separator=";", encoding="cp1252")'),
    (";", "utf-8", 'get_file_handler("csv", separator=";")'),
    ("\t", "utf-8", 'get_file_handler("csv", separator="\\t")'),
    (",", "cp1252", 'get_file_handler("csv", encoding="cp1252")'),
])
def test_csv_exported_by_excel_is_drafted_and_read(lib, cli_runner, separator, encoding, code):
    frame = pl.DataFrame({"id": [1, 2, 3], "doc": CPFS, "cidade": ["São Paulo", "Avaré", "Itú"]})
    _write_bytes(lib, f"raw/erp/lojas/{DAY}/lojas.csv", frame.write_csv(separator=separator).encode(encoding))
    (stores,) = _discover(cli_runner)["found"]
    assert (stores["status"], [c["name"] for c in stores["columns"] if c["personal"]]) == ("draft", ["doc"])
    assert code in (lib / "shop" / "data" / "raw" / "lojas.py").read_text(encoding="utf-8")
    assert cli_runner(["test", "--unit"])["success"]
    shown = cli_runner(["show", "Lojas", "--date", "2026-12-18"])
    assert shown["success"] and "São Paulo" in shown["stdout"] and CPFS[0] not in shown["stdout"]


def test_json_and_excel_give_the_real_columns(lib, cli_runner):
    pytest.importorskip("openpyxl")
    records = [{"id": 1, "ctt": EMAILS[0], "total": 1.5, "dia": "2026-12-18", "itens": [1]}, {"id": 2, "ctt": EMAILS[1], "ativo": True}]
    _write_bytes(lib, f"raw/erp/pedidos/{DAY}/pedidos.json", json.dumps(records).encode())
    _write_bytes(lib, f"raw/erp/dentro/{DAY}/dentro.json", json.dumps({"data": records}).encode())
    target = lib / "lake" / "datalake" / "raw" / "erp" / "metas" / DAY / "metas.xlsx"
    target.parent.mkdir(parents=True)
    pl.DataFrame({"loja": ["001", "002"], "meta": ["10", "20"], "doc": CPFS[:2]}).to_pandas().to_excel(target, index=False)
    found = {f["where"]: f for f in _discover(cli_runner)["found"]}

    orders = found["raw/erp/pedidos"]
    assert {c["name"]: (c["type"], c["personal"]) for c in orders["columns"]} == {
        "id": ("int", False), "ctt": ("str", True), "total": ("float", False), "dia": ("date", False), "ativo": ("bool", False)}
    assert orders["nested_columns"] == ["itens"]
    assert found["raw/erp/dentro"]["status"] == "outside" and "primeiro nível" in found["raw/erp/dentro"]["reason"]
    goals = found["raw/erp/metas"]
    assert {c["name"]: (c["type"], c["personal"]) for c in goals["columns"]} == {
        "loja": ("str", False), "meta": ("int", False), "doc": ("str", True)}
    assert cli_runner(["test", "--unit"])["success"]
    shown = cli_runner(["show", "Metas", "--date", "2026-12-18"])
    assert shown["success"] and "001" in shown["stdout"] and CPFS[0] not in shown["stdout"]


def test_old_base_asks_for_the_upgrade(lib, cli_runner):
    base = lib / "shop" / "data" / "base" / "__init__.py"
    base.write_text(base.read_text(encoding="utf-8").replace(f" v{TEMPLATE_VERSION} ", " v2.2.0 ", 1), encoding="utf-8")
    result = cli_runner(["discover", "--cloud", "azure", "--container", "datalake", "--json"])
    assert json.loads(result["stdout"])["errors"][0]["code"] == "LIB_OUTDATED"


def test_csv_format_and_json_columns():
    assert csv_format(b'"a;b",c\n1,2\n')[1:] == (",", "utf-8")
    assert csv_format("\ufeffa;b\r\n1;2\r\n".encode()) == ("a;b\r\n1;2\r\n", ";", "utf-8")
    with pytest.raises(NotDescribed):
        csv_format(b"a,b\n\x81,1\n")
    kinds, sample, nested = json_columns([{"n": 1, "m": "x"}, {"n": 1.5, "m": 2, "o": {}}], 10)
    assert (kinds, nested, sample.height) == ({"n": "real", "m": "texto"}, ["o"], 2)
    with pytest.raises(NotDescribed):
        json_columns([], 10)


def test_same_name_in_two_folders_gives_two_classes(lib, cli_runner):
    for system in ("erp", "crm"):
        _write(lib, f"raw/{system}/cliente/{DAY}/cliente.csv", pl.DataFrame({"id": [1]}))
    names = sorted(f["entity"] for f in _discover(cli_runner)["found"])
    assert names == ["Cliente", "ErpCliente"]
    assert cli_runner(["test", "--unit"])["success"]


def test_delta_folder_is_sampled(lib, cli_runner):
    pytest.importorskip("deltalake")
    target = lib / "lake" / "datalake" / "raw" / "erp" / "saldos" / "saldos"
    target.mkdir(parents=True)
    pl.DataFrame({"id": [1, 2, 3], "doc": CPFS}).write_delta(str(target))
    (table,) = _discover(cli_runner)["found"]
    assert (table["status"], table["entity"], table["values_sampled"]) == ("draft", "Saldos", True)
    assert [c["name"] for c in table["columns"] if c["personal"]] == ["doc"]
    assert cli_runner(["test", "--unit"])["success"]


def test_database_tables(lib, cli_runner):
    sa = pytest.importorskip("sqlalchemy")
    folder = lib / "lake" / "_sql"
    folder.mkdir(parents=True)
    engine = sa.create_engine(f"sqlite:///{(folder / 'erp.db').as_posix()}")
    with engine.begin() as connection:
        connection.execute(sa.text('CREATE TABLE "dbo.Clientes" ("IdCliente" INTEGER PRIMARY KEY, "Documento" VARCHAR(14), '
                                   '"Nome Completo" VARCHAR(80), "NomeCliente" VARCHAR(80))'))
        connection.execute(sa.text('CREATE TABLE "dbo.Tab Ruim" (id INTEGER)'))
        for i, number in enumerate(CPFS):
            connection.execute(sa.text('INSERT INTO "dbo.Clientes" VALUES (:i, :d, :n, :n)'), {"i": i, "d": number, "n": "x"})
    engine.dispose()

    result = _discover(cli_runner, "--schema", "dbo", cloud="tsql", container="erp")
    found = {f["where"]: f for f in result["found"]}
    clients = found["erp.dbo.Clientes"]
    assert (clients["status"], clients["entity"], clients["primary_key"]) == ("draft", "Clientes", ["IdCliente"])
    assert [c["name"] for c in clients["columns"] if c["personal"]] == ["Documento", "NomeCliente"]
    assert clients["skipped_columns"] == ["Nome Completo"]
    assert found["erp.dbo.Tab Ruim"]["status"] == "outside"
    code = (lib / "shop" / "data" / "raw" / "clientes.py").read_text(encoding="utf-8")
    assert 'TSQLStorageProvider(database="erp", schema="dbo", table="Clientes")' in code
    assert cli_runner(["test", "--unit"])["success"]
    again = _discover(cli_runner, "--schema", "dbo", cloud="tsql", container="erp")
    assert {f["where"]: f["status"] for f in again["found"]}["erp.dbo.Clientes"] == "declared"


@pytest.mark.parametrize("args, code", [
    (["--cloud", "azure", "--container", "datalake", "--schema", "x"], "SCHEMA_ONLY_TABLES"),
    (["--cloud", "tsql", "--container", "erp", "--schema", "dbo", "--prefix", "raw"], "PREFIX_ONLY_LAKE"),
    (["--cloud", "azure", "--container", "datalake", "--sample-rows", "0"], "SAMPLE_ROWS"),
])
def test_usage_errors(lib, cli_runner, args, code):
    result = cli_runner(["discover", *args, "--json"])
    payload = json.loads(result["stdout"])
    assert payload["exit_code"] == 2 and payload["errors"][0]["code"] == code


@pytest.mark.parametrize("values, expected", [
    (["1", "20"], ("int", None)), (["01", "20"], ("str", None)), (["1.5", "2"], ("decimal(18, 1)", None)),
    (["true", "False"], ("bool", None)), (["2026-01-02"], ("date", None)), (["2026-01-02 10:00"], ("datetime", None)),
    (["01/02/2026"], ("str", None)), (["31/01/2026"], ("date", "%d/%m/%Y")), (["01/31/2026"], ("date", "%m/%d/%Y")),
    ([None, ""], ("str", None)), (["1,5"], ("str", None)),
])
def test_infer_text_never_guesses(values, expected):
    assert infer_text(pl.Series(values, dtype=pl.String)) == expected


def test_personal_by_value_and_by_name():
    assert "CPF" in personal_note("x", pl.Series([int(c) for c in CPFS]))
    assert "celular" in personal_note("x", pl.Series(["(11) 98765-4321", None]))
    assert personal_note("NomeCliente", None) and not personal_note("nome_produto", pl.Series(["caneta"]))
    columns, skipped = describe_columns({"doc": "inteiro", "a b": "texto", "DOC": "texto", CPFS[0]: "texto"},
                                        pl.DataFrame({"doc": [int(c) for c in CPFS]}))
    assert [(c.name, c.dtype, c.personal) for c in columns] == [("doc", "str", True)]
    assert skipped == ["a b", "DOC", "***"] or skipped[-1] != CPFS[0]


def test_class_name():
    assert [class_name(n) for n in ("SC5010", "tb-pedidos 2026", "Ação", "9lives")] == ["Sc5010", "TbPedidos2026", "Acao", "Dado9lives"]
