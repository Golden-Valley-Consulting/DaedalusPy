"""
Ponta a ponta do exemplo vendas contra o Azure Blob emulado (Azurite): o mesmo
``daedaluspy run`` do lake local, agora com ``AzureConfig.from_env`` abrindo um
``ContainerClient`` pela connection string do cofre recebido (o de variável de ambiente, em dev).

E2E-28: os cenários E2E-09..16 que fazem sentido em nuvem (run duas vezes,
``--until``, fonte ausente, ``show``, ``build``, ``backfill``, ``freshness`` vencida = 4) e
``audit lake``, ``privacy subject``, ``governance export`` e ``retention`` (plano e ``--apply``,
que apaga pelo ``StorageProvider.delete``) rodam no Azurite e no lake local, e o resultado
tem de ser o mesmo nos dois.

Marcado ``integration``; pulado com o motivo quando o Azurite não existe
(ver tests/cloud_fixtures.py: AZURITE_BLOB_BIN ou AZURITE_CONNECTION_STRING).
"""
from __future__ import annotations

import io
import json
import os
import re
import shutil
import sys
from contextlib import contextmanager
from datetime import date, datetime
from decimal import Decimal
from importlib import import_module
from pathlib import Path

import pytest

from daedaluspy.generators.render import stamped
from daedaluspy.lib_template import MANAGED_FILES
from daedaluspy.project.discovery import purge_modules
from tests.cloud_fixtures import azurite_container
from tests.frame_helpers import put
from tests.governance_helpers import cpf

pytest_plugins = ["tests.cloud_fixtures"]
pytestmark = pytest.mark.integration

EXAMPLE = Path(__file__).resolve().parent.parent / "examples" / "vendas"
PIPELINE = "vendas_venda_cliente_clear"
MASK_KEY = "chave-do-exemplo-com-mais-de-16"
DAY = datetime(2026, 12, 18)
NAMES = {1: "Ana Souza", 2: "Bruno Lima", 3: "Carla Dias"}
TARGET = "clear/vendas/venda_cliente/2026/12/2026.12.18/venda_cliente.parquet"


def _lake_and_key(local: bool = False, container: str = "datalake"):
    """O lake e a chave como o notebook monta (a lib desta cópia do exemplo já está no sys.path)."""
    from corp_data.config.config import AzureConfig, LocalConfig
    from corp_data.config.secrets import EnvSecretProvider
    from corp_data.governance.masks import MaskKey

    client = (LocalConfig.from_env(os.environ, container) if local
              else AzureConfig.from_env(os.environ, container, EnvSecretProvider(os.environ)))
    return client, MaskKey(MASK_KEY, origin="DATA_MASK_KEY do teste")


def _token(value: str) -> str:
    from daedaluspy.lib_template.governance.masks import hmac_token

    return hmac_token(value, MASK_KEY.encode())


@pytest.fixture
def project(tmp_path, monkeypatch, azurite):
    root = tmp_path / "vendas"
    shutil.copytree(EXAMPLE, root, ignore=shutil.ignore_patterns("__pycache__", ".daedaluspy", "lake"))
    for relative in MANAGED_FILES:  # a cópia recebe a base da lib desta versão
        (root / "corp_data" / relative).write_text(stamped(relative), encoding="utf-8")
    monkeypatch.delenv("LAKE_LOCAL_ROOT", raising=False)
    monkeypatch.delenv("AZURE_STORAGE_ACCOUNT_URL", raising=False)
    monkeypatch.setenv("DAEDALUS_ENV", "dev")
    monkeypatch.setenv("SECRETS_PROVIDER", "env")
    monkeypatch.setenv("AZURE_STORAGE_CONNECTION_STRING", azurite)
    monkeypatch.setenv("DATA_MASK_KEY", MASK_KEY)
    monkeypatch.setenv("DAEDALUSPY_RUN_RESULTS_DIR", str(tmp_path / "run_results"))
    container = azurite_container(azurite, "datalake")
    yield root, container
    container.delete_container()
    purge_modules("corp_data")
    purge_modules(PIPELINE)


def _seed(root: Path):
    import pandas as pd

    purge_modules("corp_data")
    sys.path.insert(0, str(root))
    try:
        from corp_data.data.raw.cliente import Cliente
        from corp_data.data.raw.pedido_venda import PedidoVenda

        client, mask = _lake_and_key()
        assert type(client).__name__ == "ContainerClient"
        pedidos = pd.DataFrame([
            {"id_pedido": i, "item": it, "cliente_id": c, "produto": p, "quantidade": q, "preco_unitario": Decimal(pr),
             "desconto": Decimal(d), "status": s, "data_pedido": date(2026, 12, 18)}
            for i, it, c, p, q, pr, d, s in [
                (1, 1, 1, "caneta", 2, "10.00", "0.00", "aberto"),
                (2, 1, 2, "caderno", 3, "30.00", "10.00", "faturado"),
                (3, 1, 3, "mochila", 4, "8.00", "0.00", "cancelado"),
            ]
        ])
        PedidoVenda(DAY).write_data_by_date(pedidos, client, mask)
        clientes = put(Cliente.fake(rows=3, seed=7), id_cliente=list(NAMES), nome=list(NAMES.values()),
                       email=["ana@example.com", "bruno@example.com", "carla@example.com"], uf=["SP", "BA", "RS"])
        Cliente(DAY).write_data_by_date(clientes, client, mask)
    finally:
        sys.path.remove(str(root))
        purge_modules("corp_data")


def test_vendas_pipeline_on_azurite(project, cli_runner, tmp_path):
    import pyarrow.parquet as pq

    root, container = project
    _seed(root)
    raw = sorted(b.name for b in container.list_blobs())
    assert raw == [
        "raw/meuerp/cliente/2026/12/2026.12.18/cliente.csv",
        "raw/meuerp/pedido_venda/2026/12/2026.12.18/pedido_venda.csv",
    ]

    result = cli_runner(["run", PIPELINE, "--date", "2026-12-18"], cwd=root)
    assert result["success"], result["stdout"] + result["stderr"]
    assert "OK em" in result["stdout"]
    run_results = json.loads((tmp_path / "run_results" / "run_results.json").read_text(encoding="utf-8"))
    assert run_results["status"] == "success"

    assert TARGET in {b.name for b in container.list_blobs(name_starts_with="clear/")}
    data = container.get_blob_client(TARGET).download_blob().readall()
    for name in NAMES.values():
        assert name.encode() not in data  # dado pessoal nunca grava aberto no clear
    table = pq.read_table(io.BytesIO(data))
    frame = table.to_pandas().sort_values(["id_pedido", "item"])
    assert list(frame["id_pedido"]) == [1, 2]
    assert list(frame["nome_cliente"]) == [_token(NAMES[1]), _token(NAMES[2])]
    assert list(frame["valor_liquido"]) == [Decimal("20.00"), Decimal("80.00")]
    metadata = {k.decode(): v.decode() for k, v in (table.schema.metadata or {}).items()}
    assert "nome_cliente" in json.dumps(metadata)  # colunas mascaradas marcadas no Parquet

    path = cli_runner(["path", "VendaCliente", "--date", "2026-12-18"], cwd=root)
    assert path["success"], path["stdout"] + path["stderr"]

    doctor = cli_runner(["doctor", "--connection"], cwd=root)
    assert doctor["success"], doctor["stdout"] + doctor["stderr"]
    assert "alcançável" in doctor["stdout"]


# ---------------------------------------------------------------------------
# E2E-28: E2E-09..16 e os comandos de LGPD e governança no Azurite, com o mesmo roteiro no
# lake local. Cada cenário roda nos dois lakes, confere o esperado em cada um e exige que o
# resultado (códigos de saída, arquivos no lake, dado lido pela lib, achados) seja igual.
# ---------------------------------------------------------------------------
DAYS = (16, 17, 18)
EMAILS = ("ana@example.com", "bruno@example.com", "carla@example.com")
CLIENTE_18 = "raw/meuerp/cliente/2026/12/2026.12.18/cliente.csv"
PEDIDO_17 = "raw/meuerp/pedido_venda/2026/12/2026.12.17/pedido_venda.csv"
PIPELINES = (PIPELINE, "fiscal_item_nota_fiscal_clear")


class Lake:
    """O exemplo vendas com o lake local (``LAKE_LOCAL_ROOT``) ou no Azurite (connection string)."""

    def __init__(self, kind, base, env, cli_runner, monkeypatch):
        self.kind = kind
        self.root = base / "vendas"
        shutil.copytree(EXAMPLE, self.root, ignore=shutil.ignore_patterns("__pycache__", ".daedaluspy", "lake"))
        for relative in MANAGED_FILES:
            (self.root / "corp_data" / relative).write_text(stamped(relative), encoding="utf-8")
        self.env = {
            "DAEDALUS_ENV": "dev", "SECRETS_PROVIDER": "env", "DATA_MASK_KEY": MASK_KEY,
            "DAEDALUSPY_RUN_RESULTS_DIR": str(base / "run_results"), **env,
        }
        self._cli, self._monkeypatch = cli_runner, monkeypatch

    @contextmanager
    def active(self, **overrides):
        """O ambiente deste lake (e só ele): a outra cópia do exemplo sai do sys.modules."""
        with self._monkeypatch.context() as patch:
            for name in ("LAKE_LOCAL_ROOT", "AZURE_STORAGE_CONNECTION_STRING", "AZURE_STORAGE_ACCOUNT_URL", "LAKE_CONTAINER"):
                patch.delenv(name, raising=False)
            for name, value in {**self.env, **overrides}.items():
                if value is None:
                    patch.delenv(name, raising=False)
                else:
                    patch.setenv(name, value)
            for module in ("corp_data", *PIPELINES):
                purge_modules(module)
            try:
                yield patch
            finally:
                for module in ("corp_data", *PIPELINES):
                    purge_modules(module)

    def cli(self, *args, stdin=None, **overrides):
        with self.active(**overrides) as patch:
            if stdin is not None:
                patch.setattr(sys, "stdin", io.StringIO(stdin))
            result = self._cli(list(args), cwd=self.root)
        result["out"] = result["stdout"] + result["stderr"]
        return result

    def json(self, *args, **kwargs):
        result = self.cli(*args, "--json", **kwargs)
        return result["returncode"], json.loads(result["stdout"])

    @contextmanager
    def lib(self, container=None):
        """(cliente do lake, AzureStorageProvider do container, chave) da lib desta cópia do exemplo."""
        with self.active():
            sys.path.insert(0, str(self.root))
            try:
                storage = import_module("corp_data.data.base")
                client, mask = _lake_and_key(self.kind == "local", container or "datalake")
                yield client, storage.AzureStorageProvider(container=container or "datalake"), mask
            finally:
                sys.path.remove(str(self.root))

    def files(self, container=None, prefix=""):
        """{caminho: etag} do container: o que está no lake, pelo mesmo StorageProvider da entidade."""
        with self.lib(container) as (client, provider, _mask):
            return {p: provider.stat(p, client).etag for p in provider.list_paths(prefix, client)}

    def write(self, path, data):
        with self.lib() as (client, provider, _mask):
            provider.save_data_buffer(data, path, client)

    def delete(self, path):
        with self.lib() as (client, provider, _mask):
            provider.delete(path, client)

    def seed(self):
        """Pedidos e clientes de 16 a 18/12, gravados pela lib; devolve os CPFs (os mesmos nos dois lakes)."""
        import pandas as pd

        with self.lib() as (client, _, mask):
            from corp_data.data.raw.cliente import Cliente
            from corp_data.data.raw.pedido_venda import PedidoVenda

            for day in DAYS:
                when = datetime(2026, 12, day)
                pedidos = pd.DataFrame([
                    {"id_pedido": i, "item": 1, "cliente_id": c, "produto": "caneta", "quantidade": q,
                     "preco_unitario": Decimal("10.00"), "desconto": Decimal(d), "status": s, "data_pedido": when.date()}
                    for i, c, q, d, s in [(1, 1, 2, "0.00", "aberto"), (2, 2, 3, "5.00", "faturado"), (3, 3, 1, "0.00", "cancelado")]
                ])
                PedidoVenda(when).write_data_by_date(pedidos, client, mask)
                clientes = put(Cliente.fake(rows=3, seed=7), id_cliente=[1, 2, 3], nome=list(NAMES.values()), email=list(EMAILS),
                               uf=["SP", "BA", "RS"],
                               data_cadastro=date(2020, 1, 1))  # além dos 5 anos de retenção em 2026-12-20
                Cliente(when).write_data_by_date(clientes, client, mask)
            return list(clientes["cpf"])

    def venda(self, day):
        """VendaCliente do dia, lida pela lib (mascarada), em registros ordenados."""
        with self.lib() as (client, _, mask):
            from corp_data.data.clear.venda_cliente import VendaCliente

            frame = VendaCliente(datetime(2026, 12, day)).read_data_by_date(client, mask)
        frame = frame.to_pandas().sort_values(["id_pedido", "item"]).reset_index(drop=True)
        return json.loads(frame.to_json(orient="records", date_format="iso"))


def _canaries(cpfs):
    return [*NAMES.values(), *EMAILS, *cpfs, *(f"{c[:3]}.{c[3:6]}.{c[6:9]}-{c[9:]}" for c in cpfs)]


@pytest.fixture
def lakes(tmp_path, monkeypatch, cli_runner, azurite):
    """Os dois lakes do E2E-28. O container ``datalake`` do Azurite nasce limpo em cada teste."""
    for name in ("datalake", "governanca"):
        container = azurite_container(azurite, name)
        container.delete_container()
        azurite_container(azurite, name)
    local = Lake("local", tmp_path / "local", {"LAKE_LOCAL_ROOT": str(tmp_path / "local" / "lake")}, cli_runner, monkeypatch)
    cloud = Lake("azurite", tmp_path / "azurite", {"AZURE_STORAGE_CONNECTION_STRING": azurite}, cli_runner, monkeypatch)
    cloud.blobs = azurite_container(azurite, "datalake")  # conferência direta pelo SDK, sem a lib
    yield local, cloud
    for module in ("corp_data", *PIPELINES):
        purge_modules(module)


LOG_FILE = re.compile(r"^(logs/[^/]+/)\d{4}/\d{2}/\d{4}\.\d{2}\.\d{2}/[^/]+_\d{6}_[0-9a-f]{8}\.json$")


def _comparable(result):
    """Os logs do run (um por execução, com hora e id no nome) entram pela pasta do pipeline, não pelo nome."""
    result = dict(result)
    for key in ("files", "objects"):
        if key in result:
            result[key] = sorted(LOG_FILE.sub(r"\1<log>", name) for name in result[key])
    return result


def _same_on_both(lakes, scenario):
    """Roda o cenário no lake local e no Azurite; o resultado tem de ser o mesmo (logs pela pasta)."""
    local, cloud = lakes
    expected = scenario(local)
    got = scenario(cloud)
    with local.lib() as (client, _, mask):
        assert type(client).__name__ == "LocalContainer"
    with cloud.lib() as (client, _, mask):
        assert type(client).__name__ == "ContainerClient"  # o roteiro da nuvem falou mesmo com o Azurite
    if "files" in got:
        assert sorted(b.name for b in cloud.blobs.list_blobs()) == got["files"]
    got, expected = _comparable(got), _comparable(expected)
    assert got == expected, f"Azurite diverge do lake local:\n{json.dumps(got, indent=1, default=str)}\n!=\n{json.dumps(expected, indent=1, default=str)}"
    return got


def _run_until_show_and_missing_partition(lake):
    """E2E-09, E2E-10, E2E-11 (partição ausente) e E2E-13."""
    cpfs = lake.seed()
    canaries = _canaries(cpfs)
    first = lake.cli("run", PIPELINE, "--date", "2026-12-18")
    assert first["returncode"] == 0, first["out"]
    venda = lake.venda(18)
    second = lake.cli("run", PIPELINE, "--date", "2026-12-18")
    assert second["returncode"] == 0 and lake.venda(18) == venda  # E2E-09: mesmo DataFrame nas duas execuções
    assert not any(name in json.dumps(venda) for name in NAMES.values())  # coluna pessoal em token
    path = lake.cli("path", "VendaCliente", "--date", "2026-12-18")
    target = "clear/vendas/venda_cliente/2026/12/2026.12.18/venda_cliente.parquet"
    assert path["returncode"] == 0 and target in path["stdout"] and target in lake.files()
    session = json.loads((Path(lake.env["DAEDALUSPY_RUN_RESULTS_DIR"]) / "run_results.json").read_text(encoding="utf-8"))
    assert session["status"] == "success"

    before = lake.files()
    until = lake.cli("run", PIPELINE, "--date", "2026-12-18", "--until", "AdicionaRegiao")
    assert until["returncode"] == 0 and "nada gravado" in until["out"] and "***" in until["out"]
    assert lake.files() == before  # E2E-10: nada gravado (mesmos arquivos e etags)
    nothing = lake.cli("run", PIPELINE, "--date", "2026-12-18", "--until", "Nada")
    assert nothing["returncode"] == 2 and "AdicionaRegiao" in nothing["out"]

    show = lake.cli("show", "Cliente", "--date", "2026-12-18")
    show_json = lake.cli("show", "Cliente", "--date", "2026-12-18", "--json")
    unmask = lake.cli("show", "Cliente", "--date", "2026-12-18", "--unmask")
    no_key = lake.cli("show", "Cliente", "--date", "2026-12-18", DATA_MASK_KEY=None)
    assert (show["returncode"], show_json["returncode"], unmask["returncode"], no_key["returncode"]) == (0, 0, 2, 1)
    for output in (until["out"], show["out"], show_json["out"], no_key["out"]):
        assert not [c for c in canaries if c in output]  # E2E-13: nada aberto em nenhuma saída

    lake.delete(CLIENTE_18)  # E2E-11: fonte ausente
    missing = lake.cli("run", PIPELINE, "--date", "2026-12-18")
    assert missing["returncode"] == 1 and CLIENTE_18 in missing["out"]
    assert lake.files()[target] == before[target]  # o alvo anterior fica intacto
    return {
        "codes": [first["returncode"], second["returncode"], until["returncode"], nothing["returncode"],
                  show["returncode"], unmask["returncode"], no_key["returncode"], missing["returncode"]],
        "venda": venda,
        "files": sorted(lake.files()),
    }


def _build_backfill_and_freshness(lake):
    """E2E-14 (build), E2E-15 (backfill) e E2E-16 (freshness, vencida = 4)."""
    lake.seed()
    code, build = lake.json("build", PIPELINE, "--date", "2026-12-18")
    assert code == 0, build
    code, backfill = lake.json("backfill", PIPELINE, "--from", "2026-12-16", "--to", "2026-12-18")
    assert code == 0 and backfill["result"]["dates"] == dict.fromkeys(("2026-12-16", "2026-12-17", "2026-12-18"), "OK")
    clear = sorted(lake.files(prefix="clear"))
    assert len(clear) == 3

    before = lake.files()
    dry = lake.cli("backfill", PIPELINE, "--from", "2026-12-16", "--to", "2026-12-18", "--dry-run")
    assert dry["returncode"] == 0 and lake.files() == before
    reversed_dates = lake.cli("backfill", PIPELINE, "--from", "2026-12-18", "--to", "2026-12-16")
    assert reversed_dates["returncode"] == 2

    lake.delete(PEDIDO_17)
    code, partial = lake.json("backfill", PIPELINE, "--from", "2026-12-16", "--to", "2026-12-18")
    assert code == 1 and partial["result"]["failed_dates"] == ["2026-12-17"]
    assert any("--dates 2026-12-17" in (e["fix"] or "") for e in partial["errors"])
    assert any(PEDIDO_17 in e["message"] for e in partial["errors"])

    fresh = lake.cli("freshness", "--select", "VendaCliente")
    late, report = lake.json("freshness", "--select", "VendaCliente", "--now", "2027-03-01T00:00:00Z")
    assert fresh["returncode"] == 0 and late == 4
    return {
        "codes": [build["exit_code"], backfill["exit_code"], dry["returncode"], reversed_dates["returncode"],
                  partial["exit_code"], fresh["returncode"], late],
        "build": [(r["node"], r["phase"], r["status"]) for r in build["result"]["results"]],
        "backfill": partial["result"]["dates"],
        "freshness": [(e["entity"], e["status"]) for e in report["result"]["entities"]],
        "clear": clear,
    }


def _audit_subject_export_and_retention(lake):
    """audit lake (com achados), privacy subject, governance export e retention (plano e --apply)."""
    import pandas as pd

    cpfs = lake.seed()
    assert lake.cli("backfill", PIPELINE, "--from", "2026-12-16", "--to", "2026-12-18")["returncode"] == 0
    lake.write("raw/sem_dono/2026/x.csv", b"a;b\n1;2\n")  # órfão (LAKE-02)
    gravado_sem_lib = pd.DataFrame({"id_pedido": [9], "item": [1], "nome_cliente": ["Ana Souza"]})
    lake.write("clear/vendas/venda_cliente/2026/12/2026.12.15/venda_cliente.parquet", gravado_sem_lib.to_parquet())

    before = lake.files()
    code, audit = lake.json("audit", "lake", "--date", "2026-12-18")
    assert code == 3, audit
    assert lake.files() == before  # somente leitura
    findings = sorted({(f["code"], f["entity"], f["path"]) for f in audit["result"]["findings"]}, key=str)
    # órfão do raw: o nome pode ser o de origem (AUD-36), então sai ***, com a pasta e a extensão
    assert [(c, p) for c, _, p in findings if c == "LAKE-02"] == [("LAKE-02", "raw/sem_dono/2026/***.csv")]
    assert ("LAKE-05", "VendaCliente", "clear/vendas/venda_cliente/2026/12/2026.12.15/venda_cliente.parquet") in findings
    code, whole = lake.json("audit", "cloud", "--date", "2026-12-18")
    opened = {(f["entity"], f["column"]) for f in whole["result"]["findings"] if f["code"] == "CLOUD-04"}
    assert code == 3 and ("VendaCliente", "nome_cliente") in opened and "Ana Souza" not in json.dumps(whole)
    lake.delete("clear/vendas/venda_cliente/2026/12/2026.12.15/venda_cliente.parquet")
    lake.delete("raw/sem_dono/2026/x.csv")
    code, whole = lake.json("audit", "cloud", "--date", "2026-12-18", "--publish")
    status = {e["entity"]: e["status"] for e in whole["result"]["entities"]}
    assert code == 0 and status["VendaCliente"] == status["Cliente"] == "conforme", whole
    published = whole["result"]["published"][0].partition("/")[2]
    assert published.startswith("_control/audit/") and published in lake.files()
    lake.delete(published)

    code, subject = lake.json("privacy", "subject", "--from", "2026-12-16", "--to", "2026-12-18", stdin=cpfs[0])
    assert code == 0 and subject["result"]["result"] == "found"
    found = {name: item["partitions"] for name, item in subject["result"]["found"].items()}
    assert set(found) == {"Cliente", "VendaCliente"} and all(len(p) == 3 for p in found.values())
    unknown, _ = lake.json("privacy", "subject", stdin="52998224725")
    assert unknown == 0
    assert not [c for c in _canaries(cpfs) if c in json.dumps(subject)]

    code, local_export = lake.json("governance", "export", "--to", str(lake.root.parent / "gov"), "--date", "2026-12-20")
    assert code == 0
    code, lake_export = lake.json("governance", "export", "--to", "lake:governanca/gov", "--lib", "corp_data", "--date", "2026-12-20")
    assert code == 0 and lake_export["result"]["counts"] == local_export["result"]["counts"]
    exported = sorted(lake.files("governanca"))
    assert exported == sorted(f"gov/{f}" for f in lake_export["result"]["files"])

    before = lake.files()
    code, plan = lake.json("retention", "--select", "Cliente", "--date", "2026-12-20")
    assert code == 0 and lake.files() == before  # plano não grava
    code, applied = lake.json("retention", "--select", "Cliente", "--date", "2026-12-20", "--apply")
    assert code == 0
    after = lake.files()
    assert not [p for p in after if p.startswith("raw/meuerp/cliente/")]  # StorageProvider.delete em cada partição
    assert "_control/retention/corp_data.data.raw.cliente.Cliente.json" in after
    code, again = lake.json("retention", "--select", "Cliente", "--date", "2026-12-20", "--apply")
    assert code == 0 and all(not item["rows"] for p in again["result"]["plans"] for item in p["items"])
    return {
        "audit": findings,
        "subject": found,
        "export": local_export["result"]["counts"],
        "exported": exported,
        "plan": [(i["path"], i["action"], i["rows"]) for p in plan["result"]["plans"] for i in p["items"]],
        "applied": [(i["path"], i["status"]) for p in applied["result"]["plans"] for i in p["items"]],
        "files": sorted(after),
    }


def test_e2e_run_until_show_and_missing_partition_match_local(lakes):
    result = _same_on_both(lakes, _run_until_show_and_missing_partition)
    assert result["codes"] == [0, 0, 0, 2, 0, 2, 1, 1]


def test_e2e_build_backfill_and_freshness_match_local(lakes):
    result = _same_on_both(lakes, _build_backfill_and_freshness)
    assert result["codes"] == [0, 0, 0, 2, 1, 0, 4]
    assert result["backfill"] == {"2026-12-16": "OK", "2026-12-17": "FALHOU", "2026-12-18": "OK"}


def test_e2e_audit_subject_export_and_retention_match_local(lakes):
    result = _same_on_both(lakes, _audit_subject_export_and_retention)
    assert len(result["export"]) == 8 and result["plan"] and all(status == "feito" for _, status in result["applied"])


def test_e2e_export_to_missing_container_is_a_storage_error(lakes):
    """AUD-25: container ausente no Azurite sai em quatro partes, com exit 1, e não como "erro interno"."""
    _, cloud = lakes
    result = cloud.cli("governance", "export", "--to", "lake:semcontainer/gov", "--lib", "corp_data",
                       "--date", "2026-12-20")
    assert result["returncode"] == 1, result["out"]
    err = result["stderr"]
    assert "erro interno" not in err
    assert ("ERRO [execução] governance export não gravou em azure:semcontainer/gov: StorageContainerMissing: "
            "O container 'semcontainer' não existe ou não é visível para a identidade em uso") in err
    assert "  onde:     azure:semcontainer/gov/gov_entity/snapshot_date=2026-12-20/gov_entity.parquet" in err
    assert "  corrigir: crie o container (ou corrija o destino)" in err and "doctor --connection" in err
    assert "Nada foi gravado no lake." in err


# ---------------------------------------------------------------------------
# 2.1 no Azurite: o arquivo a arquivo do exemplo grava item_nota_fiscal_<timestamp>.parquet; o XML com
# nome de pessoa e CPF no nome fica no raw, e o resultado é o mesmo do lake local.
# ---------------------------------------------------------------------------
NFE = "fiscal_item_nota_fiscal_clear"
NFE_CPF = cpf("739182645")  # fictício, com o dígito verificador calculado na hora
NFE_NAMES = ("Curriculo Maria Ficticia Souza.xml", f"nota_{NFE_CPF[:3]}_{NFE_CPF[3:6]}_{NFE_CPF[6:9]}_{NFE_CPF[9:]}.xml",
             "nfe_003.xml")
NFE_CLEAR = "clear/fiscal/item_nota_fiscal/2026/12/2026.12.18/"
STAMP = re.compile(r"\d{8}T\d{12}Z")


def _nfe_leaks(text: str) -> bool:
    return "Ficticia" in text or NFE_CPF[:3] + "_" + NFE_CPF[3:6] in text or NFE_CPF in text


def _stamped(names) -> list:
    """Os nomes com o instante trocado por <ts>: o local e o Azurite rodam em instantes diferentes."""
    return sorted(STAMP.sub("<ts>", n) for n in names)


def _output_names(lake):
    from tests.test_example_nfe import DAY as NFE_DAY

    with lake.active():
        sys.path[:0] = [str(lake.root), str(lake.root / "sparkJobsFiles")]
        try:
            from corp_data.data.raw.nota_fiscal_xml import NotaFiscalXml
            from fiscal_item_nota_fiscal_clear.tests.nfe_exemplo import nfe_xml

            client, mask = _lake_and_key(lake.kind == "local")
            for number, name in enumerate(NFE_NAMES, start=1):
                NotaFiscalXml(NFE_DAY).write_data_by_file(
                    nfe_xml(f"3526121122233300018155001000000000{number}{number}", [("P1", "Caneta", "1", "1.00", "1.00")]),
                    name, client, mask)
        finally:
            del sys.path[:2]

    def clear():
        return {p for p in lake.files() if p.startswith(NFE_CLEAR)}

    first = lake.cli("run", NFE, "--date", "2026-12-18")
    assert first["returncode"] == 0, first["out"]
    before = clear()
    by_raw = lake.cli("run", NFE, "--date", "2026-12-18", "--file", NFE_NAMES[0])  # pelo nome no raw
    (forced,) = clear() - before
    by_output = lake.cli("run", NFE, "--date", "2026-12-18", "--file", forced.rsplit("/", 1)[-1])  # pelo nome da saída
    assert forced not in clear() and len(clear()) == 3
    missing = lake.cli("run", NFE, "--date", "2026-12-18", "--file", "Curriculo Maria Ficticia Souza 2.xml")
    audit = lake.cli("audit", "lake", "--date", "2026-12-18")
    outputs = [first["out"], by_raw["out"], by_output["out"], missing["out"], audit["out"]]
    files = lake.files()
    outside = [p for p in files if not p.startswith("raw/")]
    assert not [p for p in outside if _nfe_leaks(p)]
    with lake.lib() as (client, provider, _mask):
        contents = {p: provider.get_data_buffer(p, client).getvalue() for p in outside}
    assert not [p for p, data in contents.items() if _nfe_leaks(data.decode("utf-8", "replace"))]
    import pyarrow.parquet as pq

    ledger = pq.read_table(io.BytesIO(contents[f"_control/{NFE}/arquivos.parquet"])).to_pylist()
    assert "file" not in ledger[0] and "path" not in ledger[0]
    assert sorted(row["output_path"] for row in ledger) == sorted(clear())
    results = Path(lake.env["DAEDALUSPY_RUN_RESULTS_DIR"])
    outputs += [p.read_text(encoding="utf-8") for p in results.rglob("*.json")]
    assert not [o for o in outputs if _nfe_leaks(o)]
    return {"codes": [first["returncode"], by_raw["returncode"], by_output["returncode"], missing["returncode"],
                      audit["returncode"]],
            "ledger": _stamped(row["output_name"] for row in ledger), "objects": _stamped(files)}


def test_e2e_output_names_keep_person_and_cpf_in_raw(lakes):
    result = _same_on_both(lakes, _output_names)
    assert result["codes"] == [0, 0, 0, 2, 0]
    assert result["ledger"] == ["item_nota_fiscal_<ts>.parquet"] * 3
    clear = [p for p in result["objects"] if p.startswith(NFE_CLEAR)]
    assert clear == [NFE_CLEAR + "item_nota_fiscal_<ts>.parquet"] * 3
