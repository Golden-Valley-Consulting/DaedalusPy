"""``audit cloud``: a nuvem inteira contra o código, com um veredito por entidade; e os achados novos do ``audit lake``."""
from __future__ import annotations

import io
import json
from datetime import date, datetime, timedelta, timezone

import jsonschema
import polars as pl
import pytest

from daedaluspy.governance.audit import LakeAudit
from daedaluspy.governance.cloud_audit import BROKEN, OK, UNKNOWN, CloudAudit, open_values
from daedaluspy.lib_template.data.base import (
    BaseEntity,
    Column,
    DataLayerOptions,
    HandlerFactory,
    LocalStorageProvider,
    SaveByDate,
    StorageError,
)
from daedaluspy.lib_template.governance import (
    LGPD,
    Category,
    Erasure,
    LegalHold,
    Mask,
    MaskKey,
    Personal,
    Purpose,
    Retention,
)
from daedaluspy.lib_template.governance.masks import _Tokens
from daedaluspy.project.artifacts import load_schema
from tests.test_audit_forged_tokens import (
    DIA,
    KEY,
    MASK,
    PedidoTitular,
    _assert_no_value,
    _forge,
    _frame,
    _verifier,
)
from tests.test_privacy_commands import DATE, _json, _ok, lake, project  # noqa: F401 - fixtures

HOJE = date(2026, 12, 14)


@pytest.fixture
def storage(tmp_path):
    PedidoTitular.root = str(tmp_path)
    return PedidoTitular.sample().storage_provider.client()


class Outro(PedidoTitular):
    """Entidade de outro container."""

    root = "."

    def __init__(self, date_reference: datetime):
        super().__init__(date_reference)
        self.path_prefix = self.filename = "outro"
        self.storage_provider = LocalStorageProvider(PedidoTitular.root, container="segundo")


def _cloud(client, entities=None, **settings):
    entities = entities or [("corp", PedidoTitular(DIA))]
    settings.setdefault("verifiers", {"corp": _verifier()})
    client_for = client if callable(client) else lambda _entity: client
    return CloudAudit(entities, client_for, HOJE, **settings).run()


def _codes(report):
    return {f.code for f in report.findings}


def _lake(client, entity, **settings):
    return LakeAudit([("corp", entity)], lambda _e: client, HOJE, **settings).run()


class TestVerdict:
    def test_what_the_lib_wrote_conforms(self, storage):
        PedidoTitular(DIA).write_data_by_date(_frame(), storage, MASK)
        report = _cloud(storage)
        assert [v.status for v in report.verdicts] == [OK] and not report.findings
        assert report.values_read == 3

    def test_an_open_value_between_two_tokens_is_found(self, storage):
        """O min e o max do rodapé são tokens válidos: só a leitura dos valores pega o CPF aberto no meio."""
        tokens = sorted(_Tokens(KEY.encode()).make(str(n), Category.IDENTIFIER) for n in range(40))
        aberto = "h1:9titular-aberto"
        low, high = tokens[0], "h1:" + "f" * 80
        path = _forge(storage, _frame(cpf=[low, aberto, high], email=["***"] * 3, saude=["***"] * 3))
        assert not {"LAKE-10"} & _codes(_lake(storage, PedidoTitular(DIA)))
        report = _cloud(storage)
        found = [f for f in report.findings if f.code == "CLOUD-04"]
        assert [(f.column, f.path) for f in found] == [("cpf", path)] and "1 de 3" in found[0].message
        assert report.verdicts[0].status == BROKEN and aberto not in json.dumps(report.to_dict())
        assert "CLOUD-04" not in _codes(_cloud(storage, values=False))

    def test_a_container_that_fails_does_not_stop_the_others(self, storage):
        PedidoTitular(DIA).write_data_by_date(_frame(), storage, MASK)

        def client_for(entity):
            if entity.name == "Outro":
                raise StorageError("403 de titular.aud23@example.com")
            return storage

        report = _cloud(client_for, [("corp", PedidoTitular(DIA)), ("corp", Outro(DIA))])
        assert {v.entity: v.status for v in report.verdicts} == {"PedidoTitular": OK, "Outro": UNKNOWN}
        failure = next(f for f in report.findings if f.code == "CLOUD-01")
        assert "Outro" in failure.message and "403" in failure.message
        _assert_no_value(json.dumps(report.to_dict(), ensure_ascii=False))

    def test_a_partial_audit_verifies_nothing_it_did_not_read(self, storage):
        for day in (12, 14):
            PedidoTitular(datetime(2026, 12, day)).write_data_by_date(_frame(), storage, MASK)
        assert _cloud(storage, max_files=1).verdicts[0].status == UNKNOWN

    def test_the_whole_container_is_listed(self, storage):
        PedidoTitular(DIA).write_data_by_date(_frame(), storage, MASK)
        for path in ("bronze/clientes.csv", "Joana Dado.csv", "_control/retention/x.json", "logs/app/a.json"):
            storage.write_bytes(path, b"x")
        storage.write_bytes("clear/_backup/clientes.csv", b"x")
        report = _cloud(storage)
        assert sum(f.code == "CLOUD-02" for f in report.findings) == 2
        assert [f.path for f in report.findings if f.code == "LAKE-02"] == ["clear/_backup/***.csv"]
        assert "Joana" not in json.dumps(report.to_dict(), ensure_ascii=False)


@pytest.mark.parametrize("mask,values,count", [
    (Mask.REDACT, ["***", None, "x"], 1),
    (Mask.HMAC, ["h1:" + "a" * 80, "h1:" + "a" * 79, "a" * 64], 2),
    (Mask.PARTIAL, ["a***@example.com", "ana@example.com"], 1),
    (Mask.REDACT, [1, 2, None], 2),
])
def test_open_values(mask, values, count):
    assert open_values(pl.Series("x", values), mask) == count


class TestLakeFindings:
    def test_a_broken_file_does_not_stop_the_audit(self, storage):
        PedidoTitular(DIA).write_data_by_date(_frame(), storage, MASK)
        broken = PedidoTitular(datetime(2026, 12, 12)).path_by_date()
        storage.write_bytes(broken, b"PAR1 quebrado")
        report = _lake(storage, PedidoTitular(DIA))
        assert [(f.code, f.path) for f in report.findings] == [("LAKE-14", broken)] and report.files_read == 2

    def test_the_whole_entity_with_another_key(self, storage):
        PedidoTitular(DIA).write_data_by_date(_frame(), storage, MaskKey("outra-chave-de-teste-com-16", origin="teste"))
        report = _lake(storage, PedidoTitular(DIA), verifiers={"corp": _verifier()})
        assert "não é a atual" in next(f.message for f in report.findings if f.code == "LAKE-06")

    def test_spark_parts_against_their_list(self, storage):
        PedidoTitular(DIA).write_data_by_date(_frame(), storage, MASK)
        single = PedidoTitular(DIA).path_by_date()
        folder, content = single.removesuffix(".parquet"), storage.read_bytes(single)
        storage.delete(single)
        for name in ("part-0", "part-1"):
            storage.write_bytes(f"{folder}/20261214T000000000000Z/{name}.parquet", content)
        manifest = f"{folder}/_partes.json"

        def listed(*names):
            storage.write_bytes(manifest, json.dumps({"partes": [f"20261214T000000000000Z/{n}.parquet" for n in names]}).encode())
            return {(f.code, f.severity) for f in _lake(storage, PedidoTitular(DIA)).findings}

        assert listed("part-0", "part-1") == set()
        assert listed("part-0") == {("LAKE-15", "warn")}
        assert listed("part-0", "part-1", "part-2") == {("LAKE-15", "error")}
        storage.write_bytes(manifest, b"{")
        assert "LAKE-14" in _codes(_lake(storage, PedidoTitular(DIA)))


class Contato(BaseEntity):
    """Contato do cliente (raw)."""

    root = "."
    then = Erasure.DELETE
    hold = None

    class Columns:
        ID = Column("id", int)
        NOME = Column("nome", str, personal=Personal(Category.CONTACT, purposes=[Purpose("x", legal_basis=LGPD.CONTRATO)]))

    def __init__(self, date_reference: datetime):
        self.data_layer = DataLayerOptions.RAW
        self.path_prefix = self.filename = "contato"
        self.file_handler = HandlerFactory.get_file_handler("csv")
        self.storage_provider = LocalStorageProvider(Contato.root, container="datalake")
        self.save_by = SaveByDate(date_reference)
        self.retention = Retention(days=30, then=Contato.then, legal_hold=Contato.hold)


class TestCsvAndRetention:
    @pytest.fixture
    def raw(self, tmp_path, monkeypatch):
        monkeypatch.setattr(Contato, "root", str(tmp_path))
        return Contato.sample().storage_provider.client()

    def _write(self, raw, text, day=DIA):
        raw.write_bytes(Contato(day).path_by_date(), text.encode())

    @pytest.mark.parametrize("text", ["id;nome\n1;Ana\n", "1,Joana Prado\n2,Rui\n"])
    def test_a_file_the_lib_does_not_read(self, raw, text):
        self._write(raw, text)
        found = [f for f in _lake(raw, Contato(DIA)).findings if f.code == "LAKE-03"]
        assert len(found) == 1 and "sem cabeçalho" in found[0].message and "Joana" not in found[0].message

    def test_a_value_as_column_name_is_hidden(self, raw):
        self._write(raw, "id,nome,Joana Prado\n1,x,y\n")
        assert "Joana" not in json.dumps(_lake(raw, Contato(DIA)).to_dict())

    def _record(self, raw, applied, cutoff="2026-11-14", **more):
        record = {"cutoff": cutoff, "applied_at": applied.isoformat().replace("+00:00", "Z"), **more}
        raw.write_bytes(f"_control/retention/{Contato.__module__}.Contato.json", json.dumps(record).encode())

    def test_expired_data(self, raw, monkeypatch):
        old = datetime(2026, 1, 1)
        self._write(raw, "id,nome\n1,x\n", old)
        now = datetime.now(timezone.utc)
        self._record(raw, now)
        assert "LAKE-04" in _codes(_lake(raw, Contato(DIA)))  # DELETE: se o arquivo existe, não foi apagado
        monkeypatch.setattr(Contato, "then", Erasure.ANONYMIZE)
        assert "LAKE-04" not in _codes(_lake(raw, Contato(DIA)))
        self._record(raw, now - timedelta(days=2))  # regravado depois da retenção
        assert "LAKE-04" in _codes(_lake(raw, Contato(DIA)))
        self._record(raw, now, legal_hold=True)  # estava suspensa: nada foi tratado
        assert "LAKE-04" in _codes(_lake(raw, Contato(DIA)))

    def test_a_hold_is_not_a_violation(self, raw, monkeypatch):
        monkeypatch.setattr(Contato, "hold", LegalHold(LGPD.GUARDA_OBRIGACAO_LEGAL, "norma 1"))
        self._write(raw, "id,nome\n1,x\n", datetime(2026, 1, 1))
        assert "LAKE-04" not in _codes(_lake(raw, Contato(DIA)))


class TestCommand:
    def test_from_conforming_to_not(self, lake, cli_runner):  # noqa: F811
        root, files = lake["root"], lake["lake"]
        result = _ok(cli_runner(["audit", "cloud", "--date", DATE, "--publish", "--json"], cwd=root))
        data = _json(result)["data"]
        jsonschema.validate(data, load_schema("audit_cloud"))
        assert json.loads((root / ".daedaluspy" / "audit_cloud.json").read_text(encoding="utf-8"))["entities"] == data["entities"]
        status = {v["entity"]: v["status"] for v in data["entities"]}
        assert status["VendaCliente"] == OK and data["summary"]["non_conforming"] == 0
        published = json.loads((files.parent / data["published"][0]).read_text(encoding="utf-8"))
        jsonschema.validate({**published, "published": []}, load_schema("audit_cloud"))
        clear = next((files / "clear").rglob("2026.12.18/*.parquet"))
        frame = pl.read_parquet(clear)
        buffer = io.BytesIO()
        frame.with_columns(pl.lit("Titular Aberto").alias(frame.columns[0])).write_parquet(buffer)
        clear.write_bytes(buffer.getvalue())
        broken = cli_runner(["audit", "cloud", "--date", DATE], cwd=root)
        assert broken["returncode"] == 3 and "Titular Aberto" not in broken["stdout"]
        assert "corp_data.clear.VendaCliente" in broken["stdout"] and "1 não conforme(s)" in broken["stdout"]

    @pytest.mark.parametrize("command", ["cloud", "lake"])
    def test_a_mistyped_prefix_is_not_a_clean_audit(self, lake, cli_runner, command):  # noqa: F811
        result = cli_runner(["audit", command, "--prefix", "claer/vendas"], cwd=lake["root"])
        assert result["returncode"] == 2 and "--prefix" in result["stderr"]
