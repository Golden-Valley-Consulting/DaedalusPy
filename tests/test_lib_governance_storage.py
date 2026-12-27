"""Governança, máscaras e storage da lib gerada (``lib_template``), testados importando direto."""
from dataclasses import dataclass, field

import polars as pl
import pytest
from polars.testing import assert_frame_equal

from daedaluspy.lib_template.data.base import (
    AWSStorageProvider,
    AzureStorageProvider,
    LocalContainer,
    LocalStorageProvider,
    StorageClientError,
    StorageError,
    StorageNotFound,
)
from daedaluspy.lib_template.governance import (
    LGPD,
    Category,
    Domain,
    Freshness,
    Mask,
    MaskKey,
    MaskKeyMissing,
    Personal,
    Purpose,
    Retention,
    Role,
    policy,
)
from daedaluspy.lib_template.governance.masks import (
    MASKED_ATTR,
    apply_masks,
    hmac_token,
    partial_mask,
    personal_columns,
    redact_personal,
)
from daedaluspy.lib_template.tools.frames import frame_attrs
from tests.lib_fixtures import MASK, MASK_KEY, Cliente, ClienteAntigo


class TestGovernanceTypes:
    def test_role_requires_group_mailbox(self):
        Role("Gerência comercial", contact="dados-vendas@empresa.com.br")
        with pytest.raises(ValueError):
            Role("Gerência", contact="")
        with pytest.raises(ValueError):
            Role("Gerência", contact="sem-email")

    def test_domain_and_purpose(self):
        dono = Role("Gerência", contact="g@empresa.com.br")
        assert Domain("vendas", owner=dono, steward=dono).name == "vendas"
        with pytest.raises(TypeError):
            Purpose("x", legal_basis="contrato")

    def test_personal_default_mask(self):
        assert Personal(Category.CONTACT).effective_mask is Mask.HMAC
        assert Personal(Category.SENSITIVE_HEALTH).effective_mask is Mask.REDACT
        assert Personal(Category.CONTACT, mask=Mask.PARTIAL).effective_mask is Mask.PARTIAL

    def test_retention_and_freshness(self):
        assert Retention(years=1, days=2).total_days == 367
        with pytest.raises(ValueError):
            Retention()
        with pytest.raises(ValueError):
            Freshness(warn_after_hours=10, error_after_hours=5)

    def test_policy_decorator(self):
        @policy("ACME-01", severity="warn")
        def sem_dominio(entity):
            """Entidade precisa de domínio."""
            return None if entity.domain else "sem domínio"

        assert sem_dominio.code == "ACME-01" and sem_dominio.description == "Entidade precisa de domínio."
        assert sem_dominio(ClienteAntigo()) == "sem domínio"  # o formato 1.x não declara domínio
        assert sem_dominio(Cliente.sample()) is None
        with pytest.raises(ValueError):
            policy("X", severity="fatal")


class TestMasks:
    def test_hmac_is_deterministic(self):
        df = pl.DataFrame({"cpf": ["1", "1", None], "nome": ["a", "b", "c"], "email": ["x@y.z"] * 3, "id_cliente": [1, 2, 3]})
        out = apply_masks(df, Cliente, MASK)
        assert out["cpf"][0] == out["cpf"][1] == hmac_token("1", MASK_KEY.encode())
        assert out["cpf"][2] is None
        assert frame_attrs(out)[MASKED_ATTR] == {"cpf": "hmac", "nome": "hmac", "email": "hmac"}
        assert df["cpf"][0] == "1"  # original intacto

    def test_already_masked_is_not_masked_again(self):
        df = pl.DataFrame({"cpf": ["1"], "nome": ["a"], "email": ["e@x.com"]})
        once = apply_masks(df, Cliente, MASK)
        twice = apply_masks(once, Cliente, MASK)
        assert_frame_equal(once, twice)
        lost_attrs = once.clone()
        assert frame_attrs(lost_attrs) == {}
        assert_frame_equal(apply_masks(lost_attrs, Cliente, MASK), once)

    def test_missing_key_fails_closed(self):
        with pytest.raises(MaskKeyMissing):
            apply_masks(pl.DataFrame({"cpf": ["1"]}), Cliente, None)
        with pytest.raises(MaskKeyMissing, match="curta"):
            MaskKey("curta", origin="teste")

    def test_key_received_by_parameter(self):
        out = apply_masks(pl.DataFrame({"cpf": ["1"]}), Cliente, MaskKey(b"chave-do-cofre-123456", origin="cofre de teste"))
        assert out["cpf"][0] == hmac_token("1", b"chave-do-cofre-123456")

    def test_partial_and_redact(self):
        assert partial_mask("diana@empresa.com.br") == "d***@empresa.com.br"
        assert partial_mask("529.982.247-25") == "***.982.247-**"
        assert partial_mask("11999998888") == "***.999.988-**"
        assert partial_mask("abc") == "***"

        @dataclass
        class Contato:
            telefone: str = field(metadata={"personal": Personal(Category.CONTACT, mask=Mask.PARTIAL)})
            doenca: str = field(metadata={"personal": Personal(Category.SENSITIVE_HEALTH)})
            uf: str = "SP"

        assert set(personal_columns(Contato)) == {"telefone", "doenca"}
        out = apply_masks(pl.DataFrame({"telefone": ["+55 11 3333-4444"], "doenca": ["x"], "uf": ["SP"]}), Contato, MASK)
        assert out["telefone"][0].endswith("4444") and "*" in out["telefone"][0]
        assert out["doenca"][0] == "***" and out["uf"][0] == "SP"

    def test_redact_personal_for_samples(self):
        out = redact_personal(pl.DataFrame({"cpf": ["1"], "uf": ["SP"]}), Cliente)
        assert out.to_dicts() == [{"cpf": "***", "uf": "SP"}]

    def test_entity_without_personal_is_untouched(self):
        df = pl.DataFrame({"a": [1]})

        class SemPessoal:
            class Columns:
                A = "a"

        assert apply_masks(df, SemPessoal, None) is df  # sem coluna pessoal, a chave nem é pedida

    def test_legal_basis_knows_its_law(self):
        assert LGPD.CONTRATO.law is LGPD and LGPD.CONTRATO in LGPD.bases()


class TestLocalStorage:
    def test_roundtrip_and_listing(self, tmp_path):
        provider = LocalStorageProvider(tmp_path, container="datalake")
        client = provider.client()
        provider.save_data_buffer(b"x", "raw/a/1.csv", client)
        provider.save_data_buffer(b"y", "raw/a/b/2.csv", client)
        assert provider.get_data_buffer("raw/a/1.csv", client).getvalue() == b"x"
        assert provider.list_paths("raw/a", client) == ["raw/a/1.csv", "raw/a/b/2.csv"]
        assert provider.list_paths("raw/nada", client) == []
        assert provider.exists("raw/a/1.csv", client) and not provider.exists("raw/z.csv", client)
        assert provider.url("raw/a/1.csv", client).startswith("file://")

    def test_path_traversal_blocked(self, tmp_path):
        client = LocalContainer(tmp_path, "datalake")
        with pytest.raises(StorageError):
            AzureStorageProvider(container="datalake").get_data_buffer("../fora.csv", client).getvalue()
        with pytest.raises(StorageError):
            AzureStorageProvider(container="datalake").get_data_buffer("/abs.csv", client).getvalue()

    def test_not_found(self, tmp_path):
        with pytest.raises(StorageNotFound):
            LocalStorageProvider(tmp_path, "datalake").client().read_bytes("nada.csv")

    def test_container_mismatch(self, tmp_path):
        with pytest.raises(StorageClientError, match="mora em 'datalake'"):
            AzureStorageProvider(container="datalake").validate_client(LocalContainer(tmp_path, "bronze"))
        with pytest.raises(StorageClientError, match="ContainerClient"):
            AzureStorageProvider(container="datalake").validate_client(object())
        with pytest.raises(StorageClientError, match="só LocalContainer"):
            LocalStorageProvider(tmp_path, "datalake").validate_client(object())

    def test_write_requires_bytes(self, tmp_path):
        provider = LocalStorageProvider(tmp_path, "datalake")
        with pytest.raises(StorageError, match="bytes"):
            provider.save_data_buffer("texto", "a.csv", provider.client())


class FakeBlob:
    def __init__(self, store, name):
        self.store, self.name = store, name

    def download_blob(self):
        from azure.core.exceptions import ResourceNotFoundError

        if self.name not in self.store:
            raise ResourceNotFoundError("nao existe")
        data = self.store[self.name]

        class _Downloader:
            def readall(self_inner):
                return data

        return _Downloader()

    def upload_blob(self, data, overwrite):
        assert overwrite is True
        self.store[self.name] = data

    def exists(self):
        return self.name in self.store


class FakeContainerClient:
    """Dublê do ContainerClient do azure-storage-blob (os atributos e métodos que a lib usa)."""

    def __init__(self, name):
        self.container_name = name
        self.account_name = "conta"
        self.primary_hostname = "conta.blob.core.windows.net"
        self.url = f"https://conta.blob.core.windows.net/{name}"
        self.store = {}

    def get_blob_client(self, blob):
        return FakeBlob(self.store, blob)

    def list_blobs(self, name_starts_with=None, results_per_page=None, include=None):
        from types import SimpleNamespace

        return [SimpleNamespace(name=n) for n in self.store if name_starts_with is None or n.startswith(name_starts_with)]


class TestAzureProvider:
    def test_azure_operations_with_container_client(self):
        pytest.importorskip("azure.core")
        provider = AzureStorageProvider(container="datalake")
        client = FakeContainerClient("datalake")
        provider.save_data_buffer(b"1", "raw/x/a.csv", client)
        assert provider.get_data_buffer("raw/x/a.csv", client).getvalue() == b"1"
        assert provider.list_paths("raw/x", client) == ["raw/x/a.csv"]
        assert provider.exists("raw/x/a.csv", client)
        assert provider.url("raw/x/a.csv", client) == "abfss://datalake@conta.dfs.core.windows.net/raw/x/a.csv"
        with pytest.raises(StorageNotFound):
            provider.get_data_buffer("raw/x/b.csv", client).getvalue()
        with pytest.raises(StorageClientError):
            provider.validate_client(FakeContainerClient("outro"))


class TestAwsProvider:
    def test_s3_bucket_with_moto(self):
        boto3 = pytest.importorskip("boto3")
        moto = pytest.importorskip("moto")
        with moto.mock_aws():
            s3 = boto3.resource("s3", region_name="us-east-1")
            s3.create_bucket(Bucket="datalake")
            bucket = s3.Bucket("datalake")
            provider = AWSStorageProvider(container="datalake")
            provider.save_data_buffer(b"abc", "raw/a.csv", bucket)
            assert provider.get_data_buffer("raw/a.csv", bucket).getvalue() == b"abc"
            assert provider.list_paths("raw", bucket) == ["raw/a.csv"]
            assert provider.exists("raw/a.csv", bucket)
            assert provider.url("raw/a.csv", bucket) == "s3://datalake/raw/a.csv"
            with pytest.raises(StorageNotFound):
                provider.get_data_buffer("raw/b.csv", bucket).getvalue()
