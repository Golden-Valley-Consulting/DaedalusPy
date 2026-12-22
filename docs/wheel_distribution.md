# Wheel da lib

O wheel leva a lib corporativa para o cluster, o CI ou outro time. Ele não depende do
`daedaluspy` para rodar. O pipeline é código separado e não entra no wheel.

## Construir

```bash
daedaluspy build-wheel corp_data
```

O arquivo sai em `corp_data/dist/`, como `corp_data-0.1.0-py3-none-any.whl`. A versão vem do
`setup.py` da lib: aumente-a a cada entrega.

## Instalar

| Situação | Comando |
| --- | --- |
| Desenvolvendo a lib | `daedaluspy install-library corp_data --editable` |
| Testando o wheel | `daedaluspy build-wheel corp_data --install` |
| Em outro Python | `daedaluspy build-wheel corp_data --install --python .venv/bin/python` |
| Conferindo se importa | `daedaluspy install-library corp_data --test-import` |
| Em produção ou no CI | `pip install corp_data-0.1.0-py3-none-any.whl` |

No modo `--editable`, a mudança no código vale na hora, sem reinstalar.

Os SDKs de nuvem são extras da lib, como `pip install corp_data[azure]`. A lista está em
[Nuvens](clouds.md#provedores), e o jeito de instalar em cada plataforma, em
[Instalar a lib no cluster](clouds.md#instalar-a-lib-no-cluster).

## No CI

```yaml
- run: |
    pip install daedaluspy pytest
    daedaluspy check
    daedaluspy test --unit
    daedaluspy build-wheel corp_data
```

## Problemas comuns

| Aparece | O que fazer |
| --- | --- |
| `setup.py` não encontrado | Passe a pasta da lib, a que o `create-lib` criou |
| A lib antiga continua instalada | `daedaluspy install-library corp_data --force` |

Veja também: [CLI](cli.md) | [Nuvens](clouds.md)
