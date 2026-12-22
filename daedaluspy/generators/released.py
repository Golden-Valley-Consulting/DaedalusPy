"""
Hash do conteúdo dos arquivos base de versões já publicadas, sem carimbo de hash.

A 2.0.0 gravava o carimbo sem ``sha256:``. Para saber se um arquivo dessa
versão foi editado à mão, o ``upgrade`` compara o hash do conteúdo atual com o
hash do arquivo como a 2.0.0 o gerou. Da 2.1.0 em diante o hash vai no próprio
carimbo e esta tabela não cresce.
"""
from typing import Dict

RELEASED_DIGESTS: Dict[str, Dict[str, str]] = {
    "2.0.0": {
        "config/__init__.py": "9518936ea1ac9f49",
        "config/config.py": "075c356944b3c89a",
        "config/secrets.py": "8c5c750651cbe9a1",
        "data/__init__.py": "9c8d3f52aa2b3b8f",
        "data/base.py": "d54270ea92696ee5",
        "data/storage.py": "8adbc65dda0f3ff8",
        "governance/__init__.py": "67663448b973c01c",
        "governance/base.py": "a4445d354bd5f948",
        "governance/masks.py": "cbd1fe1a143df335",
        "pipeline/__init__.py": "bb346049e15b77a0",
        "pipeline/base.py": "1e8ed4e6e58870db",
    },
}
