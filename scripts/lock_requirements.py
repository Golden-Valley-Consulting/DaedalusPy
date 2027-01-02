"""
Refaz as listas de dependências do CI travadas por versão e hash (``.github/requirements/*.txt``).

Uso: ``python scripts/lock_requirements.py`` (precisa do ``uv`` no PATH). Rode depois de mudar uma
dependência do ``pyproject.toml``, o ``constraints-lint.txt`` ou um ``.in``. Versão publicada há menos
de 7 dias fica de fora, a mesma espera do ``.github/dependabot.yml``.
"""
import datetime
import os
import subprocess
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
FOLDER = ".github/requirements"
LINT = ["-c", "constraints-lint.txt"]
BUILD = f"{FOLDER}/build.in"
LOCKS = {
    "release.txt": ["--python-version", "3.13", f"{FOLDER}/release.in", BUILD],
    "security.txt": ["--python-version", "3.13", f"{FOLDER}/security.in"],
    "ci.txt": ["--python-version", "3.11", "pyproject.toml", BUILD, "--extra", "dev", *LINT],
    # o job de integração e o pip-audit rodam só no 3.13
    "ci-cloud.txt": ["--python-version", "3.13", "pyproject.toml", BUILD, "--extra", "dev", "--extra", "cloud-tests", *LINT],
}


def main() -> int:
    limit = (datetime.datetime.now(datetime.timezone.utc) - datetime.timedelta(days=7)).strftime("%Y-%m-%dT00:00:00Z")
    env = {**os.environ, "UV_CUSTOM_COMPILE_COMMAND": "python scripts/lock_requirements.py"}
    for name, args in LOCKS.items():
        command = ["uv", "pip", "compile", "-q", "--universal", "--generate-hashes", "--upgrade",
                   "--exclude-newer", limit, *args, "-o", f"{FOLDER}/{name}"]
        code = subprocess.run(command, cwd=ROOT, env=env, stdout=subprocess.DEVNULL).returncode
        if code:
            return code
        print(f"{FOLDER}/{name} refeito")
    return 0


if __name__ == "__main__":
    sys.exit(main())
