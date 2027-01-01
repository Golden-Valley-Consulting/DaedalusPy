# Testes do DaedalusPy

```bash
pip install -e ".[dev]"
pytest -n logical --dist loadfile -rs   # tudo, em paralelo, como no CI
pytest -m "not slow"                    # só os rápidos
pytest tests/test_create_lib.py -v      # um arquivo
```

No Windows, `.\test.ps1 test` faz o mesmo que `make test`.

Os testes de nuvem, os emuladores, o roteiro ponta a ponta e o que o CI exige estão em
[Testes do projeto](../docs/project_tests.md).
