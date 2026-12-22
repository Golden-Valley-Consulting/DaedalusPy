# DaedalusPy Test Suite

## Visão Geral

Esta pasta contém a suite completa de testes para o DaedalusPy, garantindo que todos os comandos CLI funcionem corretamente e que o código gerado seja válido.

## Estrutura de Testes

```
tests/
├── __init__.py                 # Módulo de testes
├── conftest.py                 # Fixtures e configurações pytest
├── test_create_lib.py          # Testes para create-lib
├── test_create_data.py         # Testes para create-data  
├── test_create_service.py      # Testes para create-service
├── test_create_pipeline.py     # Testes para create-pipeline
└── test_integration.py         # Testes de integração end-to-end
```

## Executando os Testes

### Instalação das Dependências

```bash
pip install -r requirements-test.txt
```

### Comandos Básicos

```bash
# Todos os testes
pytest tests/

# Testes com cobertura
pytest tests/ --cov=daedaluspy --cov-report=html

# Testes específicos
pytest tests/test_create_lib.py -v

# Testes rápidos (exclui testes lentos)
pytest tests/ -m "not slow"
```

### Scripts Auxiliares

**Linux/macOS:**
```bash
make test          # Executa todos os testes
make test-cov      # Testes com cobertura
make integration-test  # Teste de integração completo
```

**Windows:**
```powershell
.\test.ps1 test        # Executa todos os testes
.\test.ps1 test-cov    # Testes com cobertura
.\test.ps1 integration-test  # Teste de integração completo
```

## Tipos de Testes

### 1. Testes Unitários

**test_create_lib.py**
- Criação básica de bibliotecas
- Parâmetros opcionais (--dataname, --systemname)
- Validação de estrutura de diretórios
- Validação de arquivos Python gerados
- Tratamento de erros e casos extremos

**test_create_data.py**
- Criação de entidades em todas as camadas (raw, clear, model)
- Todos os provedores cloud (azure, aws, google)
- Colunas personalizadas
- Validação de sintaxe Python
- Estrutura de classes OOP

**test_create_service.py**
- Serviços API e Database
- Integração com modelos
- Estrutura de pacotes Python
- Múltiplos serviços na mesma biblioteca

**test_create_pipeline.py**
- Pipelines para todas as camadas
- Parâmetros opcionais avançados
- Validação de arquivos de configuração
- Estrutura de projeto completa

### 2. Testes de Integração

**test_integration.py**
- Fluxo completo: biblioteca → entidades → serviços → pipelines
- Testes multi-plataforma (Windows, Linux, macOS)
- Uso de memória e performance
- Operações concorrentes
- Geração em larga escala

### 3. Fixtures Reutilizáveis

**conftest.py**
- `temp_workspace`: Workspace temporário isolado
- `cli_runner`: Executor de comandos CLI
- `sample_*_structure`: Estruturas esperadas para validação
- Utilitários de validação (sintaxe Python, estrutura de pacotes)

## Validações Automatizadas

### Estrutura de Arquivos
- ✅ Diretórios criados corretamente
- ✅ Arquivos essenciais presentes
- ✅ Estrutura de pacotes Python válida
- ✅ Arquivos `__init__.py` em todos os diretórios

### Qualidade do Código
- ✅ Sintaxe Python válida em todos os arquivos gerados
- ✅ Imports e dependências corretas
- ✅ Estrutura de classes OOP adequada
- ✅ Documentação e comentários

### Funcionalidade CLI
- ✅ Comandos executam sem erro
- ✅ Argumentos obrigatórios validados
- ✅ Tratamento adequado de erros
- ✅ Mensagens de sucesso/falha apropriadas

## CI/CD Integration

### GitHub Actions

O workflow `.github/workflows/test.yml` executa automaticamente:

- **Multi-plataforma**: Ubuntu, Windows, macOS
- **Multi-versão Python**: 3.8 a 3.12
- **Linting**: flake8 para qualidade de código
- **Testes funcionais**: Comandos CLI básicos
- **Cobertura**: Upload para Codecov

### Triggers

- ✅ Push para branch `main`
- ✅ Pull requests para `main`
- ✅ Push para branch `develop`

### Status Checks

O workflow deve passar antes de mergear código:
- Todos os testes unitários
- Testes de integração
- Linting sem erros críticos
- Cobertura mínima de 70%

## Configuração Pytest

```toml
[tool.pytest.ini_options]
addopts = [
    "--cov=daedaluspy",
    "--cov-fail-under=70",
]
testpaths = ["tests"]
markers = [
    "slow: marks tests as slow",
    "integration: marks tests as integration tests",
]
```

## Marcadores de Teste

- `@pytest.mark.slow`: Testes que demoram para executar
- `@pytest.mark.integration`: Testes de integração end-to-end

## Troubleshooting

### Problemas Comuns

**ImportError durante testes:**
```bash
pip install -e .  # Instala o pacote em modo desenvolvimento
```

**Testes falhando no Windows:**
```powershell
# Use o script PowerShell específico
.\test.ps1 test
```

**Cobertura baixa:**
```bash
pytest tests/ --cov=daedaluspy --cov-report=html
# Abra htmlcov/index.html para detalhes
```

### Debug de Testes

```bash
# Modo verbose com output completo
pytest tests/ -v -s

# Apenas um teste específico
pytest tests/test_create_lib.py::TestCreateLibCommand::test_create_lib_basic -v -s

# Para no primeiro erro
pytest tests/ -x
```

## Contribuindo

Ao adicionar novos recursos:

1. **Escreva testes primeiro** (TDD)
2. **Adicione fixtures** se necessário em `conftest.py`
3. **Use marcadores** apropriados (`@pytest.mark.slow`, etc.)
4. **Valide estruturas** geradas
5. **Teste cenários de erro**
6. **Execute toda a suite** antes de commit

### Template para Novos Testes

```python
def test_new_feature_basic(self, temp_workspace, cli_runner):
    """Testa funcionalidade básica do novo recurso."""
    result = cli_runner(["new-command", "param"])
    
    assert result['success'], f"Comando falhou: {result['stderr']}"
    assert "sucesso" in result['stdout']
    
    # Validações específicas
    output_path = temp_workspace / "expected_output"
    assert output_path.exists()
```

## Métricas de Qualidade

O projeto mantém:
- **Cobertura de testes**: ≥ 70%
- **Testes funcionais**: Todos os comandos CLI
- **Validação cruzada**: Windows, Linux, macOS
- **Performance**: Uso de memória controlado
- **Confiabilidade**: Testes determinísticos