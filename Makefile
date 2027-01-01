# Makefile para DaedalusPy

.PHONY: help install ci test test-cov test-fast lint format clean build integration-test demo-wheel

help:
	@echo "Comandos disponíveis:"
	@echo "  install          - Instala o pacote em modo de desenvolvimento"
	@echo "  ci               - O que o CI exige: lint, testes e roteiro ponta a ponta"
	@echo "  test             - Executa todos os testes, em paralelo"
	@echo "  test-cov         - Executa testes com cobertura"
	@echo "  test-fast        - Executa testes rápidos (exclui testes lentos)"
	@echo "  lint             - Executa ruff e mypy"
	@echo "  format           - Aplica correções automáticas do ruff"
	@echo "  clean            - Remove arquivos temporários"
	@echo "  build            - Constrói o pacote"
	@echo "  integration-test - Teste de integração completo"
	@echo "  demo-wheel       - Demonstração da funcionalidade de wheel"

install:
	pip install -e ".[dev,cloud-tests]" -c constraints-lint.txt

# Rode antes do push. Azurite, Java e Node: veja docs/project_tests.md
ci: lint test
	bash scripts/e2e.sh

test:
	pytest tests/ -n logical --dist loadfile --tb=short -rs

test-cov:
	pytest tests/ -v --cov=daedaluspy --cov-report=html --cov-report=term-missing

test-fast:
	pytest tests/ -v -m "not slow"

lint:
	ruff check .
	mypy daedaluspy

format:
	ruff check --fix .

clean:
	rm -rf build/
	rm -rf dist/
	rm -rf *.egg-info/
	rm -rf .pytest_cache/
	rm -rf .coverage
	rm -rf htmlcov/
	find . -type d -name __pycache__ -exec rm -rf {} +
	find . -type f -name "*.pyc" -delete

build: clean
	python -m build

# Publicação no PyPI: só via GitHub Release (Trusted Publishing). Veja CONTRIBUTING.md.

# Teste de integração completo
integration-test:
	@echo "Executando teste de integração completo..."
	rm -rf temp_integration_test && mkdir temp_integration_test
	trap 'cd "$(CURDIR)" && rm -rf temp_integration_test' EXIT; cd temp_integration_test && \
		python -m daedaluspy.cli create-lib integration_lib && \
		python -m daedaluspy.cli create-data TestEntity --tier raw --cloud azure && \
		python -m daedaluspy.cli create-service TestService --type api && \
		python -m daedaluspy.cli create-pipeline test TestEntity --tier raw --output . && \
		python -m daedaluspy.cli check && cd ..

# Demonstração de wheel
demo-wheel:
	@echo "Demonstrando funcionalidade de wheel..."
	rm -rf temp_wheel_demo && mkdir temp_wheel_demo
	trap 'cd "$(CURDIR)" && rm -rf temp_wheel_demo' EXIT; cd temp_wheel_demo && \
		python -m daedaluspy.cli create-lib demo_wheel_lib && \
		python -m daedaluspy.cli build-wheel demo_wheel_lib && \
		python -m daedaluspy.cli install-library demo_wheel_lib --editable --test-import && cd ..
