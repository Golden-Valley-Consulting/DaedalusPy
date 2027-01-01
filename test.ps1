# Script PowerShell para executar testes no Windows

param(
    [string]$Command = "help"
)

function Show-Help {
    Write-Host "Comandos disponíveis:"
    Write-Host "  install      - Instala o pacote em modo de desenvolvimento"
    Write-Host "  test         - Executa todos os testes"
    Write-Host "  test-cov     - Executa testes com cobertura"
    Write-Host "  test-fast    - Executa testes rápidos (exclui testes lentos)"
    Write-Host "  lint         - Executa ruff e mypy"
    Write-Host "  format       - Aplica correções automáticas do ruff"
    Write-Host "  clean        - Remove arquivos temporários"
    Write-Host "  build        - Constrói o pacote"
    Write-Host "  integration-test - Teste de integração completo"
    Write-Host "  demo-wheel   - Demonstração de build e instalação de wheel"
}

function Install-Package {
    Write-Host "Instalando pacote em modo de desenvolvimento..."
    pip install -e ".[dev,cloud-tests]" -c constraints-lint.txt
}

function Run-Tests {
    Write-Host "Executando testes..."
    python -m pytest tests/ -n logical --dist loadfile --tb=short -rs
}

function Run-TestsWithCoverage {
    Write-Host "Executando testes com cobertura..."
    python -m pytest tests/ -v --cov=daedaluspy --cov-report=html --cov-report=term-missing
}

function Run-FastTests {
    Write-Host "Executando testes rápidos..."
    python -m pytest tests/ -v -m "not slow"
}

function Run-Lint {
    Write-Host "Executando linting..."
    ruff check .
    $ruff = $LASTEXITCODE
    mypy daedaluspy
    if ($ruff -ne 0) { exit $ruff }
}

function Format-Code {
    Write-Host "Formatando código..."
    ruff check --fix .
}

function Clean-Files {
    Write-Host "Removendo arquivos temporários..."
    if (Test-Path "build") { Remove-Item -Recurse -Force "build" }
    if (Test-Path "dist") { Remove-Item -Recurse -Force "dist" }
    if (Test-Path "*.egg-info") { Remove-Item -Recurse -Force "*.egg-info" }
    if (Test-Path ".pytest_cache") { Remove-Item -Recurse -Force ".pytest_cache" }
    if (Test-Path ".coverage") { Remove-Item -Force ".coverage" }
    if (Test-Path "htmlcov") { Remove-Item -Recurse -Force "htmlcov" }
    
    # Remove __pycache__ directories
    Get-ChildItem -Recurse -Directory -Filter "__pycache__" | Remove-Item -Recurse -Force
    Get-ChildItem -Recurse -Filter "*.pyc" | Remove-Item -Force
}

function Build-Package {
    Write-Host "Construindo pacote..."
    Clean-Files
    python -m build
}


function Run-IntegrationTest {
    Write-Host "Executando teste de integração completo..."
    
    # Cria diretório temporário
    $tempDir = "temp_integration_test"
    if (Test-Path $tempDir) { Remove-Item -Recurse -Force $tempDir }
    New-Item -ItemType Directory -Path $tempDir
    
    try {
        Push-Location $tempDir
        
        # Executa comandos de integração
        python -m daedaluspy.cli create-lib integration_lib
        if ($LASTEXITCODE -ne 0) { throw "Falha ao criar biblioteca" }
        
        python -m daedaluspy.cli create-data TestEntity --tier raw --cloud azure
        if ($LASTEXITCODE -ne 0) { throw "Falha ao criar entidade" }
        
        python -m daedaluspy.cli create-service TestService --type api
        if ($LASTEXITCODE -ne 0) { throw "Falha ao criar serviço" }
        
        python -m daedaluspy.cli create-pipeline test TestEntity --tier raw --output .
        if ($LASTEXITCODE -ne 0) { throw "Falha ao criar pipeline" }
        
        Write-Host "OK Teste de integracao passou!" -ForegroundColor Green
    }
    catch {
        Write-Host "ERRO Teste de integracao falhou: $_" -ForegroundColor Red
        exit 1
    }
    finally {
        Pop-Location
        if (Test-Path $tempDir) { Remove-Item -Recurse -Force $tempDir }
    }
}

function Run-WheelDemo {
    Write-Host "Demonstração de build e instalação de wheel..." -ForegroundColor Yellow
    
    # Cria biblioteca de demonstração
    $tempDir = "temp_wheel_demo"
    if (Test-Path $tempDir) { Remove-Item -Recurse -Force $tempDir }
    New-Item -ItemType Directory -Path $tempDir
    
    try {
        Push-Location $tempDir
        
        # Cria uma biblioteca simples
        Write-Host "1. Criando biblioteca de demonstração..."
        python -m daedaluspy.cli create-lib demo_wheel_lib
        if ($LASTEXITCODE -ne 0) { throw "Falha ao criar biblioteca demo" }
        
        # Constrói wheel
        Write-Host "2. Construindo wheel..."
        python -m daedaluspy.cli build-wheel demo_wheel_lib
        if ($LASTEXITCODE -ne 0) { throw "Falha ao construir wheel" }
        
        # Testa instalação
        Write-Host "3. Testando instalação..."  
        python -m daedaluspy.cli install-library demo_wheel_lib --editable --test-import
        if ($LASTEXITCODE -ne 0) { throw "Falha ao instalar biblioteca" }
        
        Write-Host "✓ Demonstração de wheel concluída com sucesso!" -ForegroundColor Green
    }
    catch {
        Write-Host "✗ Demonstração de wheel falhou: $_" -ForegroundColor Red
        exit 1
    }
    finally {
        Pop-Location
        if (Test-Path $tempDir) { Remove-Item -Recurse -Force $tempDir }
    }
}

# Executa o comando solicitado
switch ($Command.ToLower()) {
    "help" { Show-Help }
    "install" { Install-Package }
    "test" { Run-Tests }
    "test-cov" { Run-TestsWithCoverage }
    "test-fast" { Run-FastTests }
    "lint" { Run-Lint }
    "format" { Format-Code }
    "clean" { Clean-Files }
    "build" { Build-Package }
    "integration-test" { Run-IntegrationTest }
    "demo-wheel" { Run-WheelDemo }
    default { 
        Write-Host "Comando nao reconhecido: $Command" -ForegroundColor Red
        Show-Help 
    }
}

# O CI e quem chama o script precisam ver a falha
exit $LASTEXITCODE
