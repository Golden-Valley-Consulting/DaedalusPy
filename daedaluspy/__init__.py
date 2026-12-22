"""
DaedalusPy - Data Engineering Library Code Generator
"""
from importlib.metadata import PackageNotFoundError, version

try:
    __version__ = version("daedaluspy")
except PackageNotFoundError:  # executando a partir do código-fonte sem instalar
    __version__ = "0.0.0"

__author__ = "Golden Valley Consulting"
