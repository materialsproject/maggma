"""
Exercise the ImportError fallbacks for optional dependencies.

Each test executes a fresh copy of the module's source (under a private name, so the
real, already-imported module is left untouched) while the optional packages are
hidden from the import system.
"""

import importlib.util
import sys
from pathlib import Path

import maggma.cli.source_loader
import maggma.stores.advanced_stores


def _exec_fresh_copy(module, name):
    spec = importlib.util.spec_from_file_location(name, Path(module.__file__))
    fresh = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(fresh)
    return fresh


def _hide_modules(monkeypatch, *names):
    # A None entry in sys.modules makes `import <name>` raise ModuleNotFoundError
    for name in names:
        monkeypatch.setitem(sys.modules, name, None)


def test_advanced_stores_without_optional_deps(monkeypatch):
    _hide_modules(monkeypatch, "hvac", "mongogrant", "mongogrant.client", "mongogrant.config")
    fresh = _exec_fresh_copy(maggma.stores.advanced_stores, "maggma.stores._advanced_stores_no_optional")

    assert fresh.hvac is None
    assert fresh.Client is None


def test_source_loader_without_notebook_deps(monkeypatch):
    _hide_modules(monkeypatch, "nbformat", "IPython", "IPython.core", "IPython.core.interactiveshell")
    fresh = _exec_fresh_copy(maggma.cli.source_loader, "maggma.cli._source_loader_no_notebook")

    assert not hasattr(fresh, "nbformat")
    assert not hasattr(fresh, "InteractiveShell")


def test_real_modules_unaffected():
    # The fresh copies above must not replace the real modules
    assert sys.modules["maggma.stores.advanced_stores"] is maggma.stores.advanced_stores
    assert sys.modules["maggma.cli.source_loader"] is maggma.cli.source_loader
