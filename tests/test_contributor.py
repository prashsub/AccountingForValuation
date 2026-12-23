import runpy
from pathlib import Path


def test_example_reader():
    module = runpy.run_path("examples/adapter.py")
    records = module["read_demo"]()
    assert len(records.rows) == 2 and not records.rejected
    assert module["selected"](records, "2025-02-04").status == "missing"
    result = module["selected"](records, "2025-02-05")
    assert result.fact.value == 1200
    assert result.fact.source.accession == "DEMO-01"
    assert result.fact.context == "all"
    assert set(dict(result.audit).values()) == {"dimensions", "selected"}
    assert Path("examples/adapter.py").is_file()


def test_adapter_command(capsys):
    runpy.run_path("examples/adapter.py", run_name="__main__")
    assert capsys.readouterr().out.splitlines() == [
        "2025-02-04 missing",
        "2025-02-05 selected 1200 USD DEMO-01",
    ]
