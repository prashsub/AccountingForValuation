"""Offline entry point shared with the installed coverage verifier."""

import sys
from pathlib import Path
from runpy import run_path

here = Path(__file__).resolve().parent
if (here.parent / "valuation" / "inline_inventory.py").is_file():
    reader = run_path(str(here.parent / "valuation" / "inline_inventory.py"))
else:
    from valuation import inline_inventory

    reader = vars(inline_inventory)
expanded = reader["expanded"]

if __name__ == "__main__":
    sys.addaudithook(run_path(str(here / "edgar_pair.py"))["offline"])
    reader["main"](*map(Path, sys.argv[1:]))
