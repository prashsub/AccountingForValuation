"""Unit namespaces actually used in the archived 10-Q and 10-Q/A."""

from pathlib import Path
from runpy import run_path
from types import SimpleNamespace

import pytest

reader = run_path(str(Path(__file__).resolve().parents[1] / "examples/inline_inventory.py"))


@pytest.mark.parametrize("local", ["shares", "pure"])
def test_inline_and_instance_qname_equivalence(local):
    namespace = "http://www.xbrl.org/2003/instance"
    inline = SimpleNamespace(nsmap={"xbrli": namespace})
    instance = SimpleNamespace(nsmap={None: namespace})
    expanded = reader["expanded"]
    assert (
        expanded(inline, "xbrli:" + local)
        == expanded(instance, local)
        == "{" + namespace + "}" + local
    )
    with pytest.raises(KeyError):
        expanded(inline, local)
