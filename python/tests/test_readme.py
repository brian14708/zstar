"""Check the published SDK examples in clean, isolated interpreters."""

import re
import subprocess
import sys
from pathlib import Path

import pytest

_README = Path(__file__).parents[1] / "README.md"
_EXAMPLES = re.findall(r"```python\n(.*?)\n```", _README.read_text(encoding="utf-8"), re.DOTALL)


@pytest.mark.parametrize(
    "example", _EXAMPLES, ids=[f"snippet-{i + 1}" for i in range(len(_EXAMPLES))]
)
def test_readme(example, tmp_path):
    if "import fsspec" in example:
        pytest.importorskip("fsspec")
    subprocess.run(
        [sys.executable, "-I", "-X", "faulthandler", "-c", example],
        cwd=tmp_path,
        check=True,
        timeout=30,
    )
