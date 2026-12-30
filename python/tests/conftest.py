"""Archive fixtures shared by SDK and storage tests."""

import io

import pytest
import zstar


@pytest.fixture(scope="session")
def pointer() -> bytes:
    """An archive whose only member, ref, reads blob[1:4]."""
    output = io.BytesIO()
    with zstar.open(output, "w") as writer:
        writer.add_extents(zstar.Entry("ref"), [zstar.Extent.external("blob", offset=1, length=3)])
    return output.getvalue()
