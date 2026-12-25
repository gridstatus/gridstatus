import pytest

import gridstatus
from gridstatus.base import _interconnection_columns


# The other ISOs are covered in their own test files. TestISONE skips this.
def test_get_isone_interconnection_queue():
    queue = gridstatus.ISONE().get_interconnection_queue()

    assert not queue.empty
    assert set(_interconnection_columns).issubset(queue.columns)


def test_ieso_has_no_interconnection_queue():
    with pytest.raises(NotImplementedError):
        gridstatus.IESO().get_interconnection_queue()
