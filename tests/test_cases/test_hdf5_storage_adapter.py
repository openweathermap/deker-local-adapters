from pathlib import Path
from typing import Any, Optional

import h5py
import numpy as np
import pytest

from deker.types import Slice
from pytest_mock import MockerFixture

from deker_local_adapters import LocalArrayAdapter
from deker_local_adapters.storage_adapters.hdf5 import hdf5_storage_adapter
from deker_local_adapters.storage_adapters.hdf5.hdf5_storage_adapter import HDF5StorageAdapter

SHAPE = (4, 5)
NAN = float("nan")
INT_FILL = np.iinfo(np.int64).min


@pytest.fixture()
def adapter(local_array_adapter: LocalArrayAdapter) -> HDF5StorageAdapter:
    """Returns the storage adapter of an array adapter: it has the Deker memory limit set.

    :param local_array_adapter: array adapter that owns the storage adapter
    """
    return local_array_adapter.storage_adapter


@pytest.fixture()
def dataset(tmp_path: Path) -> h5py.Dataset:
    """Returns a float dataset of an hdf5 file with fill values in the first two rows.

    :param tmp_path: temporary directory of the test
    """
    data = np.arange(1, 21, dtype=float).reshape(SHAPE)
    data[0:2] = NAN
    with h5py.File(tmp_path / "array.hdf5", "w") as f:
        yield f.create_dataset("data", data=data)


class TestHDF5StorageAdapterEmptyCells:
    """Class for testing how hdf5 storage adapter counts empty cells."""

    @pytest.mark.parametrize(
        ("data", "fill_value", "expected"),
        [
            pytest.param(np.asarray([1.0, NAN, 3.0, NAN]), NAN, 2, id="nan in float data"),
            pytest.param(np.asarray([1.0, 2.0]), NAN, 0, id="no nan in float data"),
            pytest.param(np.asarray([[NAN, NAN], [NAN, NAN]]), NAN, 4, id="nan only"),
            pytest.param(NAN, NAN, 1, id="nan scalar"),
            pytest.param([1.0, NAN, NAN], NAN, 2, id="nan in a list"),
            pytest.param([[INT_FILL, 1], [2, INT_FILL]], INT_FILL, 2, id="fill value in a nested list"),
            pytest.param([1, 2], INT_FILL, 0, id="no fill value in a list"),
            pytest.param(1.5, NAN, 0, id="float scalar"),
            pytest.param(np.asarray([INT_FILL, 2, INT_FILL]), INT_FILL, 2, id="fill value in integer data"),
            pytest.param(np.asarray([1, 2, 3]), INT_FILL, 0, id="no fill value in integer data"),
            pytest.param(np.asarray([0, 0, 3]), 0, 2, id="zero as fill value"),
            pytest.param(INT_FILL, INT_FILL, 1, id="fill value scalar"),
            pytest.param(7, INT_FILL, 0, id="integer scalar"),
        ],
    )
    def test_count_fill_values(self, adapter: HDF5StorageAdapter, data: Any, fill_value: Any, expected: int):
        """Tests counting the cells holding the fill value.

        :param adapter: storage adapter
        :param data: data to look through
        :param fill_value: fill value to count
        :param expected: expected number of the cells
        """
        assert adapter._count_fill_values(data, fill_value) == expected

    @pytest.mark.parametrize(
        ("shape", "bounds", "portion", "expected"),
        [
            pytest.param(SHAPE, np.index_exp[:], 100, [np.index_exp[0:4, :]], id="all in one part"),
            pytest.param(SHAPE, np.index_exp[:], 20, [np.index_exp[0:4, :]], id="portion equal to the Array"),
            pytest.param(
                SHAPE, np.index_exp[:], 10, [np.index_exp[0:2, :], np.index_exp[2:4, :]], id="two rows a part"
            ),
            pytest.param(
                SHAPE,
                np.index_exp[:],
                15,
                [np.index_exp[0:3, :], np.index_exp[3:4, :]],
                id="last part is shorter",
            ),
            pytest.param(
                SHAPE,
                np.index_exp[1:4],
                5,
                [np.index_exp[1:2, :], np.index_exp[2:3, :], np.index_exp[3:4, :]],
                id="a row a part",
            ),
            pytest.param(
                SHAPE,
                np.index_exp[1:3],
                1,
                [np.index_exp[1:2, :], np.index_exp[2:3, :]],
                id="portion less than a row",
            ),
            pytest.param(
                SHAPE,
                np.index_exp[1:3, 0:2],
                2,
                [np.index_exp[1:2, 0:2], np.index_exp[2:3, 0:2]],
                id="slices in both dimensions",
            ),
            pytest.param(
                SHAPE,
                np.index_exp[1, :],
                2,
                [np.index_exp[1, 0:2], np.index_exp[1, 2:4], np.index_exp[1, 4:5]],
                id="index then slice",
            ),
            pytest.param(
                SHAPE,
                np.index_exp[:, 1],
                2,
                [np.index_exp[0:2, 1], np.index_exp[2:4, 1]],
                id="slice then index",
            ),
            pytest.param(
                SHAPE,
                np.index_exp[-1],
                3,
                [np.index_exp[-1, 0:3], np.index_exp[-1, 3:5]],
                id="negative index, short bounds",
            ),
            pytest.param(SHAPE, slice(0, 2), 5, [np.index_exp[0:1, :], np.index_exp[1:2, :]], id="bare slice"),
            pytest.param(SHAPE, 2, 5, [np.index_exp[2, 0:5]], id="bare index"),
            pytest.param(SHAPE, np.index_exp[1, 2], 1, [np.index_exp[1, 2]], id="one cell"),
            pytest.param(SHAPE, np.index_exp[2:2], 5, [], id="empty slice"),
            pytest.param((), (), 5, [()], id="Array without dimensions"),
        ],
    )
    def test_split_bounds(self, adapter: HDF5StorageAdapter, shape: tuple, bounds: Slice, portion: int, expected: list):
        """Tests splitting bounds into parts to read one after another.

        :param adapter: storage adapter
        :param shape: shape of the Array
        :param bounds: bounds to split
        :param portion: wanted number of cells in a part
        :param expected: expected parts
        """
        assert list(adapter._split_bounds(shape, bounds, portion)) == expected

    @pytest.mark.parametrize("memory_limit", [1, 1000, 8000, 24000, 40000, 56000, 160000, 8000000])
    @pytest.mark.parametrize(
        ("bounds", "expected"),
        [
            pytest.param((), 10, id="whole Array"),
            pytest.param(np.index_exp[:], 10, id="whole Array as a slice"),
            pytest.param(np.index_exp[0:2], 10, id="empty rows"),
            pytest.param(np.index_exp[2:4], 0, id="written rows"),
            pytest.param(np.index_exp[1:3], 5, id="empty and written rows"),
            pytest.param(np.index_exp[:, 0:2], 4, id="columns"),
            pytest.param(np.index_exp[1, :], 5, id="one empty row"),
            pytest.param(np.index_exp[0, 0], 1, id="empty cell"),
            pytest.param(np.index_exp[3, 4], 0, id="written cell"),
        ],
    )
    def test_count_fill_values_in_file(
        self,
        adapter: HDF5StorageAdapter,
        dataset: h5py.Dataset,
        bounds: Slice,
        expected: int,
        memory_limit: int,
    ):
        """Tests counting fill values in a part of the data in a file with any Deker memory limit.

        :param adapter: storage adapter
        :param dataset: dataset with fill values in the first two rows
        :param bounds: bounds to look through
        :param expected: expected number of fill values
        :param memory_limit: Deker memory limit, bytes
        """
        adapter.memory_limit = memory_limit

        assert adapter._count_fill_values_in_file(dataset, SHAPE, bounds, NAN) == expected

    @pytest.mark.parametrize(
        ("dtype", "memory_limit", "expected_cells"),
        [
            pytest.param(np.float64, 80_000, 10, id="float64"),
            pytest.param(np.float64, 87_000, 10, id="float64, portion not a multiple of the cell size"),
            pytest.param(np.float64, 87_999, 10, id="float64, portion with a fraction of a byte"),
            pytest.param(np.float64, 7_000, 1, id="float64, portion less than one cell"),
            pytest.param(np.float64, 1, 1, id="float64, portion less than one byte"),
            pytest.param(np.float64, 1024**3, 134_217, id="float64, one gigabyte"),
            pytest.param(np.float32, 80_000, 20, id="float32"),
            pytest.param(np.int64, 80_000, 10, id="int64"),
            pytest.param(np.int16, 80_000, 40, id="int16"),
            pytest.param(np.int8, 80_000, 80, id="int8"),
            pytest.param(np.complex128, 80_000, 5, id="complex128"),
        ],
    )
    def test_count_fill_values_in_file_reads_a_share_of_memory_limit(
        self,
        adapter: HDF5StorageAdapter,
        tmp_path: Path,
        mocker: MockerFixture,
        dtype: type,
        memory_limit: int,
        expected_cells: int,
    ):
        """Tests that a read portion is a share of the Deker memory limit turned into cells by the dtype.

        :param adapter: storage adapter
        :param tmp_path: temporary directory of the test
        :param mocker: pytest mocker
        :param dtype: dtype of the data in the file
        :param memory_limit: Deker memory limit, bytes
        :param expected_cells: expected number of cells to read at once
        """
        adapter.memory_limit = memory_limit
        split_bounds = mocker.spy(adapter, "_split_bounds")
        with h5py.File(tmp_path / "array.hdf5", "w") as f:
            ds = f.create_dataset("data", data=np.ones(SHAPE, dtype=dtype))

            adapter._count_fill_values_in_file(ds, SHAPE, np.index_exp[:], 0)

        assert hdf5_storage_adapter.EMPTY_CELLS_COUNT_MEMORY_SHARE == 0.001
        split_bounds.assert_called_once_with(SHAPE, np.index_exp[:], expected_cells)

    @pytest.mark.parametrize(
        ("has_data", "stored", "bounds", "written_fill_values", "expected", "reads"),
        [
            pytest.param(True, 10, np.index_exp[:], 0, 0, 0, id="whole Array gets numbers"),
            pytest.param(True, 10, np.index_exp[:], 20, 20, 0, id="whole Array gets fill values"),
            pytest.param(True, 30, np.index_exp[:], 7, 7, 0, id="whole Array, overstated counter"),
            pytest.param(False, 20, np.index_exp[0:2], 0, 10, 0, id="no data, part gets numbers"),
            pytest.param(False, 20, np.index_exp[0:2], 10, 20, 0, id="no data, part gets fill values"),
            pytest.param(False, 20, np.index_exp[0:2], 3, 13, 0, id="no data, part gets both"),
            pytest.param(False, 0, np.index_exp[0:2], 3, 13, 0, id="no data, understated counter"),
            pytest.param(True, 0, np.index_exp[2:4], 4, 4, 0, id="counter is zero"),
            pytest.param(True, -5, np.index_exp[2:4], 4, 4, 0, id="counter is negative"),
            pytest.param(True, 10, np.index_exp[2:4], 0, 10, 1, id="numbers over written part"),
            pytest.param(True, 10, np.index_exp[0:2], 0, 0, 1, id="numbers over empty part"),
            pytest.param(True, 10, np.index_exp[0:2], 10, 10, 1, id="fill values over empty part"),
            pytest.param(True, 10, np.index_exp[1:3], 10, 15, 1, id="fill values over empty and written part"),
            pytest.param(True, 10, np.index_exp[0, 0], 0, 9, 1, id="number into empty cell"),
            pytest.param(True, 10, np.index_exp[3, 4], 1, 11, 1, id="fill value into written cell"),
            pytest.param(True, 3, np.index_exp[0:2], 0, 0, 1, id="understated counter, numbers over empty part"),
            pytest.param(True, 3, np.index_exp[0:2], 10, 10, 1, id="understated counter, fill values"),
            pytest.param(True, 10, np.index_exp[2:4], 10, 20, 2, id="rest of the Array gets fill values"),
            pytest.param(True, 15, np.index_exp[2:3], 5, 15, 2, id="overstated counter reaches the Array size"),
            pytest.param(True, 20, np.index_exp[2:3], 0, 10, 2, id="counter says empty, part gets numbers"),
            pytest.param(True, 30, np.index_exp[0:2], 10, 10, 2, id="counter above the Array size"),
            pytest.param(True, 16, np.index_exp[3, 4], 1, 17, 1, id="overstated counter below the Array size is kept"),
        ],
    )
    def test_count_empty_cells_after_write(
        self,
        adapter: HDF5StorageAdapter,
        dataset: h5py.Dataset,
        mocker: MockerFixture,
        has_data: bool,
        stored: int,
        bounds: Slice,
        written_fill_values: int,
        expected: int,
        reads: int,
    ):
        """Tests the number of empty cells after a write and how many times the file is read to get it.

        :param adapter: storage adapter
        :param dataset: dataset with fill values in the first two rows
        :param mocker: pytest mocker
        :param has_data: whether the file has data
        :param stored: number of empty cells stored in the file
        :param bounds: bounds to be written
        :param written_fill_values: number of fill values among the values to be written
        :param expected: expected number of empty cells
        :param reads: expected number of counts made by reading the file
        """
        ds: Optional[h5py.Dataset] = dataset if has_data else None
        count_in_file = mocker.spy(adapter, "_count_fill_values_in_file")

        result = adapter._count_empty_cells_after_write(
            ds=ds,
            stored_empty_cells=stored,
            array_shape=SHAPE,
            bounds=bounds,
            fill_value=NAN,
            written_fill_values=written_fill_values,
        )

        assert result == expected
        assert count_in_file.call_count == reads
