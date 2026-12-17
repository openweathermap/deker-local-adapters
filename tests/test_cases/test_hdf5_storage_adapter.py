import tracemalloc

from collections.abc import Iterator
from pathlib import Path

import h5py
import numpy as np
import pytest

from deker.types import Numeric, Slice
from deker_tools.slices import create_shape_from_slice

from deker_local_adapters import HDF5CompressionOpts, HDF5Options, HDF5StorageAdapter

ARRAY_SHAPE = (10, 20)
ARRAY_CELLS = 10 * 20

# An Array of 16 MB: large enough to tell its size from the memory that a write takes besides the new data
LARGE_ARRAY_SHAPE = (2000, 1000)
LARGE_ARRAY_BYTES = 2000 * 1000 * np.dtype(np.float64).itemsize

DTYPES = [
    pytest.param(np.float64, np.nan, id="float64 with NaN"),
    pytest.param(np.float32, -9999.0, id="float32 with -9999"),
    pytest.param(np.float16, np.nan, id="float16 with NaN"),
    pytest.param(np.longdouble, np.nan, id="longdouble with NaN"),
    pytest.param(np.complex128, np.nan, id="complex128 with NaN"),
    pytest.param(complex, np.nan, id="built-in complex with NaN"),
    pytest.param(np.int32, -9999, id="int32 with -9999"),
    pytest.param(np.int8, -128, id="int8 with its minimum"),
    pytest.param(np.int64, np.iinfo(np.int64).min, id="int64 with its minimum"),
    pytest.param(np.uint8, 0, id="uint8 with 0"),
]

OPTIONS = [
    pytest.param(None, id="no options"),
    pytest.param(HDF5Options(chunks=True), id="chunks"),
    pytest.param(
        HDF5Options(chunks=(5, 5), compression_opts=HDF5CompressionOpts(compression="gzip", compression_opts=4)),
        id="chunks and gzip",
    ),
]

# Options for the large Array: its chunks are larger, so that it does not fall into thousands of them
LARGE_ARRAY_OPTIONS = [
    pytest.param(None, id="no options"),
    pytest.param(HDF5Options(chunks=True), id="chunks"),
    pytest.param(
        HDF5Options(chunks=(100, 100), compression_opts=HDF5CompressionOpts(compression="gzip", compression_opts=4)),
        id="chunks and gzip",
    ),
]

BOUNDS = [
    pytest.param(np.index_exp[:, :], id="whole Array"),
    pytest.param(np.index_exp[2:4, 5:10], id="block"),
    pytest.param(np.index_exp[3, :], id="row"),
    pytest.param(np.index_exp[:, 7], id="column"),
    pytest.param(np.index_exp[3, 7], id="cell"),
]

# The Subset that is written before the Subsets with READ_BOUNDS are read
WRITTEN_BOUNDS = np.index_exp[2:4, 5:10]

READ_BOUNDS = [
    pytest.param(np.index_exp[2:4, 5:10], id="written cells only"),
    pytest.param(np.index_exp[6:9, 12:18], id="block of cells that are not written"),
    pytest.param(np.index_exp[0:3, 3:8], id="block of written and not written cells"),
    pytest.param(np.index_exp[3, :], id="row of written and not written cells"),
    pytest.param(np.index_exp[:, 0], id="column of cells that are not written"),
    pytest.param(np.index_exp[9, 19], id="cell that is not written"),
]

LARGE_ARRAY_BOUNDS = [
    pytest.param(np.index_exp[:10, :10], id="100 cells"),
    pytest.param(np.index_exp[:, :], id="whole Array"),
]


def create_file(directory: Path, array_shape: tuple[int, ...]) -> Path:
    """Creates a file of an Array without data.

    :param directory: directory for the file
    :param array_shape: shape of the Array
    """
    path = directory / f"array{HDF5StorageAdapter.file_ext}"
    HDF5StorageAdapter().create(path, array_shape, {})
    return path


def fill_array(array_shape: tuple[int, ...], dtype: type[Numeric], fill_value: Numeric) -> np.ndarray:
    """Returns the data of an Array in which every cell is empty.

    :param array_shape: shape of the Array
    :param dtype: data type of the Array
    :param fill_value: fill value of the Array
    """
    return np.full(array_shape, fill_value, dtype=dtype)


def numbers(shape: tuple[int, ...], dtype: type[Numeric], first: int) -> np.ndarray:
    """Returns data without fill values: a hundred of numbers in a row, repeated, which begin with the given one.

    The numbers fit every data type of the tests if the first one is not greater than 28.

    :param shape: shape of the data
    :param dtype: data type
    :param first: the first number
    """
    return (np.arange(int(np.prod(shape))) % 100 + first).astype(dtype).reshape(shape)


def count_fill_values(data: np.ndarray, fill_value: Numeric) -> int:
    """Returns the number of the cells that have the fill value.

    :param data: data of an Array
    :param fill_value: fill value of the Array
    """
    if np.isnan(fill_value):
        return int(np.count_nonzero(np.isnan(data)))
    return int(np.count_nonzero(data == fill_value))


def read_file(path: Path) -> tuple[bool, int]:
    """Returns whether the file has the data of the Array and the number of its empty cells as the file keeps it.

    :param path: path to the file of the Array
    """
    with h5py.File(path, mode="r", locking=False) as f:
        return "data" in f, int(f["empty_cells"][()])


@pytest.fixture()
def traced_memory() -> Iterator[None]:
    """Traces the memory that Python allocates during a test."""
    tracemalloc.start()
    yield
    tracemalloc.stop()


class TestUpdateDataFirstWrite:
    """Tests of the first write to an Array, which creates its data."""

    @pytest.mark.parametrize("options", LARGE_ARRAY_OPTIONS)
    @pytest.mark.parametrize("bounds", LARGE_ARRAY_BOUNDS)
    def test_first_write_takes_no_memory_for_whole_array(
        self, tmp_path: Path, traced_memory: None, bounds: Slice, options: HDF5Options | None
    ):
        """Tests that the first write takes no memory of the whole Array size besides the new data.

        :param tmp_path: temporary directory of the test
        :param traced_memory: traces the allocated memory
        :param bounds: bounds of the Subset
        :param options: chunking and compression options
        """
        path = create_file(tmp_path, LARGE_ARRAY_SHAPE)
        data = np.ones(create_shape_from_slice(LARGE_ARRAY_SHAPE, bounds), dtype=np.float64)
        taken_before, _ = tracemalloc.get_traced_memory()
        tracemalloc.reset_peak()

        HDF5StorageAdapter().update_data(path, bounds, data, np.float64, LARGE_ARRAY_SHAPE, np.nan, options)

        _, peak = tracemalloc.get_traced_memory()
        # the count of the fill values in the new data takes a byte per cell, which is far less than the Array
        assert peak - taken_before < LARGE_ARRAY_BYTES / 2

    @pytest.mark.parametrize("options", OPTIONS)
    @pytest.mark.parametrize(("dtype", "fill_value"), DTYPES)
    def test_first_write_creates_data_with_fill_value_of_array(
        self, tmp_path: Path, dtype: type[Numeric], fill_value: Numeric, options: HDF5Options | None
    ):
        """Tests that the data is created with the fill value of the Array for the cells that are not written.

        :param tmp_path: temporary directory of the test
        :param dtype: data type of the Array
        :param fill_value: fill value of the Array
        :param options: chunking and compression options
        """
        path = create_file(tmp_path, ARRAY_SHAPE)
        data = numbers((2, 5), dtype, first=1)

        HDF5StorageAdapter().update_data(path, np.index_exp[2:4, 5:10], data, dtype, ARRAY_SHAPE, fill_value, options)

        with h5py.File(path, mode="r", locking=False) as f:
            data_fill_value = f["data"].fillvalue
            data_dtype = f["data"].dtype
        assert np.array_equal(data_fill_value, fill_value, equal_nan=True)
        assert data_dtype == dtype

    @pytest.mark.parametrize("options", OPTIONS)
    @pytest.mark.parametrize(("dtype", "fill_value"), DTYPES)
    @pytest.mark.parametrize("bounds", BOUNDS)
    def test_first_write_changes_cells_of_subset_only(
        self, tmp_path: Path, bounds: Slice, dtype: type[Numeric], fill_value: Numeric, options: HDF5Options | None
    ):
        """Tests that after the first write the Subset has the new data and the other cells are empty.

        :param tmp_path: temporary directory of the test
        :param bounds: bounds of the Subset
        :param dtype: data type of the Array
        :param fill_value: fill value of the Array
        :param options: chunking and compression options
        """
        path = create_file(tmp_path, ARRAY_SHAPE)
        expected = fill_array(ARRAY_SHAPE, dtype, fill_value)
        data = numbers(expected[bounds].shape, dtype, first=1)
        expected[bounds] = data
        adapter = HDF5StorageAdapter()

        adapter.update_data(path, bounds, data, dtype, ARRAY_SHAPE, fill_value, options)

        result = adapter.read_data(path, ARRAY_SHAPE, np.index_exp[:, :], fill_value, dtype)
        assert result.dtype == dtype
        assert np.array_equal(result, expected, equal_nan=True)

    @pytest.mark.parametrize("options", OPTIONS)
    @pytest.mark.parametrize(("dtype", "fill_value"), DTYPES)
    @pytest.mark.parametrize("bounds", BOUNDS)
    def test_second_write_keeps_cells_of_first_write(
        self, tmp_path: Path, bounds: Slice, dtype: type[Numeric], fill_value: Numeric, options: HDF5Options | None
    ):
        """Tests that the second write changes its own Subset and keeps the other cells of the first one.

        :param tmp_path: temporary directory of the test
        :param bounds: bounds of the second Subset
        :param dtype: data type of the Array
        :param fill_value: fill value of the Array
        :param options: chunking and compression options
        """
        path = create_file(tmp_path, ARRAY_SHAPE)
        first_bounds = np.index_exp[0:5, 0:10]
        expected = fill_array(ARRAY_SHAPE, dtype, fill_value)
        first_data = numbers(expected[first_bounds].shape, dtype, first=1)
        expected[first_bounds] = first_data
        second_data = numbers(expected[bounds].shape, dtype, first=20)
        expected[bounds] = second_data
        adapter = HDF5StorageAdapter()

        adapter.update_data(path, first_bounds, first_data, dtype, ARRAY_SHAPE, fill_value, options)
        adapter.update_data(path, bounds, second_data, dtype, ARRAY_SHAPE, fill_value, options)

        result = adapter.read_data(path, ARRAY_SHAPE, np.index_exp[:, :], fill_value, dtype)
        assert np.array_equal(result, expected, equal_nan=True)

    @pytest.mark.parametrize("options", OPTIONS)
    @pytest.mark.parametrize(("dtype", "fill_value"), DTYPES)
    @pytest.mark.parametrize("bounds", BOUNDS)
    def test_first_write_puts_one_value_into_every_cell_of_subset(
        self, tmp_path: Path, bounds: Slice, dtype: type[Numeric], fill_value: Numeric, options: HDF5Options | None
    ):
        """Tests that the first write of one value instead of an array puts it into every cell of the Subset.

        :param tmp_path: temporary directory of the test
        :param bounds: bounds of the Subset
        :param dtype: data type of the Array
        :param fill_value: fill value of the Array
        :param options: chunking and compression options
        """
        path = create_file(tmp_path, ARRAY_SHAPE)
        value = dtype(7)
        expected = fill_array(ARRAY_SHAPE, dtype, fill_value)
        expected[bounds] = value
        adapter = HDF5StorageAdapter()

        adapter.update_data(path, bounds, value, dtype, ARRAY_SHAPE, fill_value, options)

        result = adapter.read_data(path, ARRAY_SHAPE, np.index_exp[:, :], fill_value, dtype)
        assert np.array_equal(result, expected, equal_nan=True)

    @pytest.mark.parametrize("options", OPTIONS)
    @pytest.mark.parametrize(("dtype", "fill_value"), DTYPES)
    @pytest.mark.parametrize("read_bounds", READ_BOUNDS)
    def test_first_write_gives_fill_value_for_cells_that_are_not_written(
        self,
        tmp_path: Path,
        read_bounds: Slice,
        dtype: type[Numeric],
        fill_value: Numeric,
        options: HDF5Options | None,
    ):
        """Tests that a Subset read after the first write has the fill value in the cells that are not written.

        :param tmp_path: temporary directory of the test
        :param read_bounds: bounds of the Subset that is read
        :param dtype: data type of the Array
        :param fill_value: fill value of the Array
        :param options: chunking and compression options
        """
        path = create_file(tmp_path, ARRAY_SHAPE)
        expected = fill_array(ARRAY_SHAPE, dtype, fill_value)
        data = numbers(expected[WRITTEN_BOUNDS].shape, dtype, first=1)
        expected[WRITTEN_BOUNDS] = data
        adapter = HDF5StorageAdapter()

        adapter.update_data(path, WRITTEN_BOUNDS, data, dtype, ARRAY_SHAPE, fill_value, options)

        result = adapter.read_data(path, ARRAY_SHAPE, read_bounds, fill_value, dtype)
        assert np.array_equal(result, expected[read_bounds], equal_nan=True)

    @pytest.mark.parametrize("options", OPTIONS)
    @pytest.mark.parametrize(("dtype", "fill_value"), DTYPES)
    @pytest.mark.parametrize("bounds", BOUNDS)
    def test_first_write_counts_empty_cells(
        self, tmp_path: Path, bounds: Slice, dtype: type[Numeric], fill_value: Numeric, options: HDF5Options | None
    ):
        """Tests that after the first write of an array the file keeps the right number of empty cells.

        The new data has a fill value in its first cell if it has more cells than one.

        :param tmp_path: temporary directory of the test
        :param bounds: bounds of the Subset
        :param dtype: data type of the Array
        :param fill_value: fill value of the Array
        :param options: chunking and compression options
        """
        path = create_file(tmp_path, ARRAY_SHAPE)
        expected = fill_array(ARRAY_SHAPE, dtype, fill_value)
        data = numbers(expected[bounds].shape, dtype, first=1)
        if data.size > 1:
            data.flat[0] = fill_value
        expected[bounds] = data

        HDF5StorageAdapter().update_data(path, bounds, data, dtype, ARRAY_SHAPE, fill_value, options)

        has_data, empty_cells = read_file(path)
        assert has_data
        assert empty_cells == count_fill_values(expected, fill_value)

    @pytest.mark.parametrize("options", OPTIONS)
    @pytest.mark.parametrize(("dtype", "fill_value"), DTYPES)
    @pytest.mark.parametrize("bounds", BOUNDS)
    def test_first_write_of_fill_values_creates_no_data(
        self, tmp_path: Path, bounds: Slice, dtype: type[Numeric], fill_value: Numeric, options: HDF5Options | None
    ):
        """Tests that the first write of nothing but fill values leaves the Array without data.

        :param tmp_path: temporary directory of the test
        :param bounds: bounds of the Subset
        :param dtype: data type of the Array
        :param fill_value: fill value of the Array
        :param options: chunking and compression options
        """
        path = create_file(tmp_path, ARRAY_SHAPE)
        expected = fill_array(ARRAY_SHAPE, dtype, fill_value)
        data = fill_array(expected[bounds].shape, dtype, fill_value)
        adapter = HDF5StorageAdapter()

        adapter.update_data(path, bounds, data, dtype, ARRAY_SHAPE, fill_value, options)

        assert read_file(path) == (False, ARRAY_CELLS)
        result = adapter.read_data(path, ARRAY_SHAPE, np.index_exp[:, :], fill_value, dtype)
        assert np.array_equal(result, expected, equal_nan=True)

    @pytest.mark.parametrize("options", OPTIONS)
    @pytest.mark.parametrize(("dtype", "fill_value"), DTYPES)
    def test_failed_first_write_leaves_array_without_data(
        self, tmp_path: Path, dtype: type[Numeric], fill_value: Numeric, options: HDF5Options | None
    ):
        """Tests that the first write that fails leaves no data in the file and keeps the number of empty cells.

        The write fails because the new data does not fit the Subset.

        :param tmp_path: temporary directory of the test
        :param dtype: data type of the Array
        :param fill_value: fill value of the Array
        :param options: chunking and compression options
        """
        path = create_file(tmp_path, ARRAY_SHAPE)
        data = numbers((3, 3), dtype, first=1)

        with pytest.raises((TypeError, ValueError)):
            HDF5StorageAdapter().update_data(
                path, np.index_exp[2:4, 5:10], data, dtype, ARRAY_SHAPE, fill_value, options
            )

        assert read_file(path) == (False, ARRAY_CELLS)
