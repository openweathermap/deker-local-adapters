import json
import os

from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timezone
from pathlib import Path
from typing import Any
from uuid import uuid4

import h5py
import numpy as np
import pytest

from deker.arrays import Array
from deker.client import Client
from deker.collection import Collection
from deker.ctx import CTX
from deker.errors import DekerArrayError, DekerArrayTypeError, DekerValidationError
from deker.schemas import ArraySchema, DimensionSchema
from deker.tools import get_paths
from pytest_mock import MockerFixture

from deker_local_adapters import AdaptersFactory, LocalArrayAdapter
from deker_local_adapters.storage_adapters.hdf5.hdf5_storage_adapter import HDF5StorageAdapter

CLEAR_SHAPE = (4, 5)
CLEAR = "clear"
FILL = "fill"


@pytest.fixture(params=[float, int])
def filled_array(request: pytest.FixtureRequest, client: Client) -> Array:
    """Returns an Array of float or integer dtype with every cell written.

    No cell holds the fill value of the Array.

    :param request: pytest request with the dtype of the Array
    :param client: Client object
    """
    schema = ArraySchema(
        dtype=request.param,
        dimensions=[
            DimensionSchema(name="y", size=CLEAR_SHAPE[0]),
            DimensionSchema(name="x", size=CLEAR_SHAPE[1]),
        ],
    )
    collection = client.create_collection("clear_" + request.param.__name__, schema=schema)
    array = collection.create()
    array[:].update(np.arange(1, 21, dtype=request.param).reshape(CLEAR_SHAPE))
    yield array
    collection.delete()


def array_file(array: Array) -> Path:
    """Returns the path to the hdf5 file of the Array.

    :param array: Array object
    """
    paths = get_paths(array, array._adapter.collection_path)
    return paths.main / (array.id + array._adapter.file_ext)


def count_fill_values(data: np.ndarray, fill_value: Any) -> int:
    """Returns the number of cells holding the fill value.

    :param data: data to look through
    :param fill_value: fill value of the Array
    """
    if np.isnan(fill_value):
        return int(np.count_nonzero(np.isnan(data)))
    return int(np.count_nonzero(data == fill_value))


def apply_operations(array: Array, operations: list) -> np.ndarray:
    """Clears and updates parts of the Array one after another and returns the data expected in it.

    :param array: Array to change
    :param operations: pairs of bounds and action: CLEAR, FILL to write fill values or a number to write
    """
    expected = array[:].read()
    for bounds, action in operations:
        if action == CLEAR:
            array[bounds].clear()
            expected[bounds] = array.fill_value
            continue
        value = array.fill_value if action == FILL else action
        expected[bounds] = value
        array[bounds].update(expected[bounds])
    return expected


class TestArrayAdapter:
    """Class for testing local array adapter."""

    @pytest.mark.parametrize(
        "data",
        [
            np.ones(shape=(10, 10, 10)),
            np.ones(shape=(10, 10, 10)).tolist(),
            np.ndarray(shape=(10, 10, 10), dtype=float),
            np.ndarray(shape=(10, 10, 10), dtype=float).tolist(),
        ],
    )
    def test_array_adapter_creates_array(self, root_path, array: Array, data: Any, factory):
        """Tests if array adapter creates array properly.

        :param root_path: temporary collection root path
        :param array: Pre created array
        :param data: array data from parameters
        """
        coll_path = root_path / factory.ctx.config.collections_directory / array.collection
        paths = get_paths(array, coll_path)
        filename = str(array.id) + factory.ctx.storage_adapter.file_ext
        file_path = paths.main / filename
        symlink = paths.symlink / filename
        array_adapter = factory.get_array_adapter(coll_path, HDF5StorageAdapter)
        array_adapter.create(array)
        assert file_path.exists()
        array[:].update(data)
        assert symlink.exists()

        with h5py.File(file_path) as f:
            assert np.allclose(f["data"][:], np.asarray(data), equal_nan=True)

    def test_array_adapter_doesnt_create_with_same_primary_attrs(
        self, array_with_attributes: Array, array_collection_with_attributes: Collection
    ):
        array_adapter = array_with_attributes._adapter
        array_adapter.create(array_with_attributes)
        new_array = Array(
            collection=array_collection_with_attributes,
            adapter=array_adapter,
            primary_attributes=array_with_attributes.primary_attributes,
            custom_attributes=array_with_attributes.custom_attributes,
        )
        with pytest.raises(DekerValidationError):
            assert array_adapter.create(new_array)

    def test_array_adapter_fails_to_create_file_exists(self, root_path, array: Array, factory):
        """Tests if array adapter creates array properly.

        :param root_path: temporary array_collection root path
        :param array: Pre created array
        """
        coll_path = root_path / factory.ctx.config.collections_directory / array.collection
        paths = get_paths(array, coll_path)
        paths.create()
        filename = str(array.id) + factory.ctx.storage_adapter.file_ext
        file_path = paths.main / filename
        file_path.write_text("")
        array_adapter = factory.get_array_adapter(coll_path, HDF5StorageAdapter)
        with pytest.raises(DekerArrayError) as e:
            array_adapter.create(array)
        print(e.value)

    @pytest.mark.parametrize(
        ("data", "raised"),
        [
            (np.ones(shape=(3, 2, 2)), IndexError),
            (np.ones(shape=(2, 2, 2), dtype=int), DekerArrayTypeError),
            (
                [[[1.0, 1.0], [1.0, 1.0]], [[1.0, 1.0], [1.0, 1.0]], [[1.0, 1.0], [1.0, 1.0]]],
                IndexError,
            ),
            (
                (((1.0, 1.0), (1.0, 1.0)), ((1.0, 1.0), (1.0, 1.0)), ((1.0, 1.0), (1.0, 1.0))),
                IndexError,
            ),
            ([[["a", "b"], ["c", "d"]], [["e", "f"], ["g", "h"]]], DekerArrayTypeError),
            ("1,2,3", DekerArrayTypeError),
        ],
    )
    def test_array_adapter_raises_on_create(
        self,
        root_path,
        array: Array,
        factory,
        data: Any,
        raised: Exception,
    ):
        """Tests if array adapter raises on array creation.

        :param root_path: temporary array_collection root path
        :param array: Pre created array
        :param data: data to update the array
        """
        coll_path = root_path / factory.ctx.config.collections_directory / array.collection
        array_adapter = factory.get_array_adapter(coll_path, HDF5StorageAdapter)
        paths = get_paths(array, coll_path)
        filename = str(array.id) + array_adapter.storage_adapter.file_ext
        file_path = paths.main / filename
        symlink = paths.symlink / filename

        with pytest.raises(raised):  # type: ignore
            array_adapter.create(array)
            array[:].update(data)
            assert not file_path.exists()
            assert not symlink.exists()

    @pytest.mark.parametrize(
        "data",
        [
            np.ones(shape=(10, 10, 10)),
            np.ones(shape=(10, 10, 10)).tolist(),
            np.ndarray(shape=(10, 10, 10)),
            np.ndarray(shape=(10, 10, 10)).tolist(),
            np.empty(shape=(10, 10, 10)),
            np.empty(shape=(10, 10, 10)).tolist(),
        ],
    )
    def test_array_adapter_updates_array_data(self, root_path, array: Array, factory, data: Any):
        """Tests if array adapter updates array data properly.

        :param root_path: temporary array_collection root path
        :param array: Pre created array
        :param data: data to update the array
        """
        coll_path = root_path / factory.ctx.config.collections_directory / array.collection
        paths = get_paths(array, coll_path)
        array_adapter = factory.get_array_adapter(coll_path, HDF5StorageAdapter)
        filename = paths.main / (array.id + array_adapter.storage_adapter.file_ext)
        array_adapter.create(array)
        array[:].update(data)
        assert os.path.exists(filename)
        update_data = np.zeros(shape=(10, 10, 10))
        array_adapter.update(array, np.index_exp[:], update_data)
        with h5py.File(filename) as f:
            assert (f["data"][:] == update_data).all()

    def test_array_adapter_raises_on_update_no_data(self, root_path, array: Array, factory):
        """Tests if array adapter raises on update if data is None.

        :param root_path: temporary array_collection root path
        :param array: Pre created array
        """
        coll_path = root_path / factory.ctx.config.collections_directory / array.collection
        paths = get_paths(array, coll_path)
        array_adapter = factory.get_array_adapter(coll_path, HDF5StorageAdapter)
        filename = paths.main / (array.id + array_adapter.storage_adapter.file_ext)
        array_adapter.create(array)
        assert os.path.exists(filename)
        with pytest.raises(ValueError):
            assert array_adapter.update(array, np.index_exp[:], None)

    @pytest.mark.parametrize(
        "data",
        [
            np.ones(shape=(10, 10, 10)),
            np.ones(shape=(10, 10, 10)).tolist(),
        ],
    )
    def test_array_adapter_reads_data_from_array(
        self,
        root_path,
        array: Array,
        factory: AdaptersFactory,
        data: Any,
    ):
        """Tests if array adapter reads array data properly.

        :param root_path: temporary array_collection root path
        :param array: Pre created array
        :param data: data to update the array
        """
        coll_path = root_path / factory.ctx.config.collections_directory / array.collection
        paths = get_paths(array, coll_path)
        array_adapter = factory.get_array_adapter(coll_path, HDF5StorageAdapter)
        filename = paths.main / (array.id + factory.ctx.storage_adapter.file_ext)
        array_adapter.create(array)
        assert os.path.exists(filename)
        array[:].update(data)
        result = array_adapter.read_data(array, np.index_exp[:])
        assert (result == np.asarray(data)).all()

    def test_array_adapter_reads_cleared_data_from_array(
        self,
        root_path: Path,
        array: Array,
        factory: AdaptersFactory,
    ):
        """Tests if array adapter reads cleared array data properly.

        :param root_path: temporary array_collection root path
        :param array: Pre created array
        """
        coll_path = root_path / factory.ctx.config.collections_directory / array.collection
        paths = get_paths(array, coll_path)
        array_adapter = factory.get_array_adapter(coll_path, HDF5StorageAdapter)
        filename = paths.main / (array.id + factory.ctx.storage_adapter.file_ext)
        array_adapter.create(array)
        assert os.path.exists(filename)
        result = array_adapter.read_data(array, np.index_exp[:])
        assert (np.isnan(result)).all()  # type: ignore[arg-type]
        assert result.dtype == array.dtype

    @pytest.mark.parametrize(
        ("metakey", "expected"),
        [
            ("primary_attributes", {}),
            ("custom_attributes", {}),
        ],
    )
    def test_array_adapter_reads_metadata_from_array(
        self,
        root_path,
        array: Array,
        factory: AdaptersFactory,
        metakey: Any,
        expected: Any,
    ):
        """Tests if array adapter reads array metadata properly.

        :param root_path: temporary array_collection root path
        :param array: Pre created array
        :param factory: AdaptersFactory
        :param metakey: key in metadata
        :param expected: expected value of metakey
        """
        coll_path = root_path / factory.ctx.config.collections_directory / array.collection
        paths = get_paths(array, coll_path)
        array_adapter = factory.get_array_adapter(coll_path, HDF5StorageAdapter)
        filename = paths.main / (array.id + factory.ctx.storage_adapter.file_ext)
        array_adapter.create(array)
        assert os.path.exists(filename)
        meta = array.read_meta()
        assert isinstance(meta, dict)
        assert meta[metakey] == expected  # type: ignore[literal-required]

    def test_array_adapter_deletes_array(self, root_path, inserted_array: Array, factory):
        """Tests if array adapter deletes array properly.

        :param root_path: temporary array_collection root path
        :param inserted_array: Pre created array
        """
        coll_path = root_path / factory.ctx.config.collections_directory / inserted_array.collection
        paths = get_paths(inserted_array, coll_path)
        array_adapter = factory.get_array_adapter(coll_path, HDF5StorageAdapter)
        filename = paths.main / (inserted_array.id + factory.ctx.storage_adapter.file_ext)
        mainfile = paths.main / filename
        array_adapter.delete(inserted_array)
        assert not os.path.exists(paths.symlink / filename)
        assert not os.path.exists(mainfile)
        assert not paths.main.exists()

    def test_array_adapter_deletes_not_existing_array(
        self,
        root_path,
        inserted_array: Array,
        factory,
    ):
        """Tests if array adapter deletes array properly even if files not found.

        :param root_path: temporary array_collection root path
        :param inserted_array: Pre created array
        """
        coll_path = root_path / factory.ctx.config.collections_directory / inserted_array.collection
        paths = get_paths(inserted_array, coll_path)
        array_adapter = factory.get_array_adapter(coll_path, HDF5StorageAdapter)
        filename = inserted_array.id + factory.ctx.storage_adapter.file_ext
        mainfile = paths.main / filename
        assert mainfile.exists()
        symfile = paths.symlink / filename
        assert symfile.exists()
        for f in (symfile, mainfile):
            os.remove(f)
        array_adapter.delete(inserted_array)
        assert not os.path.exists(filename)

    def test_array_adapter_clear(
        self,
        root_path,
        inserted_array: Array,
        factory,
    ):
        """Tests clearing data from array.

        :param root_path: temporary array_collection root path
        :param inserted_array: Pre created array.
        """
        coll_path = root_path / factory.ctx.config.collections_directory / inserted_array.collection
        paths = get_paths(inserted_array, coll_path)
        array_adapter = factory.get_array_adapter(coll_path, HDF5StorageAdapter)
        filename = paths.main / (inserted_array.id + factory.ctx.storage_adapter.file_ext)
        assert filename.exists()
        array_adapter.clear(inserted_array, np.index_exp[:])
        with h5py.File(filename, "r+") as f:
            ds = f.get("data")
            assert ds is None

    @pytest.mark.parametrize(
        "clears",
        [
            pytest.param([np.index_exp[0:2]], id="one part once"),
            pytest.param([np.index_exp[0:2]] * 2, id="same part twice"),
            pytest.param([np.index_exp[0:2]] * 3, id="same part three times"),
            pytest.param([np.index_exp[0:3]] * 2, id="larger part twice"),
            pytest.param([np.index_exp[:, 0:3]] * 2, id="same columns twice"),
            pytest.param([np.index_exp[0, 0]] * 21, id="one cell more times than the Array has cells"),
            pytest.param([np.index_exp[0:2], np.index_exp[1:3], np.index_exp[0:3]], id="overlapping parts"),
            pytest.param([np.index_exp[0:2], np.index_exp[:, 0:3], np.index_exp[0:2, 0:3]], id="crossing parts"),
        ],
    )
    def test_array_adapter_clear_keeps_data_outside_cleared_parts(self, filled_array: Array, clears: list):
        """Tests that clearing parts of an Array never touches the cells outside them.

        :param filled_array: Array with every cell written
        :param clears: bounds to clear one after another
        """
        expected = filled_array[:].read()
        for bounds in clears:
            filled_array[bounds].clear()
            expected[bounds] = filled_array.fill_value

        assert np.array_equal(filled_array[:].read(), expected, equal_nan=True)
        with h5py.File(array_file(filled_array)) as f:
            assert np.array_equal(f["data"][:], expected, equal_nan=True)
            assert f["empty_cells"][()] == count_fill_values(expected, filled_array.fill_value)

    @pytest.mark.parametrize(
        "clears",
        [
            pytest.param([np.index_exp[:]], id="whole Array"),
            pytest.param([np.index_exp[0:2], np.index_exp[2:4]], id="two halves"),
            pytest.param([np.index_exp[0:2], np.index_exp[0:2], np.index_exp[2:4]], id="first half twice"),
            pytest.param([np.index_exp[0:3], np.index_exp[1:4]], id="overlapping parts"),
            pytest.param([np.index_exp[:, 0:2], np.index_exp[:, 2:5]], id="columns"),
        ],
    )
    def test_array_adapter_clear_of_every_cell_removes_data(self, filled_array: Array, clears: list):
        """Tests that data is removed from the file once every cell of an Array is cleared.

        :param filled_array: Array with every cell written
        :param clears: bounds to clear one after another, covering the whole Array
        """
        for bounds in clears:
            filled_array[bounds].clear()

        result = filled_array[:].read()
        assert count_fill_values(result, filled_array.fill_value) == result.size
        with h5py.File(array_file(filled_array)) as f:
            assert f.get("data") is None
            assert f["empty_cells"][()] == result.size

    @pytest.mark.parametrize(
        "stored_empty_cells",
        [
            pytest.param(10, id="half of the Array"),
            pytest.param(19, id="one cell less than the Array"),
            pytest.param(20, id="the whole Array"),
            pytest.param(30, id="more than the Array"),
        ],
    )
    def test_array_adapter_clear_keeps_data_with_overstated_empty_cells(
        self, filled_array: Array, stored_empty_cells: int
    ):
        """Tests that a part clear keeps the other cells when the file overstates its empty cells.

        :param filled_array: Array with every cell written
        :param stored_empty_cells: number of empty cells stored in the file, while no cell is really empty
        """
        with h5py.File(array_file(filled_array), "r+") as f:
            f["empty_cells"][()] = stored_empty_cells
        expected = filled_array[:].read()
        bounds = np.index_exp[0:2]

        filled_array[bounds].clear()
        expected[bounds] = filled_array.fill_value

        assert np.array_equal(filled_array[:].read(), expected, equal_nan=True)
        with h5py.File(array_file(filled_array)) as f:
            assert np.array_equal(f["data"][:], expected, equal_nan=True)
            assert f["empty_cells"][()] < expected.size

    @pytest.mark.parametrize(
        "operations",
        [
            pytest.param([(np.index_exp[0:2], 7)], id="write numbers over written part"),
            pytest.param([(np.index_exp[0:2], FILL)], id="write fill values into part"),
            pytest.param([(np.index_exp[0:2], FILL)] * 2, id="write fill values into same part twice"),
            pytest.param([(np.index_exp[0, 0], FILL)] * 21, id="write fill value into one cell many times"),
            pytest.param(
                [(np.index_exp[0:2], FILL), (np.index_exp[0:2], CLEAR)], id="write fill values, clear same part"
            ),
            pytest.param(
                [(np.index_exp[0:2], FILL), (np.index_exp[1:3], CLEAR)], id="write fill values, clear overlap"
            ),
            pytest.param(
                [(np.index_exp[0:2], CLEAR), (np.index_exp[0:2], FILL)], id="clear part, write fill values into it"
            ),
            pytest.param(
                [(np.index_exp[0:2], CLEAR), (np.index_exp[1:3], FILL)], id="clear part, write fill values overlap"
            ),
            pytest.param(
                [(np.index_exp[0:2], CLEAR), (np.index_exp[0:2], 7), (np.index_exp[0:2], CLEAR)],
                id="clear part, write it back, clear it",
            ),
            pytest.param(
                [(np.index_exp[0:2], CLEAR), (np.index_exp[2:4], 7), (np.index_exp[0:2], CLEAR)],
                id="clear part, write other part, clear first part",
            ),
            pytest.param(
                [(np.index_exp[0:2], CLEAR), (np.index_exp[0, 0], 7), (np.index_exp[0:2], CLEAR)],
                id="clear part, write one cell of it, clear part",
            ),
            pytest.param(
                [(np.index_exp[0:2], CLEAR), (np.index_exp[0, 0], 7), (np.index_exp[0, 0], 8)],
                id="clear part, write one cell of it twice",
            ),
            pytest.param(
                [(np.index_exp[0:1], CLEAR), (np.index_exp[0:2], 7), (np.index_exp[2:4], CLEAR)],
                id="clear part, write over it and further, clear the rest",
            ),
            pytest.param(
                [(np.index_exp[0:3], CLEAR), (np.index_exp[:, 0:2], 7), (np.index_exp[1:4], CLEAR)],
                id="clear rows, write columns, clear rows",
            ),
            pytest.param(
                [(np.index_exp[0:3], CLEAR), (np.index_exp[1:4], FILL), (np.index_exp[3, 4], 7)],
                id="empty the Array by clear and fill values, write one cell",
            ),
            pytest.param([(np.index_exp[:], CLEAR), (np.index_exp[0:2], 7)], id="clear all, write part"),
            pytest.param(
                [(np.index_exp[:], CLEAR), (np.index_exp[0:2], 7), (np.index_exp[1:3], CLEAR)],
                id="clear all, write part, clear overlap",
            ),
            pytest.param([(np.index_exp[:], CLEAR), (np.index_exp[0:2], FILL)], id="clear all, write fill values"),
            pytest.param([(np.index_exp[:], CLEAR), (np.index_exp[0:2], CLEAR)], id="clear all, clear part"),
            pytest.param(
                [(np.index_exp[0:2], CLEAR), (np.index_exp[2:4], FILL)], id="clear half, write fill values into rest"
            ),
            pytest.param(
                [(np.index_exp[0:2], FILL), (np.index_exp[2:4], FILL)], id="write fill values into both halves"
            ),
            pytest.param([(np.index_exp[:], FILL)], id="write fill values into all"),
            pytest.param(
                [(np.index_exp[:], FILL), (np.index_exp[:], 7)], id="write fill values into all, write numbers"
            ),
        ],
    )
    def test_array_adapter_counts_empty_cells_exactly(self, filled_array: Array, operations: list):
        """Tests that any sequence of clears and updates keeps data and the empty cells counter exact.

        :param filled_array: Array with every cell written
        :param operations: pairs of bounds and action to apply one after another
        """
        expected = apply_operations(filled_array, operations)
        empty_cells = count_fill_values(expected, filled_array.fill_value)

        assert np.array_equal(filled_array[:].read(), expected, equal_nan=True)
        with h5py.File(array_file(filled_array)) as f:
            assert f["empty_cells"][()] == empty_cells
            if empty_cells == expected.size:
                assert f.get("data") is None
            else:
                assert np.array_equal(f["data"][:], expected, equal_nan=True)

    @pytest.mark.parametrize(
        "stored_empty_cells",
        [
            pytest.param(10, id="half of the Array"),
            pytest.param(19, id="one cell less than the Array"),
            pytest.param(20, id="the whole Array"),
            pytest.param(30, id="more than the Array"),
        ],
    )
    def test_array_adapter_update_keeps_data_with_overstated_empty_cells(
        self, filled_array: Array, stored_empty_cells: int
    ):
        """Tests that writing fill values into a part keeps the other cells when the file overstates its empty cells.

        :param filled_array: Array with every cell written
        :param stored_empty_cells: number of empty cells stored in the file, while no cell is really empty
        """
        with h5py.File(array_file(filled_array), "r+") as f:
            f["empty_cells"][()] = stored_empty_cells

        expected = apply_operations(filled_array, [(np.index_exp[0:2], FILL)])

        assert np.array_equal(filled_array[:].read(), expected, equal_nan=True)
        with h5py.File(array_file(filled_array)) as f:
            assert np.array_equal(f["data"][:], expected, equal_nan=True)
            assert f["empty_cells"][()] < expected.size

    @pytest.mark.parametrize("memory_limit", [1, 1024, 104857600, 1024**4])
    def test_array_adapter_gives_memory_limit_to_storage_adapter(
        self, array_collection: Collection, ctx: CTX, mocker: MockerFixture, memory_limit: int
    ):
        """Tests that array adapter passes the Deker memory limit to its hdf5 storage adapter.

        :param array_collection: Collection object
        :param ctx: client context
        :param mocker: pytest mocker
        :param memory_limit: Deker memory limit, bytes
        """
        mocker.patch.object(ctx.config, "memory_limit", memory_limit)

        adapter = LocalArrayAdapter(
            collection_path=array_collection.path,
            ctx=ctx,
            storage_adapter=HDF5StorageAdapter,
            executor=ThreadPoolExecutor(max_workers=1),
        )

        assert adapter.storage_adapter.memory_limit == memory_limit

    def test_array_adapter_gives_no_memory_limit_to_other_storage_adapter(
        self, array_collection: Collection, ctx: CTX, mocker: MockerFixture
    ):
        """Tests that array adapter sets the Deker memory limit to hdf5 storage adapter only.

        :param array_collection: Collection object
        :param ctx: client context
        :param mocker: pytest mocker
        """
        other_storage_adapter = mocker.Mock(file_ext=".other")

        adapter = LocalArrayAdapter(
            collection_path=array_collection.path,
            ctx=ctx,
            storage_adapter=mocker.Mock(return_value=other_storage_adapter, file_ext=".other"),
            executor=ThreadPoolExecutor(max_workers=1),
        )

        assert adapter.storage_adapter is other_storage_adapter
        assert "memory_limit" not in vars(other_storage_adapter)

    def test_array_adapter_get_paths(
        self,
        array_with_attributes: Array,
    ):
        """Tests getting array path from attributes.

        :param array_with_attributes: Array which contains some primary attributes
        """
        main_tree, rest = array_with_attributes.id.split("-", 1)
        main_tree = os.path.sep.join(s for s in main_tree)
        main_path = (
            array_with_attributes._adapter.collection_path / array_with_attributes._adapter.data_dir / main_tree / rest
        )

        sym_path = (
            array_with_attributes._adapter.collection_path
            / array_with_attributes._adapter.symlinks_dir
            / str(array_with_attributes.primary_attributes.get("primary_attribute"))
        )

        adapter_paths = get_paths(array_with_attributes, array_with_attributes._adapter.collection_path)

        assert adapter_paths.main == main_path
        assert adapter_paths.symlink == sym_path

    def test_array_adapter_update_custom_attributes(self, array_with_attributes: Array):
        new_custom_attributes = {
            "custom_attribute": 0.6,
            "time_attr_name": datetime.now(timezone.utc),
        }
        adapter = array_with_attributes._adapter
        adapter.create(array_with_attributes)
        adapter.update_meta_custom_attributes(array_with_attributes, new_custom_attributes)
        assert array_with_attributes.custom_attributes == new_custom_attributes
        meta = array_with_attributes.read_meta()
        ar = Array._create_from_meta(
            array_with_attributes._Array__collection,  # type: ignore[attr-defined]
            meta,  # type: ignore[arg-type]
            array_with_attributes._adapter,
        )
        assert ar.custom_attributes == new_custom_attributes

    def test_array_adapter_iter(self, array_collection: Collection):
        arrays = [array_collection.create() for _ in range(10)]
        metas = [json.loads(array._create_meta()) for array in arrays]
        adapter: LocalArrayAdapter = arrays[0]._adapter
        inner_metas = [meta for meta in adapter]
        assert len(inner_metas) == len(metas)
        assert all(inner_meta in metas for inner_meta in inner_metas)

    def test_array_clear_with_fill_value(self, client: Client):
        schema = ArraySchema(dtype=int, dimensions=[DimensionSchema(name="x", size=2)])
        coll = client.create_collection("test", schema=schema)
        array = coll.create()
        try:
            data = np.asarray([np.iinfo(schema.dtype).min] * 2).reshape(2)  # type: ignore[arg-type,type-var]
            array[:].update(data)
            array[:].clear()
            result = array[:].read()
            assert result.dtype == data.dtype
            assert np.array_equal(result, data)
        finally:
            coll.delete()

    def test_array_raises_varray_error(self, varray_collection: Collection):
        _id = str(uuid4())
        with pytest.raises(DekerArrayError) as e:
            varray_collection.arrays.create({"vid": _id, "v_position": (0, 0, 0)})

        assert f"VArray with id={_id} doesn't exist" == str(e.value)


if __name__ == "__main__":
    pytest.main()
