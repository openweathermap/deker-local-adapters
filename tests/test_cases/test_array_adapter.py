import errno
import json
import os
import threading
import time

from collections import Counter
from collections.abc import Callable, Iterator
from datetime import datetime, timezone
from enum import Enum
from functools import partial
from multiprocessing import get_context
from pathlib import Path
from typing import Any
from uuid import uuid4

import h5py
import numpy as np
import pytest

from cantok import DefaultToken, SimpleToken
from deker.arrays import Array, VArray
from deker.client import Client
from deker.collection import Collection
from deker.errors import (
    DekerArrayAlreadyExistsError,
    DekerArrayError,
    DekerArrayTypeError,
    DekerCollectionNotExistsError,
    DekerInstanceNotExistsError,
    DekerLockError,
    DekerValidationError,
)
from deker.flock import Flock
from deker.schemas import ArraySchema, AttributeSchema, DimensionSchema, VArraySchema
from deker.tools import get_paths
from deker.types import IntegrityCheck
from deker_tools.cancel import TokenCancelledError, cancellation_scope, read_token, write_token
from deker_tools.typings import Sentinel
from pytest_mock import MockerFixture

from tests.conftest import Missing, check_entry, check_not_found, entry_cases
from tests.parameters.index_exp_params import valid_index_exp_params
from tests.parameters.uri import embedded_uri
from tests.test_cases.test_mixin import (
    AFTER_CHECK,
    BEFORE_CHECK,
    BEFORE_FIRST_DIRECTORY,
    BEFORE_MAIN_FILE,
    BEFORE_SYMLINK,
    BEFORE_SYMLINK_DIRECTORIES,
    BETWEEN_DIRECTORY_LEVELS,
    WHILE_MAIN_FILE_IS_WRITTEN,
    At,
    Trash,
    created_paths,
    files,
    watch_creator,
)

import deker_local_adapters.array_adapter
import deker_local_adapters.mixin

from deker_local_adapters import AdaptersFactory, LocalArrayAdapter
from deker_local_adapters.storage_adapters.hdf5.hdf5_storage_adapter import HDF5StorageAdapter


def trash_of(adapter: LocalArrayAdapter) -> Path:
    """Find the trash of the storage of an adapter.

    :param adapter: the adapter
    :returns: the trash
    """
    return Path(adapter.uri.path) / adapter.ctx.config.trash_directory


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
        assert array_adapter.create(array, timeout=Sentinel, token=DefaultToken()) is array
        assert file_path.exists()
        array[:].update(data)
        assert symlink.exists()

        with h5py.File(file_path) as f:
            assert np.allclose(f["data"][:], np.asarray(data), equal_nan=True)

    def test_array_adapter_doesnt_create_with_same_primary_attrs(
        self, array_with_attributes: Array, array_collection_with_attributes: Collection
    ):
        array_adapter = array_with_attributes._adapter
        array_adapter.create(array_with_attributes, timeout=Sentinel, token=DefaultToken())
        new_array = Array(
            collection=array_collection_with_attributes,
            adapter=array_adapter,
            primary_attributes=array_with_attributes.primary_attributes,
            custom_attributes=array_with_attributes.custom_attributes,
        )
        with pytest.raises(DekerValidationError):
            assert array_adapter.create(new_array, timeout=Sentinel, token=DefaultToken())

    def test_array_adapter_fails_to_create_file_exists(self, root_path, array: Array, factory):
        """Tests if array adapter creates array properly.

        :param root_path: temporary array_collection root path
        :param array: Pre created array
        """
        coll_path = root_path / factory.ctx.config.collections_directory / array.collection
        paths = get_paths(array, coll_path)
        paths.create(coll_path)
        filename = str(array.id) + factory.ctx.storage_adapter.file_ext
        file_path = paths.main / filename
        file_path.write_text("foreign")
        array_adapter = factory.get_array_adapter(coll_path, HDF5StorageAdapter)
        with pytest.raises(DekerArrayAlreadyExistsError) as e:
            array_adapter.create(array, timeout=Sentinel, token=DefaultToken())
        assert isinstance(e.value, DekerArrayError)
        assert isinstance(e.value, DekerValidationError)
        assert str(e.value) == f"Array with id {array.id} already exists in collection {array.collection}"
        assert str(root_path) not in str(e.value)
        assert file_path.read_text() == "foreign"  # refused in one step, never opened for writing
        assert not (paths.symlink / filename).exists()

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

        with pytest.raises(raised):
            array_adapter.create(array, timeout=Sentinel, token=DefaultToken())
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
        array_adapter.create(array, timeout=Sentinel, token=DefaultToken())
        array[:].update(data)
        assert os.path.exists(filename)
        update_data = np.zeros(shape=(10, 10, 10))
        array_adapter.update(array, np.index_exp[:], update_data, timeout=Sentinel, token=DefaultToken())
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
        array_adapter.create(array, timeout=Sentinel, token=DefaultToken())
        assert os.path.exists(filename)
        with pytest.raises(DekerArrayError, match="shall not be None"):
            array_adapter.update(array, np.index_exp[:], None, timeout=Sentinel, token=DefaultToken())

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
        array_adapter.create(array, timeout=Sentinel, token=DefaultToken())
        assert os.path.exists(filename)
        array[:].update(data)
        result = array_adapter.read_data(array, np.index_exp[:], timeout=Sentinel, token=DefaultToken())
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
        array_adapter.create(array, timeout=Sentinel, token=DefaultToken())
        assert os.path.exists(filename)
        result = array_adapter.read_data(array, np.index_exp[:], timeout=Sentinel, token=DefaultToken())
        assert (np.isnan(result)).all()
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
        array_adapter.create(array, timeout=Sentinel, token=DefaultToken())
        assert os.path.exists(filename)
        meta = array.read_meta()
        assert isinstance(meta, dict)
        assert meta[metakey] == expected

    def test_array_adapter_deletes_array(self, root_path, inserted_array: Array, factory, mocker: MockerFixture):
        """Tests if array adapter deletes array properly.

        :param root_path: temporary array_collection root path
        :param inserted_array: Pre created array
        """
        coll_path = root_path / factory.ctx.config.collections_directory / inserted_array.collection
        paths = get_paths(inserted_array, coll_path)
        array_adapter = factory.get_array_adapter(coll_path, HDF5StorageAdapter)
        filename = inserted_array.id + factory.ctx.storage_adapter.file_ext
        mainfile = paths.main / filename
        trash = trash_of(array_adapter)
        assert list(trash.iterdir()) == []
        empty_trash = mocker.spy(array_adapter, "empty_trash")
        array_adapter.delete(inserted_array, background=False, _empty_trash=False, token=DefaultToken())
        empty_trash.assert_not_called()
        assert not os.path.lexists(paths.symlink / filename)
        assert not os.path.exists(mainfile)
        assert not paths.main.exists()
        moved = sorted(trash.iterdir(), key=os.path.islink)
        assert len(moved) == 2
        assert h5py.is_hdf5(moved[0])  # the symlink, then the main file; the symlink still names the main file
        assert moved[1].readlink() == mainfile
        array_adapter.empty_trash(background=False)
        assert list(trash.iterdir()) == []

    def test_array_adapter_delete_moves_the_symlink_then_the_main_file(
        self, inserted_array: Array, mocker: MockerFixture
    ):
        adapter = inserted_array._adapter
        main = adapter._get_main_path_to_file(inserted_array)
        symlink = get_paths(inserted_array, adapter.collection_path).symlink / main.name
        move = mocker.spy(deker_local_adapters.mixin, "move_to_trash")
        adapter.delete(inserted_array, background=False, _empty_trash=True, token=DefaultToken())
        assert [call.args[0] for call in move.call_args_list] == [symlink, main]
        assert list(trash_of(adapter).iterdir()) == []

    @pytest.mark.parametrize("background", [False, True])
    def test_array_adapter_delete_empties_the_trash_when_asked(
        self, inserted_array: Array, mocker: MockerFixture, background: bool
    ):
        adapter = inserted_array._adapter
        empty_trash = mocker.patch("deker_local_adapters.mixin.empty_trash_directory")
        adapter.delete(inserted_array, background=background, _empty_trash=True, token=DefaultToken())
        empty_trash.assert_called_once_with(trash_of(adapter), background=background, logger=adapter.logger)
        mocker.stopall()
        adapter.empty_trash(background=False)
        assert list(trash_of(adapter).iterdir()) == []

    @pytest.mark.timeout(60)
    @pytest.mark.parametrize("shared", [True, False], ids=["reader", "writer"])
    def test_array_adapter_delete_passes_a_held_file(self, inserted_array: Array, shared: bool):
        """The deletion takes no lock and waits for nobody: the holder of the file keeps its descriptor."""
        adapter = inserted_array._adapter
        main = adapter._get_main_path_to_file(inserted_array)
        symlink = get_paths(inserted_array, adapter.collection_path).symlink / main.name
        with Flock(main, shared=shared):
            start = time.monotonic()
            assert adapter.delete(inserted_array, background=False, _empty_trash=True, token=DefaultToken()) is None
            assert time.monotonic() - start < 0.5
            assert not main.exists()
            assert not os.path.lexists(symlink)
        assert adapter.is_deleted(inserted_array)
        assert list(trash_of(adapter).iterdir()) == []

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
        array_adapter.delete(inserted_array, background=False, _empty_trash=True, token=DefaultToken())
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
        array_adapter.clear(
            inserted_array, np.index_exp[:], timeout=Sentinel, background=False, _empty_trash=True, token=DefaultToken()
        )
        with h5py.File(filename, "r+") as f:
            ds = f.get("data")
            assert ds is None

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
        adapter.create(array_with_attributes, timeout=Sentinel, token=DefaultToken())
        adapter.update_meta_custom_attributes(
            array_with_attributes, new_custom_attributes, timeout=Sentinel, token=DefaultToken()
        )
        assert array_with_attributes.custom_attributes == new_custom_attributes
        meta = array_with_attributes.read_meta()
        ar = Array._create_from_meta(
            array_with_attributes._Array__collection,
            meta,
            array_with_attributes._adapter,
        )
        assert ar.custom_attributes == new_custom_attributes

    def test_array_adapter_iter(self, array_collection: Collection):
        arrays = [array_collection.create() for _ in range(10)]
        metas = [json.loads(array._create_meta()) for array in arrays]
        adapter: LocalArrayAdapter = arrays[0]._adapter
        inner_metas = [*adapter]
        assert len(inner_metas) == len(metas)
        assert all(inner_meta in metas for inner_meta in inner_metas)

    def test_array_clear_with_fill_value(self, client: Client):
        schema = ArraySchema(dtype=int, dimensions=[DimensionSchema(name="x", size=2)])
        coll = client.create_collection("test", schema=schema)
        array = coll.create()
        try:
            data = np.asarray([np.iinfo(schema.dtype).min] * 2).reshape(2)
            array[:].update(data)
            array[:].clear()
            result = array[:].read()
            assert result.dtype == data.dtype
            assert np.array_equal(result, data)
        finally:
            coll.delete()

    def test_array_raises_varray_error(self, varray_collection: Collection):
        _id = str(uuid4())
        with pytest.raises(DekerInstanceNotExistsError) as e:
            varray_collection.arrays.create({"vid": _id, "v_position": (0, 0, 0)})

        assert f"VArray with id={_id} doesn't exist" == str(e.value)


class TestArrayAdapterEdges:
    @pytest.fixture
    def varray_arrays_adapter(self, varray_collection: Collection, ctx) -> LocalArrayAdapter:
        """Adapter of the Arrays (Arrays) that belong to the VArray collection."""
        from concurrent.futures import ThreadPoolExecutor

        return LocalArrayAdapter(
            collection_path=varray_collection.path,
            collection_options=varray_collection.options,
            ctx=ctx,
            storage_adapter=HDF5StorageAdapter,
            executor=ThreadPoolExecutor(max_workers=1),
        )

    def test_symlink_filename_of_an_existing_array(
        self, varray_arrays_adapter: LocalArrayAdapter, inserted_varray: VArray, varray_collection: Collection
    ):
        symlink = next(iter(varray_arrays_adapter._adapter_iter(inserted_varray.id)))
        position = tuple(int(i) for i in symlink.parent.name.split("-"))
        filename = varray_arrays_adapter._get_symlink_filename(
            inserted_varray.id, position, varray_collection.array_schema.primary_attributes
        )
        assert filename == symlink

    def test_symlink_filename_of_an_empty_array_directory(
        self, varray_arrays_adapter: LocalArrayAdapter, inserted_varray: VArray, varray_collection: Collection
    ):
        symlink = next(iter(varray_arrays_adapter._adapter_iter(inserted_varray.id)))
        position = tuple(int(i) for i in symlink.parent.name.split("-"))
        symlink.unlink()
        assert (
            varray_arrays_adapter._get_symlink_filename(
                inserted_varray.id, position, varray_collection.array_schema.primary_attributes
            )
            is None
        )

    def test_symlink_filename_of_a_missing_array(
        self, varray_arrays_adapter: LocalArrayAdapter, inserted_varray: VArray, varray_collection: Collection
    ):
        position = (99,) * len(inserted_varray.vgrid)
        assert (
            varray_arrays_adapter._get_symlink_filename(
                inserted_varray.id, position, varray_collection.array_schema.primary_attributes
            )
            is None
        )

    def test_adapter_iter_skips_foreign_files(
        self, varray_arrays_adapter: LocalArrayAdapter, inserted_varray: VArray, varray_collection: Collection
    ):
        root = varray_collection.path / varray_arrays_adapter.symlinks_dir / inserted_varray.id
        (root / "stray.lock").write_text("x")
        symlinks = list(varray_arrays_adapter._adapter_iter(inserted_varray.id))
        assert symlinks
        assert all(s.name.endswith(varray_arrays_adapter.file_ext) for s in symlinks)


if __name__ == "__main__":
    pytest.main()


class TestArrayAdapterBounds:
    """The bounds of every index expression DEKER accepts go through the adapter and its locks unchanged."""

    @staticmethod
    def adapter_of(root_path: Path, factory: AdaptersFactory, array: Array) -> LocalArrayAdapter:
        coll_path = root_path / factory.ctx.config.collections_directory / array.collection
        return factory.get_array_adapter(coll_path, HDF5StorageAdapter)

    @pytest.mark.parametrize("index_exp", valid_index_exp_params)
    def test_read_data_returns_the_cells_of_the_bounds(
        self, root_path: Path, factory: AdaptersFactory, inserted_array: Array, array_data: np.ndarray, index_exp
    ):
        read = self.adapter_of(root_path, factory, inserted_array).read_data(
            inserted_array, index_exp, timeout=Sentinel, token=DefaultToken()
        )
        assert np.ndim(read) == np.ndim(array_data[index_exp])
        assert np.array_equal(np.asarray(read), array_data[index_exp])

    @pytest.mark.parametrize("index_exp", valid_index_exp_params)
    def test_update_writes_the_cells_of_the_bounds_only(
        self, root_path: Path, factory: AdaptersFactory, inserted_array: Array, array_data: np.ndarray, index_exp
    ):
        adapter = self.adapter_of(root_path, factory, inserted_array)
        expected = array_data.copy()
        expected[index_exp] = -9999
        adapter.update(
            inserted_array,
            index_exp,
            np.full(np.shape(array_data[index_exp]), -9999.0),
            timeout=Sentinel,
            token=DefaultToken(),
        )
        assert np.array_equal(
            np.asarray(adapter.read_data(inserted_array, np.index_exp[:], timeout=Sentinel, token=DefaultToken())),
            expected,
        )

    @pytest.mark.parametrize("index_exp", valid_index_exp_params)
    def test_clear_empties_the_cells_of_the_bounds_only(
        self, root_path: Path, factory: AdaptersFactory, inserted_array: Array, array_data: np.ndarray, index_exp
    ):
        adapter = self.adapter_of(root_path, factory, inserted_array)
        expected = array_data.copy()
        expected[index_exp] = np.nan
        adapter.clear(
            inserted_array, index_exp, timeout=Sentinel, background=False, _empty_trash=True, token=DefaultToken()
        )
        assert np.array_equal(
            np.asarray(adapter.read_data(inserted_array, np.index_exp[:], timeout=Sentinel, token=DefaultToken())),
            expected,
            equal_nan=True,
        )


class CancelScopeAndCall:
    """Stand for a method of the storage adapter: cancel the scope, then do the real work.

    :param scope: token of the cancellation scope
    :param method: the real method
    """

    def __init__(self, scope: SimpleToken, method):
        self.scope = scope
        self.method = method

    def __call__(self, *args, **kwargs):
        self.scope.cancel()
        return self.method(*args, **kwargs)


def write_update(adapter, array, **kwargs):
    adapter.update(array, np.index_exp[0, 0, 0], 7.0, **kwargs)


def write_clear(adapter, array, **kwargs):
    adapter.clear(array, np.index_exp[0, 0, 0], background=False, _empty_trash=True, **kwargs)


def write_attributes(adapter, array, **kwargs):
    adapter.update_meta_custom_attributes(array, {}, **kwargs)


def write_delete(adapter, array, *, timeout, token):
    """Delete the array: the deletion takes no timeout, it waits for nobody."""
    adapter.delete(array, background=False, _empty_trash=True, token=token)


WRITES = {
    "update": write_update,
    "clear": write_clear,
    "update_meta_custom_attributes": write_attributes,
    "delete": write_delete,
}
LOCKING_WRITES = [operation for operation in WRITES if operation != "delete"]


class TestArrayAdapterCancellation:
    """The array adapter stops a cancelled operation before its file is started, never after."""

    @pytest.fixture
    def main_file(self, inserted_array: Array) -> Path:
        return inserted_array._adapter._get_main_path_to_file(inserted_array)

    @pytest.mark.parametrize("operation", list(WRITES))
    def test_cancelled_token_changes_nothing(self, inserted_array: Array, main_file: Path, operation):
        before = (main_file.stat().st_mtime_ns, main_file.read_bytes())
        token = SimpleToken()
        token.cancel()
        with pytest.raises(TokenCancelledError):
            WRITES[operation](inserted_array._adapter, inserted_array, timeout=Sentinel, token=token)
        assert (main_file.stat().st_mtime_ns, main_file.read_bytes()) == before
        holder = Flock(main_file)
        holder.acquire()  # nothing holds the file
        holder.release()

    @pytest.mark.timeout(10)
    @pytest.mark.parametrize("operation", LOCKING_WRITES)
    def test_cancelled_while_waiting_for_the_lock_changes_nothing(
        self, inserted_array: Array, main_file: Path, operation
    ):
        before = main_file.read_bytes()
        scope = SimpleToken()
        with cancellation_scope(scope):
            token = write_token()
        canceller = threading.Timer(0.3, scope.cancel)
        with Flock(main_file, shared=True):
            canceller.start()
            with pytest.raises(TokenCancelledError):
                WRITES[operation](inserted_array._adapter, inserted_array, timeout=30, token=token)
        canceller.join()
        assert main_file.read_bytes() == before

    @pytest.mark.timeout(10)
    @pytest.mark.parametrize("operation", LOCKING_WRITES)
    def test_timeout_of_the_call_limits_the_wait(self, inserted_array: Array, main_file: Path, operation):
        start = time.monotonic()
        with Flock(main_file, shared=True), pytest.raises(DekerLockError):
            WRITES[operation](inserted_array._adapter, inserted_array, timeout=1, token=DefaultToken())
        assert time.monotonic() - start < 2.5
        assert main_file.exists()

    @pytest.mark.parametrize(
        ("operation", "storage_method"),
        [
            ("update", "update_data"),
            ("clear", "clear_data"),
            ("update_meta_custom_attributes", "update_meta_custom_attributes"),
        ],
    )
    def test_cancelled_after_the_file_is_started_goes_to_its_end(
        self, inserted_array: Array, mocker: MockerFixture, operation, storage_method
    ):
        adapter = inserted_array._adapter
        scope = SimpleToken()
        with cancellation_scope(scope):
            token = write_token()
        real = getattr(adapter.storage_adapter, storage_method)
        mocker.patch.object(adapter.storage_adapter, storage_method, side_effect=CancelScopeAndCall(scope, real))
        WRITES[operation](adapter, inserted_array, timeout=Sentinel, token=token)
        assert scope.cancelled
        if operation == "update":
            assert inserted_array[0, 0, 0].read() == 7.0
        if operation == "clear":
            assert np.isnan(inserted_array[0, 0, 0].read())

    def test_delete_cancelled_after_the_first_move_moves_everything(self, inserted_array: Array, mocker: MockerFixture):
        adapter = inserted_array._adapter
        main = adapter._get_main_path_to_file(inserted_array)
        symlink = get_paths(inserted_array, adapter.collection_path).symlink / main.name
        scope = SimpleToken()
        with cancellation_scope(scope):
            token = write_token()
        real = deker_local_adapters.mixin.move_to_trash
        mocker.patch.object(deker_local_adapters.mixin, "move_to_trash", side_effect=CancelScopeAndCall(scope, real))
        adapter.delete(inserted_array, background=False, _empty_trash=True, token=token)
        assert scope.cancelled
        assert not main.exists()
        assert not os.path.lexists(symlink)
        assert list(trash_of(adapter).iterdir()) == []

    def test_read_cancelled_while_the_file_is_read_returns_no_data(self, inserted_array: Array, mocker: MockerFixture):
        adapter = inserted_array._adapter
        scope = SimpleToken()
        with cancellation_scope(scope):
            token = read_token(60)
        real = adapter.storage_adapter.read_data
        read = mocker.patch.object(adapter.storage_adapter, "read_data", side_effect=CancelScopeAndCall(scope, real))
        with pytest.raises(TokenCancelledError):
            adapter.read_data(inserted_array, np.index_exp[0, 0, 0], timeout=Sentinel, token=token)
        read.assert_called_once()

    def test_read_with_a_cancelled_token_does_not_open_the_file(self, inserted_array: Array, mocker: MockerFixture):
        adapter = inserted_array._adapter
        read = mocker.spy(adapter.storage_adapter, "read_data")
        token = SimpleToken()
        token.cancel()
        with pytest.raises(TokenCancelledError):
            adapter.read_data(inserted_array, np.index_exp[0, 0, 0], timeout=Sentinel, token=token)
        read.assert_not_called()

    def test_create_with_a_cancelled_token_creates_no_file(self, array: Array):
        token = SimpleToken()
        token.cancel()
        with pytest.raises(TokenCancelledError):
            array._adapter.create(array, timeout=Sentinel, token=token)
        assert not array._adapter._get_main_path_to_file(array).exists()


class TestDeleteAllByVidCancellation:
    """The Arrays of a VArray are moved to the trash all or none when the deletion is cancelled."""

    @pytest.fixture
    def array_adapter(self, inserted_varray: VArray):
        return inserted_varray._VArray__array_adapter

    def arrays_left(self, inserted_varray: VArray, array_adapter) -> int:
        return len(list(array_adapter._adapter_iter(inserted_varray.id)))

    def test_cancelled_before_the_start_deletes_nothing(self, inserted_varray: VArray, array_adapter):
        before = self.arrays_left(inserted_varray, array_adapter)
        scope = SimpleToken()
        with cancellation_scope(scope):
            token = write_token()
        scope.cancel()
        with pytest.raises(TokenCancelledError):
            array_adapter.delete_all_by_vid(inserted_varray.id, inserted_varray._VArray__collection, token=token)
        assert self.arrays_left(inserted_varray, array_adapter) == before > 0
        assert list(trash_of(array_adapter).iterdir()) == []

    def test_cancelled_after_the_first_array_deletes_every_array(
        self, inserted_varray: VArray, array_adapter, mocker: MockerFixture
    ):
        scope = SimpleToken()
        with cancellation_scope(scope):
            token = write_token()
        mocker.patch.object(array_adapter, "_delete", side_effect=CancelScopeAndCall(scope, array_adapter._delete))
        array_adapter.delete_all_by_vid(inserted_varray.id, inserted_varray._VArray__collection, token=token)
        assert scope.cancelled
        assert self.arrays_left(inserted_varray, array_adapter) == 0
        array_adapter.empty_trash(background=False)

    @pytest.mark.timeout(60)
    def test_arrays_are_moved_by_their_symlinks_without_metadata_and_locks(
        self, inserted_varray: VArray, array_adapter, mocker: MockerFixture
    ):
        """Each Array: its symlink, then its main file (the target of the symlink); a writer holding one is no bar."""
        symlinks = list(array_adapter._adapter_iter(inserted_varray.id))
        assert len(symlinks) > 1
        expected = [path for symlink in symlinks for path in (symlink, symlink.readlink())]
        read_meta = mocker.spy(array_adapter, "read_meta")
        move = mocker.spy(deker_local_adapters.mixin, "move_to_trash")
        with Flock(symlinks[0].readlink()):
            array_adapter.delete_all_by_vid(
                inserted_varray.id, inserted_varray._VArray__collection, token=DefaultToken()
            )
        assert [call.args[0] for call in move.call_args_list] == expected
        read_meta.assert_not_called()
        assert self.arrays_left(inserted_varray, array_adapter) == 0
        assert not (array_adapter.collection_path / array_adapter.symlinks_dir / inserted_varray.id).exists()
        array_adapter.empty_trash(background=False)


def read_data(adapter, array, **kwargs):
    adapter.read_data(array, np.index_exp[0, 0, 0], **kwargs)


def read_meta(adapter, array, **kwargs):
    adapter.read_meta(array)


# every operation of the adapter that opens the file of the Array, with the method of the storage adapter it calls
FILE_OPERATIONS = {
    "read_data": (read_data, "read_data"),
    "read_meta": (read_meta, "read_meta"),
    "update": (write_update, "update_data"),
    "clear": (write_clear, "clear_data"),
    "update_meta_custom_attributes": (write_attributes, "update_meta_custom_attributes"),
}


class MoveAwayAndCall:
    """Stand for a method of the storage adapter: moves the file away while the lock is held, then does the real work.

    :param method: the real method
    :param target: where the file is moved to
    """

    def __init__(self, method, target: Path) -> None:
        self.method = method
        self.target = target
        self.calls = 0

    def __call__(self, path: Path, *args, **kwargs):
        self.calls += 1
        path.rename(self.target / path.name)
        return self.method(path, *args, **kwargs)


# what HDF5 raises when the file is renamed between its opening and its stat by name: no errno
STAT_INFO_ERROR = "Unable to synchronously open file (can't retrieve stat info for file)"


class FailToOpen:
    """Stand for ``h5py.File``: fails to open as HDF5 does when the file is renamed while it is opened.

    :param target: where the file is moved to first; ``None`` - the file stays
    """

    def __init__(self, target: Path | None) -> None:
        self.target = target
        self.calls = 0

    def __call__(self, path, *args, **kwargs):
        self.calls += 1
        if self.target is not None:
            Path(path).rename(self.target / Path(path).name)
        raise OSError(STAT_INFO_ERROR)


class TestArrayAdapterOfAFileGone:
    """A file gone between the lock and its opening is an Array that does not exist; a broken file stays its error."""

    @pytest.mark.parametrize("operation", list(FILE_OPERATIONS))
    def test_file_gone_while_it_is_opened(
        self, inserted_array: Array, tmp_path: Path, mocker: MockerFixture, operation
    ):
        """The deletion moves the file to the trash while HDF5 opens it: HDF5 raises a bare OSError."""
        adapter = inserted_array._adapter
        call, _ = FILE_OPERATIONS[operation]
        file = adapter._get_main_path_to_file(inserted_array)
        open_file = FailToOpen(tmp_path)
        mocker.patch.object(h5py, "File", side_effect=open_file)
        with pytest.raises(DekerInstanceNotExistsError) as error:
            call(adapter, inserted_array, timeout=Sentinel, token=DefaultToken())
        assert str(error.value) == f"{file} doesn't exist"
        assert open_file.calls == 1

    @pytest.mark.parametrize("operation", list(FILE_OPERATIONS))
    def test_failure_to_open_a_file_in_place_keeps_its_error(
        self, inserted_array: Array, mocker: MockerFixture, operation
    ):
        adapter = inserted_array._adapter
        call, _ = FILE_OPERATIONS[operation]
        mocker.patch.object(h5py, "File", side_effect=FailToOpen(None))
        with pytest.raises(OSError) as error:
            call(adapter, inserted_array, timeout=Sentinel, token=DefaultToken())
        assert type(error.value) is OSError
        assert str(error.value) == STAT_INFO_ERROR

    @pytest.mark.parametrize("operation", list(FILE_OPERATIONS))
    def test_file_gone_after_the_lock(self, inserted_array: Array, tmp_path: Path, mocker: MockerFixture, operation):
        adapter = inserted_array._adapter
        call, storage_method = FILE_OPERATIONS[operation]
        file = adapter._get_main_path_to_file(inserted_array)
        move = MoveAwayAndCall(getattr(adapter.storage_adapter, storage_method), tmp_path)
        mocker.patch.object(adapter.storage_adapter, storage_method, side_effect=move)
        with pytest.raises(DekerInstanceNotExistsError) as error:
            call(adapter, inserted_array, timeout=Sentinel, token=DefaultToken())
        assert str(error.value) == f"{file} doesn't exist"
        assert move.calls == 1
        holder = Flock(tmp_path / file.name)
        holder.acquire()  # the lock of the call is released
        holder.release()

    @pytest.mark.parametrize("operation", list(FILE_OPERATIONS))
    def test_broken_file_keeps_its_error(self, inserted_array: Array, operation):
        """A file that is there but is not an hdf5 file is not a missing Array (a guard)."""
        adapter = inserted_array._adapter
        call, _ = FILE_OPERATIONS[operation]
        file = adapter._get_main_path_to_file(inserted_array)
        file.write_bytes(b"not an hdf5 file")
        with pytest.raises(OSError) as error:
            call(adapter, inserted_array, timeout=Sentinel, token=DefaultToken())
        assert type(error.value) is OSError
        assert "file signature not found" in str(error.value)


# --- the creator of an Array of a VArray checks the VArray: its json file before, its symlink after -------------------

VARRAY_KINDS = {
    "no primary attributes": ({}, []),
    "an int primary attribute": ({"number": 3}, [AttributeSchema(name="number", dtype=int, primary=True)]),
    # the path of the symlink takes the iso form of a datetime, the json file keeps its serialized form
    "a datetime primary attribute": (
        {"time": datetime(2026, 11, 27, 20, 38, 1, 5, tzinfo=timezone.utc)},
        [AttributeSchema(name="time", dtype=datetime, primary=True)],
    ),
}


@pytest.fixture(params=list(VARRAY_KINDS))
def created_varray(request, client: Client) -> Iterator[VArray]:
    """Create a VArray of one Array position in a collection of its own; the collection is deleted afterwards."""
    primary_attributes, attributes = VARRAY_KINDS[request.param]
    schema = VArraySchema(dimensions=[DimensionSchema(name="x", size=4)], dtype=float, vgrid=[2], attributes=attributes)
    collection = client.create_collection(f"v{uuid4().hex}", schema=schema)
    yield collection.create(primary_attributes=primary_attributes)
    collection.delete()


def inner_array(varray: VArray) -> Array:
    """Make the first Array of a VArray, not created yet.

    :param varray: the VArray
    :returns: the Array at the first position
    """
    return Array(
        varray._VArray__collection,
        varray._VArray__array_adapter,
        primary_attributes={"vid": varray.id, "v_position": (0,)},
    )


class TestCreatorOfAnArrayOfAVArray:
    """An Array of a deleted VArray is never left: the creator looks at the VArray before and after it creates."""

    @pytest.mark.parametrize(
        ("point", "gone", "moved"),
        [
            (BEFORE_FIRST_DIRECTORY, "varray symlink", 2),
            (BETWEEN_DIRECTORY_LEVELS, "varray symlink", 2),
            (BEFORE_SYMLINK_DIRECTORIES, "varray symlink", 2),
            (BEFORE_MAIN_FILE, "varray symlink", 2),
            (WHILE_MAIN_FILE_IS_WRITTEN, "varray symlink", 2),
            (BEFORE_SYMLINK, "varray symlink", 2),
            (BEFORE_CHECK, "main file", 4),
            (AFTER_CHECK, None, 4),
        ],
    )
    def test_creator_meets_the_deletion_of_its_varray(
        self, created_varray: VArray, point: str, gone: str | None, moved: int, mocker
    ):
        """The deletion runs at the point of the creator, in its thread: it takes no lock, so nothing waits."""
        array = inner_array(created_varray)
        adapter = array._adapter
        collection = adapter.collection_path
        varray_file, varray_symlink = created_paths(created_varray)
        trash = trash_of(adapter)
        assert list(trash.iterdir()) == []
        hook = At(point, partial(created_varray.delete, _empty_trash=False))
        watch_creator(mocker, array, hook)
        if gone is None:
            assert adapter.create(array, timeout=Sentinel, token=DefaultToken()) is array
        else:
            with pytest.raises(DekerInstanceNotExistsError) as error:
                adapter.create(array, timeout=Sentinel, token=DefaultToken())
            path = varray_symlink if gone == "varray symlink" else created_paths(array)[0]
            assert str(error.value) == f"{path} doesn't exist"
        assert hook.done
        assert files(collection) == [f"{collection.name}.json"]  # no file of the VArray or of its Arrays is left
        assert len(list(trash.iterdir())) == moved  # the files of the VArray and of its Arrays, nothing else
        adapter.empty_trash(background=False)
        assert list(trash.iterdir()) == []

    def test_symlink_of_the_varray_is_found_by_its_json_file(self, created_varray: VArray):
        """Guard against a false rollback: the path is built the way the VArray built it, from the json file."""
        array = inner_array(created_varray)
        assert array._adapter._varray_symlink(array, array._vid) == created_paths(created_varray)[1]

    def test_created_array_passes_the_check(self, created_varray: VArray, mocker):
        """Guard against a false rollback: an Array of a living VArray is created and kept."""
        array = inner_array(created_varray)
        main, symlink = created_paths(array)
        unlink = mocker.spy(Path, "unlink")
        assert array._adapter.create(array, timeout=Sentinel, token=DefaultToken()) is array
        assert main.is_file()
        assert symlink.resolve() == main
        unlink.assert_not_called()

    def test_varray_whose_file_is_gone_is_not_existing(self, created_varray: VArray, tmp_path):
        """The directory of the json file stays: the VArray does not exist anyway, and nothing is created."""
        array = inner_array(created_varray)
        varray_file = created_paths(created_varray)[0]
        trash = Trash(tmp_path / "trash")
        trash.move(varray_file)
        try:
            with pytest.raises(DekerInstanceNotExistsError) as error:
                array._adapter.create(array, timeout=Sentinel, token=DefaultToken())
            assert str(error.value) == f"VArray with id={created_varray.id} doesn't exist"
            assert varray_file.parent.is_dir()
            assert not created_paths(array)[0].exists()
        finally:
            trash.put_back(varray_file)


ARRAY_METHODS = [
    ("create", lambda adapter, array: adapter.create(array, timeout=Sentinel, token=DefaultToken()), False),
    (
        "read_data",
        lambda adapter, array: adapter.read_data(array, np.index_exp[:], timeout=Sentinel, token=DefaultToken()),
        False,
    ),
    ("read_meta", lambda adapter, array: adapter.read_meta(array), False),
    (
        "update",
        lambda adapter, array: adapter.update(
            array, np.index_exp[:], np.zeros(array.shape), timeout=Sentinel, token=DefaultToken()
        ),
        False,
    ),
    (
        "update_meta_custom_attributes",
        lambda adapter, array: adapter.update_meta_custom_attributes(array, {}, timeout=Sentinel, token=DefaultToken()),
        False,
    ),
    ("iteration of a VArray", lambda adapter, array: list(adapter._adapter_iter(str(uuid4()))), False),
    (
        "clear",
        lambda adapter, array: adapter.clear(
            array, np.index_exp[:], timeout=Sentinel, background=False, _empty_trash=True, token=DefaultToken()
        ),
        True,
    ),
    (
        "delete_all_by_vid",
        lambda adapter, array: adapter.delete_all_by_vid(str(uuid4()), array._collection, token=DefaultToken()),
        True,
    ),
]


class TestArrayAdapterChecksTheStorage:
    """Every operation checks the collections directory of the storage first; the clearing and the deletion of the
    Arrays of a VArray check the trash too.
    """

    @pytest.mark.parametrize(("call", "trash", "missing"), entry_cases(ARRAY_METHODS))
    def test_storage_is_checked_at_the_entry(
        self, own_client: Client, array_schema: ArraySchema, tmp_path: Path, call, trash: bool, missing: str | None
    ):
        array = own_client.create_collection("own", array_schema).create()
        check_entry(lambda: call(array._adapter, array), tmp_path / "storage", trash, missing)


STORAGE_GONE = [pytest.param(True, id="collections gone"), pytest.param(False, id="file gone")]


class TestNotFoundTellsAMissingStorageFromAMissingFile:
    """Every place of the Array adapter that does not find a file tells a missing collections directory of the
    storage (critical) from a missing file (the answer as before).
    """

    @pytest.fixture
    def array(self, own_client: Client, array_schema: ArraySchema) -> Array:
        """An Array of a storage of the test's own.

        :param own_client: client of the storage
        :param array_schema: schema of the collection
        """
        return own_client.create_collection("own", array_schema).create()

    @pytest.mark.parametrize("storage_gone", STORAGE_GONE)
    @pytest.mark.parametrize(
        ("inner", "call"),
        [
            pytest.param(
                "read_data",
                lambda adapter, array: adapter.read_data(
                    array, np.index_exp[:], timeout=Sentinel, token=DefaultToken()
                ),
                id="read_data",
            ),
            pytest.param("read_meta", lambda adapter, array: adapter.read_meta(array), id="read_meta"),
            pytest.param(
                "update_data",
                lambda adapter, array: adapter.update(
                    array, np.index_exp[:], np.zeros(array.shape), timeout=Sentinel, token=DefaultToken()
                ),
                id="update",
            ),
            pytest.param(
                "update_meta_custom_attributes",
                lambda adapter, array: adapter.update_meta_custom_attributes(
                    array, {}, timeout=Sentinel, token=DefaultToken()
                ),
                id="update_meta_custom_attributes",
            ),
            pytest.param(
                "clear_data",
                lambda adapter, array: adapter.clear(
                    array, np.index_exp[0], timeout=Sentinel, background=False, _empty_trash=True, token=DefaultToken()
                ),
                id="clear of a part",
            ),
            pytest.param(
                "read_meta",
                lambda adapter, array: adapter.clear(
                    array, np.index_exp[:], timeout=Sentinel, background=False, _empty_trash=True, token=DefaultToken()
                ),
                id="clear of the whole: metadata",
            ),
            pytest.param(
                "create",
                lambda adapter, array: adapter.clear(
                    array, np.index_exp[:], timeout=Sentinel, background=False, _empty_trash=True, token=DefaultToken()
                ),
                id="clear of the whole: new file",
            ),
        ],
    )
    def test_file_held_but_not_found(self, array: Array, mocker: MockerFixture, storage_gone: bool, inner: str, call):
        """The file is held, then not found by the storage adapter: removed with its collection, or alone."""
        adapter = array._adapter
        missing = Missing(adapter.collection_path.parent, storage_gone)
        mocker.patch.object(adapter.storage_adapter, inner, side_effect=missing)
        filename = adapter._get_main_path_to_file(array)
        check_not_found(lambda: call(adapter, array), missing, f"{filename} doesn't exist")

    @pytest.mark.parametrize("storage_gone", STORAGE_GONE)
    def test_json_file_of_the_varray_of_an_array_not_found(self, array: Array, storage_gone: bool):
        adapter = array._adapter
        missing = Missing(adapter.collection_path.parent, storage_gone)
        missing.take_away()
        vid = str(uuid4())
        array_of_a_varray = type("ArrayOfAVArray", (), {"_vid": vid})()
        check_not_found(
            lambda: adapter._varray_symlink(array_of_a_varray, vid), missing, f"VArray with id={vid} doesn't exist"
        )

    @pytest.mark.parametrize("storage_gone", STORAGE_GONE)
    def test_symlinks_directory_of_a_varray_not_found_by_the_iteration(self, array: Array, storage_gone: bool):
        """The walk of the symlinks of the Arrays of a VArray that has none yields nothing; the loss of the collections
        directory of the storage is critical.
        """
        adapter = array._adapter
        missing = Missing(adapter.collection_path.parent, storage_gone)
        missing.take_away()
        check_not_found(lambda: list(adapter._adapter_iter(str(uuid4()))), missing, [])

    @pytest.mark.parametrize("storage_gone", STORAGE_GONE)
    def test_symlink_of_an_array_of_a_varray_not_found(self, array: Array, storage_gone: bool):
        adapter = array._adapter
        missing = Missing(adapter.collection_path.parent, storage_gone)
        missing.take_away()
        attributes = (AttributeSchema(name="vid", dtype=str, primary=True),)
        check_not_found(lambda: adapter._get_symlink_filename(str(uuid4()), (0,), attributes), missing, None)


def clear_whole(adapter: LocalArrayAdapter, array: Array) -> None:
    """Clear every cell of an Array through its adapter, emptying the trash.

    :param adapter: the adapter of the Array
    :param array: the Array
    """
    adapter.clear(array, np.index_exp[:], timeout=Sentinel, background=False, _empty_trash=True, token=DefaultToken())


class ReplaceThenMove:
    """Stand for ``os.replace``: replaces, then moves a path away, as a deletion of the Array does meanwhile.

    :param real: the real ``os.replace``
    :param path: what the deletion moves
    :param target: where it goes
    """

    def __init__(self, real, path: Path, target: Path) -> None:
        self.real = real
        self.path = path
        self.target = target

    def __call__(self, source, target, *args, **kwargs):
        self.real(source, target, *args, **kwargs)
        os.rename(self.path, self.target)


class TestClearOfTheWholeArray:
    """The adapter clears a subset of every cell by the replacement of the file, other subsets in place; the choice is
    made before any lock is taken."""

    @pytest.mark.parametrize(
        ("bounds", "whole"),
        [
            pytest.param(np.index_exp[:], True, id="all"),
            pytest.param(np.index_exp[...], True, id="ellipsis"),
            pytest.param(np.index_exp[0:10, :, ::-1], True, id="reversed"),
            pytest.param(np.index_exp[0], False, id="integer"),
            pytest.param(np.index_exp[::2], False, id="stride"),
        ],
    )
    @pytest.mark.parametrize("background", [False, True])
    def test_way_and_emptying_are_chosen_by_the_cells(
        self, inserted_array: Array, mocker: MockerFixture, bounds, whole: bool, background: bool
    ):
        adapter = inserted_array._adapter
        replace = mocker.spy(adapter, "_clear_whole")
        in_place = mocker.spy(adapter, "_clear_part")
        empty = mocker.patch.object(adapter, "empty_trash")
        adapter.clear(
            inserted_array, bounds, timeout=Sentinel, background=background, _empty_trash=True, token=DefaultToken()
        )
        assert (replace.call_count, in_place.call_count) == ((1, 0) if whole else (0, 1))
        assert [call.kwargs for call in empty.call_args_list] == ([{"background": background}] if whole else [])
        mocker.stopall()
        adapter.empty_trash(background=False)

    def test_without_emptying_the_trash_only_the_link_is_left(self, inserted_array: Array, mocker: MockerFixture):
        adapter = inserted_array._adapter
        main = adapter._get_main_path_to_file(inserted_array)
        before = os.stat(main).st_ino
        empty = mocker.spy(adapter, "empty_trash")
        adapter.clear(
            inserted_array, np.index_exp[:], timeout=Sentinel, background=True, _empty_trash=False, token=DefaultToken()
        )
        empty.assert_not_called()
        assert [os.stat(path).st_ino for path in trash_of(adapter).iterdir()] == [before]
        adapter.empty_trash(background=False)

    def test_cancelled_before_the_start_changes_nothing(self, inserted_array: Array):
        adapter = inserted_array._adapter
        main = adapter._get_main_path_to_file(inserted_array)
        before = os.stat(main).st_ino
        token = SimpleToken()
        token.cancel()
        with pytest.raises(TokenCancelledError):
            adapter.clear(
                inserted_array, np.index_exp[:], timeout=Sentinel, background=False, _empty_trash=True, token=token
            )
        assert os.stat(main).st_ino == before
        assert list(trash_of(adapter).iterdir()) == []

    @pytest.mark.parametrize("error", [OSError("refused"), KeyboardInterrupt()], ids=["error", "interrupt"])
    def test_failed_replace_removes_the_new_file(self, inserted_array: Array, mocker: MockerFixture, error):
        adapter = inserted_array._adapter
        main = adapter._get_main_path_to_file(inserted_array)
        mocker.patch.object(os, "replace", side_effect=error)
        with pytest.raises(type(error)) as raised:
            clear_whole(adapter, inserted_array)
        assert raised.value is error
        assert os.listdir(main.parent) == [main.name]
        mocker.stopall()
        adapter.empty_trash(background=False)

    @pytest.fixture
    def own_array(self, own_client: Client, array_schema: ArraySchema) -> Array:
        """An Array of a storage of the test's own.

        :param own_client: client of the storage
        :param array_schema: schema of the collection
        """
        return own_client.create_collection("own", array_schema).create()

    @pytest.mark.parametrize("storage_gone", STORAGE_GONE)
    def test_new_file_lost_before_the_replace(self, own_array: Array, mocker: MockerFixture, storage_gone: bool):
        """The new file is gone at the replace: its directory is gone, the Array is deleted."""
        adapter = own_array._adapter
        main = adapter._get_main_path_to_file(own_array)
        missing = Missing(adapter.collection_path.parent, storage_gone)
        mocker.patch.object(os, "replace", side_effect=missing)
        check_not_found(lambda: clear_whole(adapter, own_array), missing, f"{main} doesn't exist")
        if not storage_gone:
            assert os.listdir(main.parent) == [main.name]

    @pytest.mark.parametrize("storage_gone", STORAGE_GONE)
    def test_directory_of_the_main_file_not_found_by_its_lock(
        self, own_array: Array, tmp_path: Path, storage_gone: bool
    ):
        adapter = own_array._adapter
        directory = adapter._get_main_path_to_file(own_array).parent
        directory.rename(tmp_path / "away")
        missing = Missing(adapter.collection_path.parent, storage_gone)
        missing.take_away()
        check_not_found(
            lambda: adapter._clear_whole(own_array, timeout=Sentinel, token=DefaultToken()),
            missing,
            f"{directory} doesn't exist",
        )

    def test_symlink_gone_after_the_replace_takes_the_new_file_to_the_trash(
        self, inserted_array: Array, mocker: MockerFixture
    ):
        adapter = inserted_array._adapter
        main = adapter._get_main_path_to_file(inserted_array)
        symlink = adapter._get_symlink_to_file(inserted_array)
        mocker.patch.object(os, "replace", side_effect=ReplaceThenMove(os.replace, symlink, trash_of(adapter) / "gone"))
        with pytest.raises(DekerInstanceNotExistsError) as error:
            clear_whole(adapter, inserted_array)
        assert str(error.value) == f"{main} doesn't exist"
        assert not main.parent.exists()
        mocker.stopall()
        adapter.empty_trash(background=False)

    def test_collection_gone_after_the_replace_is_a_collection_that_does_not_exist(
        self, inserted_array: Array, mocker: MockerFixture
    ):
        """The collection is deleted while its Array is cleared: the clearing tells that the collection is gone."""
        adapter = inserted_array._adapter
        collection = adapter.collection_path
        gone = trash_of(adapter) / "gone"
        mocker.patch.object(os, "replace", side_effect=ReplaceThenMove(os.replace, collection, gone))
        with pytest.raises(DekerCollectionNotExistsError) as error:
            clear_whole(adapter, inserted_array)
        assert type(error.value) is DekerCollectionNotExistsError
        assert str(error.value) == f"Collection {collection.name} does not exist at this storage"
        assert not collection.exists()
        assert gone.is_dir()
        mocker.stopall()
        adapter.empty_trash(background=False)

    def test_another_clearing_is_waited_for(self, inserted_array: Array):
        adapter = inserted_array._adapter
        directory = adapter._get_main_path_to_file(inserted_array).parent
        with Flock(directory), pytest.raises(DekerLockError) as error:
            adapter.clear(
                inserted_array, np.index_exp[:], timeout=1, background=False, _empty_trash=True, token=DefaultToken()
            )
        assert str(error.value) == f"{inserted_array} is locked by another clearing"


# --- what every reader gets while another process writes the same Array ----------------------------------------------

CONCURRENT_SHAPE = (20, 100, 100)
CONCURRENT_LOCK_TIMEOUT = 2  # seconds the writer waits for a lock, and the read of the meta for the deletion tries
READING_SECONDS = 0.8  # how long a repeated reader reads while the writer writes
READER_PAUSE = 0.005  # seconds between the reads of a repeated reader: a stream of requests, not a siege
NOTE_SIZES = 2000  # the json of the meta changes its size with every update of the attributes, as in the probe
OK = "ok"
LOCKED = "DekerLockError"
NOT_EXISTING = "DekerInstanceNotExistsError"


class WriteMode(Enum):
    """How the writer of the other process changes the file of the Array; every write opens the file anew."""

    SLICES = "slices"  # writes a plane of the data
    CLEARING_A_PART = "clearing a part"  # writes a plane, then clears it: the data dataset is deleted and made again
    CLEARING_THE_WHOLE = "clearing the whole"  # writes a plane, then clears every cell: a new file replaces the file
    ATTRIBUTES = "attributes"  # replaces the custom attributes: the meta dataset is deleted and made again


class Writer:
    """Write one Array in a loop in another process until told to stop.

    :param mode: how the file is changed
    :param pause: seconds between the writes
    """

    def __init__(self, mode: WriteMode, pause: float) -> None:
        self.mode = mode
        self.pause = pause

    def write(self, array: Array, number: int) -> None:
        """Make one write: a plane gets the number of the write as its value, or the step of the mode is made.

        :param array: the Array
        :param number: the number of the write
        """
        plane = (number // 2) % CONCURRENT_SHAPE[0]
        if self.mode is WriteMode.ATTRIBUTES:
            array.update_custom_attributes({"note": "x" * (number % NOTE_SIZES)})
        elif self.mode is WriteMode.SLICES or number % 2 == 0:
            array[plane].update(np.full(CONCURRENT_SHAPE[1:], float(number)))
        elif self.mode is WriteMode.CLEARING_A_PART:
            array[plane].clear()
        else:
            array[:].clear()

    def __call__(self, uri: str, collection: str, array_id: str, started, stop, results) -> None:
        with Client(uri, write_lock_timeout=CONCURRENT_LOCK_TIMEOUT, loglevel="CRITICAL") as client:
            array = client.get_collection(collection).arrays.filter({"id": array_id}).first()
            writes = refused = 0
            gone = False
            while not stop.is_set() and not gone:
                try:
                    self.write(array, writes)
                    writes += 1
                except DekerLockError:
                    refused += 1
                except DekerInstanceNotExistsError:
                    gone = True
                started.set()
                time.sleep(self.pause)
            results.put((writes, refused, gone))


CONCURRENT_WRITERS = {
    "slices, no pause": Writer(WriteMode.SLICES, 0),
    "slices, 1 ms": Writer(WriteMode.SLICES, 0.001),
    "slices, 20 ms": Writer(WriteMode.SLICES, 0.02),
    "clearing a part": Writer(WriteMode.CLEARING_A_PART, 0),
    "clearing the whole": Writer(WriteMode.CLEARING_THE_WHOLE, 0),
    "attributes": Writer(WriteMode.ATTRIBUTES, 0),
}


def concurrent_schema() -> ArraySchema:
    """Schema of the Array the processes share: a primary attribute puts its symlink apart, a custom one changes."""
    return ArraySchema(
        dtype=float,
        dimensions=[DimensionSchema(name=name, size=size) for name, size in zip("xyz", CONCURRENT_SHAPE, strict=True)],
        attributes=[
            AttributeSchema(name="tag", dtype=int, primary=True),
            AttributeSchema(name="note", dtype=str, primary=False),
        ],
    )


def uniform_planes(data: np.ndarray) -> bool:
    """Tell that every plane holds one value: written whole by one write, or empty.

    :param data: the data of the Array
    :returns: ``True`` if no plane is torn
    """
    flat = data.reshape(data.shape[0], -1)
    first = flat[:, :1]
    return bool(np.all((flat == first) | (np.isnan(flat) & np.isnan(first))))


def read_meta_under_the_lock(array: Array) -> str:
    meta = array._adapter.read_meta(array)
    return OK if meta["id"] == array.id and meta["primary_attributes"] == {"tag": 1} else f"wrong meta {meta}"


def read_data_under_the_lock(array: Array) -> str:
    data = array._adapter.read_data(array, np.index_exp[:], timeout=Sentinel, token=DefaultToken())
    return OK if uniform_planes(np.asarray(data)) else "torn data"


def update_the_attributes(array: Array) -> str:
    array._adapter.update_meta_custom_attributes(array, {"note": "reader"}, timeout=1, token=DefaultToken())
    return OK


def found_by_id(array: Array, for_deletion: bool) -> Array | None:
    adapter = array._adapter
    if for_deletion:
        return adapter.get_by_id(array.id, array._collection, adapter, None, for_deletion=True)
    return adapter.get_by_id(array.id, array._collection, adapter, None)


def read_meta_for_the_deletion(array: Array) -> str:
    found = found_by_id(array, for_deletion=True)
    if found is None:
        return "not found"
    return OK if found.id == array.id and dict(found.primary_attributes) == {"tag": 1} else "wrong array"


def delete_found(array: Array, for_deletion: bool) -> str:
    found = found_by_id(array, for_deletion)
    if found is None:
        return "not found"
    found.delete()
    return OK


# name: (the reader, repeated while the writer writes, the outcomes it may get)
CONCURRENT_READERS: dict[str, tuple[Callable[[Array], str], bool, set[str]]] = {
    "read_meta under the lock": (read_meta_under_the_lock, True, {OK, LOCKED}),
    "read_data under the lock": (read_data_under_the_lock, True, {OK, LOCKED}),
    "update_meta_custom_attributes": (update_the_attributes, True, {OK, LOCKED}),
    "meta read for the deletion": (read_meta_for_the_deletion, True, {OK}),
    "deletion by id": (partial(delete_found, for_deletion=True), False, {OK}),
    "deletion by id, lookup under the lock": (partial(delete_found, for_deletion=False), False, {OK, LOCKED}),
}


def run_reader(read: Callable[[Array], str], array: Array, repeated: bool) -> Counter:
    """Read while the writer writes and count the outcomes.

    :param read: the reader
    :param array: the Array, as the reading process knows it
    :param repeated: read again every ``READER_PAUSE`` until ``READING_SECONDS`` are over; once otherwise
    :returns: the number of every outcome
    """
    outcomes: Counter = Counter()
    deadline = time.monotonic() + READING_SECONDS
    while True:
        try:
            outcomes[read(array)] += 1
        except DekerLockError:
            outcomes[LOCKED] += 1
        except DekerInstanceNotExistsError:
            outcomes[NOT_EXISTING] += 1
        except Exception as error:  # noqa: BLE001  # any other outcome is counted, and the test names it
            outcomes[f"{type(error).__name__}: {error}"] += 1
        if not repeated or time.monotonic() >= deadline:
            return outcomes
        time.sleep(READER_PAUSE)


def check_the_storage_after(client: Client, collection: Collection, array_id: str, deleted: bool) -> None:
    """Check that the file is whole once the writer has stopped: data, meta and counter, and the whole storage.

    :param client: client of the storage
    :param collection: the collection of the Array
    :param array_id: id of the Array
    :param deleted: the reader has deleted the Array
    """
    found = collection.arrays.filter({"id": array_id}).first()
    if deleted:
        assert found is None
    else:
        assert found is not None
        assert dict(found.primary_attributes) == {"tag": 1}
        assert uniform_planes(np.asarray(found[:].read()))
        file = found._adapter._get_main_path_to_file(found)
        storage = found._adapter.storage_adapter
        assert storage.read_empty_cells(file) == storage.count_empty_cells(file, found.shape, found.fill_value)
    report = client.check_integrity(collection.name, checks=list(IntegrityCheck))
    assert report.ok, report.findings


class TestReadersOfAnArrayWrittenByAnotherProcess:
    """What every reader of an Array gets while another process writes it; the file stays whole afterwards.

    The outcomes of every case go to the junit report (``record_property``): the table of the outcomes is built from it.
    """

    @pytest.fixture
    def concurrent_client(self, tmp_path: Path) -> Iterator[Client]:
        with Client(
            embedded_uri(tmp_path / "storage"), write_lock_timeout=CONCURRENT_LOCK_TIMEOUT, loglevel="CRITICAL"
        ) as client:
            yield client

    @pytest.mark.timeout(30)
    @pytest.mark.parametrize("reader", list(CONCURRENT_READERS))
    @pytest.mark.parametrize("writer", list(CONCURRENT_WRITERS))
    def test_reader_meets_the_writer(
        self, concurrent_client: Client, tmp_path: Path, record_property, writer: str, reader: str
    ):
        collection = concurrent_client.create_collection("concurrent", concurrent_schema())
        array = collection.arrays.create({"tag": 1}, {"note": ""})
        read, repeated, allowed = CONCURRENT_READERS[reader]
        context = get_context("spawn")
        started, stop, results = context.Event(), context.Event(), context.Queue()
        process = context.Process(
            target=CONCURRENT_WRITERS[writer],
            args=(embedded_uri(tmp_path / "storage"), collection.name, array.id, started, stop, results),
        )
        process.start()
        try:
            assert started.wait(10)
            outcomes = run_reader(read, array, repeated)
        finally:
            stop.set()
            writes, refused, gone = results.get(timeout=10)
            process.join(10)
        record_property("outcomes", dict(outcomes))
        record_property("writer", {"writes": writes, "refused": refused, "gone": gone})
        assert set(outcomes) <= allowed, outcomes
        deleted = not repeated and outcomes[OK] == 1
        assert deleted or not gone
        check_the_storage_after(concurrent_client, collection, array.id, deleted)


def look_up(array: Array, by: str, for_deletion: bool) -> Array | None:
    """Find the Array as a lookup does: by its id or by its primary attributes, for the deletion or not.

    :param array: the Array
    :param by: ``"id"`` or ``"primary attributes"``
    :param for_deletion: read the meta without the lock
    :returns: what the lookup finds
    """
    adapter = array._adapter
    collection = array._collection
    if by == "id":
        return adapter.get_by_id(array.id, collection, adapter, None, for_deletion=for_deletion)
    schema = collection.array_schema
    return adapter.get_by_primary_attributes({"tag": 1}, schema, collection, adapter, None, for_deletion=for_deletion)


class FailThenRead:
    """Stand for ``read_meta`` of the storage adapter: fails as a file being written fails, then reads.

    :param method: the real method
    :param errors: what the reads raise, one after another, before the real read
    """

    def __init__(self, method, errors: list[Exception]) -> None:
        self.method = method
        self.errors = errors
        self.calls = 0

    def __call__(self, path: Path):
        self.calls += 1
        if self.calls <= len(self.errors):
            raise self.errors[self.calls - 1]
        return self.method(path)


class FailAfterMovingAway:
    """Stand for ``read_meta`` of the storage adapter: the main file is moved away at the first read, as a deletion
    meanwhile does, and every read fails as the opening of a file being written fails.

    :param main: the main file
    :param target: where it is moved to
    """

    def __init__(self, main: Path, target: Path) -> None:
        self.main = main
        self.target = target

    def __call__(self, path: Path):
        if self.main.exists():
            self.main.rename(self.target / self.main.name)
        raise OSError("Unable to synchronously open file (truncated file)")


# what a reader without the lock meets while a writer changes the file (the probe of 28.11)
WRITER_FAILURES = [
    pytest.param(OSError("Unable to synchronously open file (invalid file space strategy)"), id="open fails"),
    pytest.param(OSError("Unable to synchronously open file (truncated file)"), id="truncated file"),
    pytest.param(DekerArrayError("No metadata in the array."), id="no meta dataset"),
    pytest.param(json.JSONDecodeError("Unterminated string", '{"id": "', 7), id="json cut"),
    pytest.param(UnicodeDecodeError("utf-8", b"\xff", 0, 1, "invalid start byte"), id="bytes cut"),
]
LOOKUPS = ["id", "primary attributes"]


class TestMetaReadForTheDeletion:
    """The lookup for the deletion reads the meta without the lock, again while a writer changes the file; every other
    lookup reads under the lock.
    """

    @pytest.fixture
    def concurrent_array(self, own_client: Client) -> Array:
        return own_client.create_collection("own", concurrent_schema()).arrays.create({"tag": 1}, {"note": ""})

    @pytest.mark.parametrize("by", LOOKUPS)
    @pytest.mark.parametrize("for_deletion", [True, False])
    def test_writer_refuses_only_the_lookup_under_the_lock(self, concurrent_array: Array, by: str, for_deletion: bool):
        main = concurrent_array._adapter._get_main_path_to_file(concurrent_array)
        with Flock(main):
            if for_deletion:
                found = look_up(concurrent_array, by, for_deletion)
                assert found is not None
                assert (found.id, dict(found.primary_attributes)) == (concurrent_array.id, {"tag": 1})
                assert found.custom_attributes == {"note": ""}
            else:
                with pytest.raises(DekerLockError) as error:
                    look_up(concurrent_array, by, for_deletion)
                assert str(error.value) == (
                    f"Array {concurrent_array.id} is locked for update operation, cannot be read."
                )

    @pytest.mark.parametrize("by", LOOKUPS)
    @pytest.mark.parametrize("failure", WRITER_FAILURES)
    def test_read_failed_by_the_writer_is_tried_again(
        self, concurrent_array: Array, mocker: MockerFixture, by: str, failure: Exception
    ):
        adapter = concurrent_array._adapter
        read = FailThenRead(adapter.storage_adapter.read_meta, [failure, failure])
        mocker.patch.object(adapter.storage_adapter, "read_meta", side_effect=read)
        pause = mocker.patch.object(deker_local_adapters.array_adapter, "sleep")
        found = look_up(concurrent_array, by, for_deletion=True)
        assert found is not None
        assert found.id == concurrent_array.id
        assert read.calls == 3
        assert pause.call_args_list == [mocker.call(LocalArrayAdapter.META_READ_RETRY_INTERVAL)] * 2

    @pytest.mark.timeout(10)
    @pytest.mark.parametrize("held", [True, False], ids=["writer holds the file", "nobody holds the file"])
    @pytest.mark.parametrize("failure", WRITER_FAILURES)
    def test_time_over_tells_a_writer_from_a_broken_file(
        self, concurrent_array: Array, mocker: MockerFixture, failure: Exception, held: bool
    ):
        """The reads fail for ``write_lock_timeout`` of the client, then the file is read once under the shared lock:
        a writer refuses it - the Array is locked; nobody holds the file - it is broken, its error goes out.
        """
        adapter = concurrent_array._adapter
        mocker.patch.object(adapter.ctx.config, "write_lock_timeout", 1)
        read = mocker.patch.object(adapter.storage_adapter, "read_meta", side_effect=failure)
        main = adapter._get_main_path_to_file(concurrent_array)
        writer = Flock(main)
        if held:
            writer.acquire()
        started = time.monotonic()
        try:
            with pytest.raises(Exception) as error:  # noqa: PT011  # the class is checked below, per case
                look_up(concurrent_array, "id", for_deletion=True)
        finally:
            writer.release()
        assert 1 <= time.monotonic() - started < 3
        if held:
            assert type(error.value) is DekerLockError
            assert str(error.value) == (
                f"Array {concurrent_array.id} is locked by a writer, its metadata cannot be read for the deletion"
            )
        else:
            assert error.value is failure
        assert read.call_count > 2

    @pytest.mark.timeout(10)
    def test_file_without_meta_nobody_writes_is_an_array_error(self, concurrent_array: Array, mocker: MockerFixture):
        adapter = concurrent_array._adapter
        mocker.patch.object(adapter.ctx.config, "write_lock_timeout", 1)
        with h5py.File(adapter._get_main_path_to_file(concurrent_array), "r+", locking=False) as file:
            del file["meta"]
        started = time.monotonic()
        with pytest.raises(DekerArrayError) as error:
            look_up(concurrent_array, "id", for_deletion=True)
        assert 1 <= time.monotonic() - started < 3
        assert str(error.value) == "No metadata in the array. Try to delete and recreate the array."

    @pytest.mark.timeout(10)
    @pytest.mark.parametrize("by", LOOKUPS)
    def test_file_gone_when_the_time_is_over_is_not_found(
        self, concurrent_array: Array, mocker: MockerFixture, tmp_path: Path, by: str
    ):
        adapter = concurrent_array._adapter
        mocker.patch.object(adapter.ctx.config, "write_lock_timeout", 1)
        main = adapter._get_main_path_to_file(concurrent_array)
        mocker.patch.object(adapter.storage_adapter, "read_meta", side_effect=FailAfterMovingAway(main, tmp_path))
        if by == "id":
            assert look_up(concurrent_array, by, for_deletion=True) is None
        else:
            with pytest.raises(DekerInstanceNotExistsError) as error:
                look_up(concurrent_array, by, for_deletion=True)
            assert str(error.value) == f"{main} doesn't exist"

    @pytest.mark.parametrize("storage_gone", STORAGE_GONE)
    def test_file_gone_is_not_found(self, concurrent_array: Array, mocker: MockerFixture, storage_gone: bool):
        adapter = concurrent_array._adapter
        main = adapter._get_main_path_to_file(concurrent_array)
        missing = Missing(adapter.collection_path.parent, storage_gone)
        mocker.patch.object(adapter.storage_adapter, "read_meta", side_effect=missing)
        check_not_found(lambda: adapter._read_meta_for_deletion(main), missing, f"{main} doesn't exist")

    @pytest.mark.parametrize("for_deletion", [True, False])
    @pytest.mark.parametrize("by", LOOKUPS)
    def test_file_gone_meanwhile_is_found_as_by_the_lookup_under_the_lock(
        self, concurrent_array: Array, mocker: MockerFixture, by: str, for_deletion: bool
    ):
        """By the id: no Array; by the primary attributes: the symlink does not exist, whatever the read."""
        adapter = concurrent_array._adapter
        mocker.patch.object(adapter.storage_adapter, "read_meta", side_effect=FileNotFoundError(errno.ENOENT, "gone"))
        if by == "id":
            assert look_up(concurrent_array, by, for_deletion) is None
        else:
            symlink = adapter._get_symlink_to_file(concurrent_array)
            with pytest.raises(DekerInstanceNotExistsError) as error:
                look_up(concurrent_array, by, for_deletion)
            assert str(error.value) == f"{symlink} doesn't exist"

    def test_cancelled_scope_stops_the_tries(self, concurrent_array: Array, mocker: MockerFixture):
        adapter = concurrent_array._adapter
        read = mocker.patch.object(adapter.storage_adapter, "read_meta", side_effect=OSError("truncated file"))
        scope = SimpleToken()
        scope.cancel()
        with cancellation_scope(scope), pytest.raises(TokenCancelledError):
            look_up(concurrent_array, "id", for_deletion=True)
        assert read.call_count == 1

    @pytest.mark.parametrize("by", LOOKUPS)
    def test_other_lookups_read_under_the_lock(self, concurrent_array: Array, mocker: MockerFixture, by: str):
        adapter = concurrent_array._adapter
        unlocked = mocker.spy(adapter, "_read_meta_for_deletion")
        found = look_up(concurrent_array, by, for_deletion=False)
        assert found is not None
        assert found.id == concurrent_array.id
        unlocked.assert_not_called()
