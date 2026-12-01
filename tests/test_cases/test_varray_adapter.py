import json
import os
import threading

from datetime import datetime, timezone
from pathlib import Path
from unittest import mock

import numpy as np
import pytest

from cantok import DefaultToken, SimpleToken
from deker.arrays import VArray
from deker.client import Client
from deker.collection import Collection
from deker.errors import (
    DekerArrayAlreadyExistsError,
    DekerArrayError,
    DekerCollectionNotExistsError,
    DekerInstanceNotExistsError,
    DekerValidationError,
)
from deker.schemas import AttributeSchema, DimensionSchema, VArraySchema
from deker.tools import get_paths
from deker.tools.path import is_temporary_path
from deker_tools.cancel import TokenCancelledError
from deker_tools.path import is_empty
from deker_tools.typings import Sentinel
from pytest_mock import MockerFixture

from tests.conftest import Missing, check_entry, check_not_found, entry_cases

import deker_local_adapters.varray_adapter

from deker_local_adapters import LocalVArrayAdapter
from deker_local_adapters.storage_adapters.hdf5.hdf5_storage_adapter import HDF5StorageAdapter


class PausedAfterReplace:
    """Stands in for ``os.replace``: the first writer pauses after its replace, the second one before its own.

    The first writer goes on once the second one is at its replace; the second one replaces once the first one has
    left the update. Every wait is bounded, so a broken order fails instead of hanging.
    """

    def __init__(self, first: threading.Thread, first_done: threading.Event):
        self.first = first
        self.real = os.replace
        self.first_replaced = threading.Event()
        self.second_at_replace = threading.Event()
        self.first_done = first_done

    def __call__(self, source, target) -> None:
        if threading.current_thread() is self.first:
            self.real(source, target)
            self.first_replaced.set()
            self.second_at_replace.wait(10)
            return
        self.second_at_replace.set()
        self.first_done.wait(10)
        self.real(source, target)


class FirstUpdate:
    """The update of the custom attributes by the first writer, run in its thread; it tells when it has left.

    :param adapter: the VArray adapter
    :param varray: the VArray of the first writer
    """

    def __init__(self, adapter: LocalVArrayAdapter, varray: VArray):
        self.adapter = adapter
        self.varray = varray
        self.errors: list[BaseException] = []
        self.done = threading.Event()

    def __call__(self) -> None:
        try:
            self.adapter.update_meta_custom_attributes(
                self.varray, {"custom_attribute": 0.1}, timeout=Sentinel, token=DefaultToken()
            )
        except BaseException as e:  # noqa: BLE001  # reported by the assertion of the test
            self.errors.append(e)
        finally:
            self.done.set()


class MovedAwayOnCall:
    """Stands in for a method of the adapter that returns the path of the json file: moves the file away first."""

    def __init__(self, original, target: Path):
        self.original = original
        self.target = target

    def __call__(self, array: VArray) -> Path:
        path = self.original(array)
        path.rename(self.target)
        return path


class FailingWriteOpen:
    """Stands in for ``open`` of the VArray adapter: a file opened for writing is created, then the write fails."""

    def __init__(self):
        self.real = open

    def __call__(self, file, mode="r", *args, **kwargs):
        f = self.real(file, mode, *args, **kwargs)
        if "w" in mode:
            f.close()
            raise OSError("disk is full")
        return f


class DeletedOnTheCall:
    """Stand for the ``json`` or the ``os`` module of the VArray adapter: the first call of one of its functions
    deletes the VArray, as a deletion that comes meanwhile does, then the real function runs; everything else is the
    module's own.

    :param module: the real module
    :param function: name of the function
    :param varray: another object of the VArray, which deletes it
    """

    def __init__(self, module, function: str, varray: VArray) -> None:
        self.module = module
        self.function = function
        self.varray = varray
        self.deleted = False

    def call(self, *args, **kwargs):
        if not self.deleted:
            self.deleted = True
            self.varray.delete()
        return getattr(self.module, self.function)(*args, **kwargs)

    def __getattr__(self, name: str):
        return self.call if name == self.function else getattr(self.module, name)


class FailOnTheSecondOpen:
    """Stand for ``open`` of the VArray adapter: the first call (the read of the json file) opens, the second one (the
    temporary file) does not find its directory.

    :param missing: what the second call meets
    """

    def __init__(self, missing: Missing) -> None:
        self.missing = missing
        self.calls = 0

    def __call__(self, file, *args, **kwargs):
        self.calls += 1
        if self.calls == 2:
            return self.missing(file)
        return open(file, *args, **kwargs)


class SymlinkGoneAfterTheReplace:
    """Stand for the ``os`` module of the VArray adapter: once the json file is replaced, the symlink of the VArray is
    gone, as the deletion of the VArray does meanwhile, and the collections directory too if asked.

    :param symlink: the symlink of the VArray
    :param missing: what the update meets after the replace
    """

    def __init__(self, symlink: Path, missing: Missing) -> None:
        self.symlink = symlink
        self.missing = missing

    def replace(self, source, target) -> None:
        os.replace(source, target)
        self.symlink.unlink()
        self.missing.take_away()

    def __getattr__(self, name: str):
        return getattr(os, name)


class CollectionGoneAfterTheReplace:
    """Stand for the ``os`` module of the VArray adapter: once the json file is replaced, the directory of the
    collection is gone, as the deletion of the collection does meanwhile.

    :param collection: the directory of the collection
    :param target: where it goes
    """

    def __init__(self, collection: Path, target: Path) -> None:
        self.collection = collection
        self.target = target

    def replace(self, source, target) -> None:
        os.replace(source, target)
        os.rename(self.collection, self.target)

    def __getattr__(self, name: str):
        return getattr(os, name)


class TestVArrayAdapterMethods:
    def test_varray_adapter_init(self, array_collection, ctx, executor):
        adapter = LocalVArrayAdapter(array_collection.path, ctx, HDF5StorageAdapter, executor)
        assert adapter

    def test_varray_adapter_create_varray(self, varray: VArray):
        find = varray._VArray__collection.filter({"id": varray.id})
        array = find.first()
        assert array is None
        adapter = varray._adapter
        assert adapter.create(varray, timeout=Sentinel, token=DefaultToken()) is varray
        array = find.first()
        assert array is not None

    def test_varray_adapter_create_varray_fail_on_file_exists(self, varray: VArray, root_path):
        adapter = varray._adapter
        adapter.create(varray, timeout=Sentinel, token=DefaultToken())
        with pytest.raises(DekerArrayAlreadyExistsError) as e:
            adapter.create(varray, timeout=Sentinel, token=DefaultToken())
        assert isinstance(e.value, DekerArrayError)
        assert isinstance(e.value, DekerValidationError)
        assert str(e.value) == f"VArray with id {varray.id} already exists in collection {varray.collection}"
        assert str(root_path) not in str(e.value)

    def test_varray_adapter_leaves_a_foreign_main_file_untouched(self, varray: VArray):
        adapter = varray._adapter
        paths = get_paths(varray, adapter.collection_path)
        paths.create(adapter.collection_path)
        filename = varray.id + adapter.file_ext
        (paths.main / filename).write_text("foreign")
        with pytest.raises(DekerArrayAlreadyExistsError) as e:
            adapter.create(varray, timeout=Sentinel, token=DefaultToken())
        assert str(e.value) == f"VArray with id {varray.id} already exists in collection {varray.collection}"
        assert (paths.main / filename).read_text() == "foreign"
        assert not (paths.symlink / filename).exists()

    def test_varray_adapter_delete_varray(self, varray: VArray, mocker: MockerFixture):
        """The deletion moves the symlink of the VArray, the json file goes by its own method, after the Arrays."""
        find = varray._VArray__collection.filter({"id": varray.id})
        array = find.first()
        assert array is None
        adapter = varray._adapter
        adapter.create(varray, timeout=Sentinel, token=DefaultToken())
        array = find.first()
        assert array is not None
        paths = get_paths(varray, varray._VArray__collection.path)
        name = array.id + adapter.file_ext
        trash = Path(adapter.uri.path) / adapter.ctx.config.trash_directory
        empty_trash = mocker.spy(adapter, "empty_trash")
        assert adapter.delete(varray, background=False, _empty_trash=False, token=DefaultToken()) is None
        assert not os.path.lexists(paths.symlink / name)
        assert (paths.main / name).is_file()
        (moved,) = trash.iterdir()
        assert moved.readlink() == paths.main / name
        assert adapter.delete_main_file(varray, background=False, _empty_trash=False) is None
        empty_trash.assert_not_called()
        assert find.first() is None
        assert not paths.main.exists()
        assert len(list(trash.iterdir())) == 2
        assert adapter.delete_main_file(varray, background=False, _empty_trash=True) is None  # gone: not an error
        empty_trash.assert_called_once_with(background=False)
        assert list(trash.iterdir()) == []

    @pytest.mark.parametrize("background", [False, True])
    def test_varray_adapter_delete_empties_the_trash_when_asked(
        self, varray: VArray, mocker: MockerFixture, background: bool
    ):
        adapter = varray._adapter
        adapter.create(varray, timeout=Sentinel, token=DefaultToken())
        empty_trash = mocker.patch("deker_local_adapters.mixin.empty_trash_directory")
        adapter.delete(varray, background=background, _empty_trash=True, token=DefaultToken())
        trash = Path(adapter.uri.path) / adapter.ctx.config.trash_directory
        empty_trash.assert_called_once_with(trash, background=background, logger=adapter.logger)
        mocker.stopall()
        adapter.delete_main_file(varray, background=False, _empty_trash=True)
        assert list(trash.iterdir()) == []

    def test_varray_adapter_clears_varray_directories(self, varray: VArray, ctx):
        """Test delete without inner arrays."""
        find = varray._VArray__collection.filter({"id": varray.id})
        array = find.first()
        assert array is None
        adapter = varray._adapter
        adapter.create(varray, timeout=Sentinel, token=DefaultToken())
        array = find.first()
        assert array is not None

        for exp in (np.index_exp[:5, :5, :5], np.index_exp[5:, 5:, 5:]):
            vsubset = array[exp]
            update_data = np.ones(shape=(5, 5, 5), dtype=array.dtype)
            vsubset.update(update_data)

        paths = get_paths(varray, varray._VArray__collection.path)
        adapter.delete(varray, background=False, _empty_trash=False, token=DefaultToken())
        adapter.delete_main_file(varray, background=False, _empty_trash=True)
        assert find.first() is None
        assert not (paths.symlink / array.id).exists()
        assert not (paths.main / array.id).exists()
        assert not paths.main.exists()
        assert not (varray._VArray__collection.path / ctx.config.array_data_directory / array.id).exists()

        assert not is_empty(varray._VArray__collection.path / ctx.config.array_symlinks_directory)

    def test_varray_adapter_delete_varray_and_arrays(self, varray: VArray, ctx):
        """Test delete varray with all its contents."""
        find = varray._VArray__collection.filter({"id": varray.id})
        array = find.first()
        assert array is None
        adapter = varray._adapter
        adapter.create(varray, timeout=Sentinel, token=DefaultToken())
        array = find.first()
        assert array is not None

        for exp in (np.index_exp[:5, :5, :5], np.index_exp[5:, 5:, 5:]):
            vsubset = array[exp]
            update_data = np.ones(shape=(5, 5, 5), dtype=array.dtype)
            vsubset.update(update_data)

        paths = get_paths(varray, varray._VArray__collection.path)
        array.delete()
        assert find.first() is None
        assert not (paths.symlink / array.id).exists()
        assert not (paths.main / array.id).exists()
        assert not paths.main.exists()
        assert not (varray._VArray__collection.path / ctx.config.array_data_directory / array.id).exists()

        assert is_empty(varray._VArray__collection.path / ctx.config.array_symlinks_directory)

    def test_varray_adapter_read_meta_from_varray(self, varray: VArray):
        """Test read meta."""
        adapter: LocalVArrayAdapter = varray._adapter
        adapter.create(varray, timeout=Sentinel, token=DefaultToken())
        meta = adapter.read_meta(varray)
        assert meta
        assert meta["id"] == varray.id

    def test_varray_adapter_read_meta_from_varray_path(self, varray: VArray):
        """Test __iter__."""
        adapter: LocalVArrayAdapter = varray._adapter
        adapter.create(varray, timeout=Sentinel, token=DefaultToken())
        paths = get_paths(varray, varray._VArray__collection.path)
        meta = adapter.read_meta(paths.main / (varray.id + adapter.file_ext))
        assert meta
        assert meta["id"] == varray.id

    def test_varray_adapter_update_custom_attributes(self, varray_with_attributes: VArray):
        new_custom_attributes = {
            "custom_attribute": 0.6,
            "time_attr_name": datetime.now(timezone.utc),
        }
        adapter: LocalVArrayAdapter = varray_with_attributes._adapter
        adapter.create(varray_with_attributes, timeout=Sentinel, token=DefaultToken())
        adapter.update_meta_custom_attributes(
            varray_with_attributes, new_custom_attributes, timeout=Sentinel, token=DefaultToken()
        )
        assert varray_with_attributes.custom_attributes == new_custom_attributes
        meta = varray_with_attributes.read_meta()
        ar = VArray._create_from_meta(
            varray_with_attributes._VArray__collection,
            meta,
            varray_adapter=adapter,
            array_adapter=varray_with_attributes._VArray__array_adapter,
        )
        assert ar.custom_attributes == new_custom_attributes

    def test_varray_adapter_update_custom_attributes_replaces_the_file_in_one_step(
        self, varray_with_attributes: VArray, mocker
    ):
        """The new metadata is written next to the json file and moved over it in one step.

        A reader of the metadata never meets a half-written file.
        """
        adapter: LocalVArrayAdapter = varray_with_attributes._adapter
        adapter.create(varray_with_attributes, timeout=Sentinel, token=DefaultToken())
        main = get_paths(varray_with_attributes, varray_with_attributes._VArray__collection.path).main / (
            varray_with_attributes.id + adapter.file_ext
        )
        replace = mocker.spy(os, "replace")
        adapter.update_meta_custom_attributes(
            varray_with_attributes, {"custom_attribute": 0.7}, timeout=Sentinel, token=DefaultToken()
        )
        replace.assert_called_once()
        source, target = replace.call_args.args
        assert Path(target) == main
        assert Path(source).parent == main.parent
        assert not Path(source).exists()
        assert adapter.read_meta(varray_with_attributes)["custom_attributes"]["custom_attribute"] == 0.7

    @pytest.mark.parametrize("failing", ["write", "replace"])
    def test_varray_adapter_update_custom_attributes_keeps_the_file_when_the_write_fails(
        self, varray_with_attributes: VArray, mocker, failing: str
    ):
        """A failed update leaves the old metadata readable and no temporary file behind."""
        adapter: LocalVArrayAdapter = varray_with_attributes._adapter
        adapter.create(varray_with_attributes, timeout=Sentinel, token=DefaultToken())
        before = adapter.read_meta(varray_with_attributes)
        attributes = dict(varray_with_attributes.custom_attributes)
        main = get_paths(varray_with_attributes, varray_with_attributes._VArray__collection.path).main / (
            varray_with_attributes.id + adapter.file_ext
        )
        if failing == "write":
            mocker.patch("deker_local_adapters.varray_adapter.open", FailingWriteOpen(), create=True)
        else:
            mocker.patch.object(os, "replace", side_effect=OSError("disk is full"))
        with pytest.raises(OSError) as error:
            adapter.update_meta_custom_attributes(
                varray_with_attributes, {"custom_attribute": 0.7}, timeout=Sentinel, token=DefaultToken()
            )
        assert type(error.value) is OSError
        assert str(error.value) == "disk is full"
        assert adapter.read_meta(varray_with_attributes) == before
        assert varray_with_attributes.custom_attributes == attributes
        assert [path.name for path in main.parent.iterdir()] == [main.name]

    @pytest.mark.timeout(30)
    def test_varray_adapter_update_custom_attributes_leaves_the_temporary_file_of_the_next_writer(
        self, varray_with_attributes: VArray
    ):
        """Once the first writer has replaced the json file, the next one locks the new file and writes.

        The first writer is still in the update meanwhile; it must not touch the temporary file of the next one.
        """
        adapter: LocalVArrayAdapter = varray_with_attributes._adapter
        adapter.create(varray_with_attributes, timeout=Sentinel, token=DefaultToken())
        second = VArray._create_from_meta(
            varray_with_attributes._VArray__collection,
            adapter.read_meta(varray_with_attributes),
            varray_adapter=adapter,
            array_adapter=varray_with_attributes._VArray__array_adapter,
        )
        main = adapter._get_main_path_to_file(varray_with_attributes)
        update_first = FirstUpdate(adapter, varray_with_attributes)
        first = threading.Thread(target=update_first)
        probe = PausedAfterReplace(first, update_first.done)
        with mock.patch.object(os, "replace", probe):
            first.start()
            try:
                assert probe.first_replaced.wait(10)
                adapter.update_meta_custom_attributes(
                    second, {"custom_attribute": 0.2}, timeout=Sentinel, token=DefaultToken()
                )
            finally:
                probe.second_at_replace.set()
                first.join(10)
        assert update_first.errors == []
        assert adapter.read_meta(varray_with_attributes)["custom_attributes"]["custom_attribute"] == 0.2
        assert second.custom_attributes["custom_attribute"] == 0.2
        assert [path.name for path in main.parent.iterdir()] == [main.name]


class TestActions:
    def test_varray_adapter_clear(self, root_path, inserted_varray: VArray, ctx):
        """Tests clear method is not implemented.

        :param root_path: temporary collection root path
        :param inserted_varray: Pre created VArray.
        """
        varray_adapter = inserted_varray._adapter
        paths = get_paths(
            inserted_varray,
            root_path / ctx.config.collections_directory / inserted_varray.collection,
        )
        filename = paths.main / (str(inserted_varray.id) + varray_adapter.file_ext)
        assert filename.exists()
        with pytest.raises(NotImplementedError):
            varray_adapter.clear(
                inserted_varray,
                np.index_exp[:],
                timeout=Sentinel,
                background=False,
                _empty_trash=True,
                token=DefaultToken(),
            )

    def test_varray_adapter_read_data(self, root_path, inserted_varray: VArray, ctx):
        """Tests read data method is not implemented.

        :param root_path: temporary collection root path
        :param inserted_varray: Pre created VArray.
        """
        varray_adapter = inserted_varray._adapter
        paths = get_paths(
            inserted_varray,
            root_path / ctx.config.collections_directory / inserted_varray.collection,
        )
        filename = paths.main / (inserted_varray.id + varray_adapter.file_ext)
        assert filename.exists()
        with pytest.raises(NotImplementedError):
            assert varray_adapter.read_data(inserted_varray, np.index_exp[:], timeout=Sentinel, token=DefaultToken())

    def test_varray_adapter_update(self, root_path, inserted_varray: VArray, ctx):
        """Tests update method is not implemented.

        :param root_path: temporary collection root path
        :param inserted_varray: Pre created VArray.
        """
        varray_adapter = inserted_varray._adapter
        paths = get_paths(
            inserted_varray,
            root_path / ctx.config.collections_directory / inserted_varray.collection,
        )
        filename = paths.main / (inserted_varray.id + varray_adapter.file_ext)
        assert filename.exists()
        with pytest.raises(NotImplementedError):
            varray_adapter.update(inserted_varray, np.index_exp[:], None, timeout=Sentinel, token=DefaultToken())

    def test_varray_adapter_iter(self, varray_collection: Collection):
        varrays = [varray_collection.create() for _ in range(10)]
        metas = [json.loads(varray._create_meta()) for varray in varrays]
        adapter: LocalVArrayAdapter = varrays[0]._adapter
        inner_metas = [*adapter]
        assert len(inner_metas) == len(metas)
        assert all(inner_meta in metas for inner_meta in inner_metas)

    def test_array_adapter_doesnt_create_with_same_primary_attrs(
        self,
        varray_with_attributes: VArray,
        varray_collection_with_attributes: Collection,
    ):
        varray_adapter = varray_with_attributes._adapter
        array_adapter = varray_with_attributes._VArray__array_adapter
        varray_adapter.create(varray_with_attributes, timeout=Sentinel, token=DefaultToken())
        new_array = VArray(
            collection=varray_collection_with_attributes,
            adapter=varray_adapter,
            array_adapter=array_adapter,
            primary_attributes=varray_with_attributes.primary_attributes,
            custom_attributes=varray_with_attributes.custom_attributes,
        )
        with pytest.raises(DekerValidationError):
            assert varray_adapter.create(new_array, timeout=Sentinel, token=DefaultToken())


if __name__ == "__main__":
    pytest.main()


class TestVArrayAdapterCancellation:
    """The VArray adapter stops a cancelled operation before its file is started."""

    def test_create_with_a_cancelled_token_creates_no_file(self, varray: VArray):
        token = SimpleToken()
        token.cancel()
        with pytest.raises(TokenCancelledError):
            varray._adapter.create(varray, timeout=Sentinel, token=token)
        assert not varray._adapter._get_main_path_to_file(varray).exists()

    def test_update_of_the_attributes_with_a_cancelled_token_changes_nothing(self, inserted_varray: VArray):
        adapter = inserted_varray._adapter
        main_file = adapter._get_main_path_to_file(inserted_varray)
        before = main_file.read_bytes()
        token = SimpleToken()
        token.cancel()
        with pytest.raises(TokenCancelledError):
            adapter.update_meta_custom_attributes(inserted_varray, {}, timeout=Sentinel, token=token)
        assert main_file.read_bytes() == before

    @pytest.mark.parametrize("method", ["read_data", "update", "clear"])
    def test_data_methods_are_not_implemented(self, inserted_varray: VArray, method):
        args = (np.index_exp[:], 1.0) if method == "update" else (np.index_exp[:],)
        flags = {"background": False, "_empty_trash": True} if method == "clear" else {}
        with pytest.raises(NotImplementedError):
            getattr(inserted_varray._adapter, method)(
                inserted_varray, *args, timeout=Sentinel, token=DefaultToken(), **flags
            )


class TestVArrayAdapterOfAFileGone:
    """A json file that is gone is a VArray that does not exist; a broken json file stays its error."""

    @pytest.mark.parametrize("by_path", [False, True], ids=["by-varray", "by-path"])
    def test_read_meta_of_a_file_gone(self, inserted_varray: VArray, tmp_path: Path, by_path: bool):
        adapter = inserted_varray._adapter
        file = adapter._get_main_path_to_file(inserted_varray)
        file.rename(tmp_path / file.name)
        try:
            with pytest.raises(DekerInstanceNotExistsError) as error:
                adapter.read_meta(file if by_path else inserted_varray)
            assert str(error.value) == f"{file} doesn't exist"
        finally:
            (tmp_path / file.name).rename(file)

    def test_read_meta_of_a_broken_file_keeps_its_error(self, inserted_varray: VArray):
        """A file that is there but is not a json file is not a missing VArray (a guard)."""
        adapter = inserted_varray._adapter
        file = adapter._get_main_path_to_file(inserted_varray)
        content = file.read_bytes()
        file.write_text("{not json")
        try:
            with pytest.raises(DekerArrayError) as error:
                adapter.read_meta(inserted_varray)
            assert type(error.value) is DekerArrayError
            assert str(error.value).startswith(f"VArray metadata cannot be read from {file}: ")
        finally:
            file.write_bytes(content)

    @pytest.mark.parametrize("gone", ["before-the-lock", "after-the-lock"])
    def test_update_of_the_attributes_of_a_file_gone(
        self, inserted_varray_with_attributes: VArray, tmp_path: Path, mocker, gone: str
    ):
        """The json file is gone before the lock (the lock refuses) or once it is taken (the read refuses).

        Nothing is written and no json file comes back.
        """
        varray = inserted_varray_with_attributes
        adapter = varray._adapter
        file = adapter._get_main_path_to_file(varray)
        attributes = dict(varray.custom_attributes)
        if gone == "before-the-lock":
            file.rename(tmp_path / file.name)
        else:
            mocker.patch.object(
                adapter,
                "_get_main_path_to_file",
                side_effect=MovedAwayOnCall(adapter._get_main_path_to_file, tmp_path / file.name),
            )
        try:
            with pytest.raises(DekerInstanceNotExistsError) as error:
                adapter.update_meta_custom_attributes(
                    varray, {"custom_attribute": 0.9}, timeout=Sentinel, token=DefaultToken()
                )
            assert str(error.value) == f"{file} doesn't exist"
            assert varray.custom_attributes == attributes
            assert list(file.parent.iterdir()) == []
        finally:
            (tmp_path / file.name).rename(file)


class TestUpdateOfTheAttributesMeetsTheDeletion:
    """The deletion of a VArray takes no lock: it may come while its custom attributes are updated. The update then
    tells that the VArray does not exist and leaves no json file of it behind.
    """

    SCHEMA = VArraySchema(
        dimensions=[DimensionSchema(name="x", size=4)],
        dtype=float,
        vgrid=(2,),
        attributes=[
            AttributeSchema(name="k", dtype=int, primary=True),
            AttributeSchema(name="c", dtype=int, primary=False),
        ],
    )

    @pytest.mark.parametrize(
        ("module", "function"),
        [
            pytest.param("json", "loads", id="deleted-after-the-read"),
            pytest.param("os", "replace", id="deleted-before-the-replace"),
            pytest.param(None, None, id="not-deleted"),
        ],
    )
    def test_update_meets_the_deletion(
        self, own_client: Client, mocker: MockerFixture, module: str | None, function: str | None
    ):
        collection = own_client.create_collection("own", self.SCHEMA)
        varray = collection.create(primary_attributes={"k": 1}, custom_attributes={"c": 0})
        varray[:].update([1.0, 2.0, 3.0, 4.0])
        filename = varray._adapter._get_main_path_to_file(varray)
        trash = own_client._adapter.trash_resource
        if module is not None:
            other = collection.filter({"id": varray.id}).last()
            real = getattr(deker_local_adapters.varray_adapter, module)
            shim = DeletedOnTheCall(real, function, other)
            mocker.patch.object(deker_local_adapters.varray_adapter, module, shim)
            with pytest.raises(DekerInstanceNotExistsError) as error:
                varray.update_custom_attributes({"c": 5})
            assert str(error.value) == f"{filename} doesn't exist"
            assert shim.deleted
            assert varray.custom_attributes == {"c": 0}
            mocker.stopall()
            files = sorted(
                str(path.relative_to(collection.path)) for path in collection.path.rglob("*") if path.is_file()
            )
            assert files == ["own.json"]  # no json file of the VArray comes back, no temporary file is left
            assert collection.varrays.filter({"id": varray.id}).last() is None
            assert collection.varrays.filter({"k": 1}).last() is None
        else:
            varray.update_custom_attributes({"c": 5})
            assert varray.custom_attributes == {"c": 5}
            assert collection.varrays.filter({"id": varray.id}).last().custom_attributes == {"c": 5}
            assert collection.varrays.filter({"k": 1}).last().id == varray.id
            assert json.loads(filename.read_text())["custom_attributes"] == {"c": 5}
        own_client.empty_trash()
        assert list(trash.iterdir()) == []


VARRAY_METHODS = [
    ("create", lambda adapter, varray: adapter.create(varray, timeout=Sentinel, token=DefaultToken()), False),
    (
        "read_data",
        lambda adapter, varray: adapter.read_data(varray, np.index_exp[:], timeout=Sentinel, token=DefaultToken()),
        False,
    ),
    (
        "update",
        lambda adapter, varray: adapter.update(varray, np.index_exp[:], 1.0, timeout=Sentinel, token=DefaultToken()),
        False,
    ),
    ("read_meta", lambda adapter, varray: adapter.read_meta(varray), False),
    (
        "update_meta_custom_attributes",
        lambda adapter, varray: adapter.update_meta_custom_attributes(
            varray, {}, timeout=Sentinel, token=DefaultToken()
        ),
        False,
    ),
    (
        "clear",
        lambda adapter, varray: adapter.clear(
            varray, np.index_exp[:], timeout=Sentinel, background=False, _empty_trash=True, token=DefaultToken()
        ),
        True,
    ),
    (
        "delete",
        lambda adapter, varray: adapter.delete(varray, background=False, _empty_trash=True, token=DefaultToken()),
        True,
    ),
    (
        "delete_main_file",
        lambda adapter, varray: adapter.delete_main_file(varray, background=False, _empty_trash=True),
        True,
    ),
]


class TestVArrayAdapterChecksTheStorage:
    """Every operation checks the collections directory of the storage first; the clearing and the deletions check
    the trash too.
    """

    @pytest.mark.parametrize(("call", "trash", "missing"), entry_cases(VARRAY_METHODS))
    def test_storage_is_checked_at_the_entry(
        self, own_client: Client, varray_schema: VArraySchema, tmp_path: Path, call, trash: bool, missing: str | None
    ):
        varray = own_client.create_collection("own", varray_schema).create()
        check_entry(lambda: call(varray._adapter, varray), tmp_path / "storage", trash, missing)


STORAGE_GONE = [pytest.param(True, id="collections gone"), pytest.param(False, id="file gone")]


class TestNotFoundTellsAMissingStorageFromAMissingFile:
    """Every place of the VArray adapter that does not find a file tells a missing collections directory of the
    storage (critical) from a missing file (the answer as before).
    """

    @pytest.fixture
    def varray(self, own_client: Client, varray_schema: VArraySchema) -> VArray:
        """A VArray of a storage of the test's own.

        :param own_client: client of the storage
        :param varray_schema: schema of the collection
        """
        return own_client.create_collection("own", varray_schema).create()

    @pytest.mark.parametrize("storage_gone", STORAGE_GONE)
    def test_json_file_not_found_by_the_read(self, varray: VArray, storage_gone: bool):
        adapter = varray._adapter
        missing = Missing(adapter.collection_path.parent, storage_gone)
        filename = adapter._get_main_path_to_file(varray)
        os.remove(filename)
        missing.take_away()
        check_not_found(lambda: adapter.read_meta(filename), missing, f"{filename} doesn't exist")

    @pytest.mark.parametrize("storage_gone", STORAGE_GONE)
    def test_json_file_held_but_not_found_by_the_update(
        self, varray: VArray, storage_gone: bool, mocker: MockerFixture
    ):
        adapter = varray._adapter
        missing = Missing(adapter.collection_path.parent, storage_gone)
        filename = adapter._get_main_path_to_file(varray)
        mocker.patch("deker_local_adapters.varray_adapter.open", create=True, side_effect=missing)
        check_not_found(
            lambda: adapter.update_meta_custom_attributes(varray, {}, timeout=Sentinel, token=DefaultToken()),
            missing,
            f"{filename} doesn't exist",
        )

    @pytest.mark.parametrize("storage_gone", STORAGE_GONE)
    def test_directory_of_the_temporary_file_not_found_by_the_update(
        self, varray: VArray, storage_gone: bool, mocker: MockerFixture
    ):
        """The json file is read, then its directory is gone: the VArray is deleted, or the storage is lost."""
        adapter = varray._adapter
        missing = Missing(adapter.collection_path.parent, storage_gone)
        filename = adapter._get_main_path_to_file(varray)
        opening = FailOnTheSecondOpen(missing)
        mocker.patch("deker_local_adapters.varray_adapter.open", create=True, side_effect=opening)
        check_not_found(
            lambda: adapter.update_meta_custom_attributes(varray, {}, timeout=Sentinel, token=DefaultToken()),
            missing,
            f"{filename} doesn't exist",
        )
        assert opening.calls == 2
        if filename.parent.is_dir():  # gone with the collections directory otherwise
            assert [path.name for path in filename.parent.iterdir() if is_temporary_path(path)] == []

    @pytest.mark.parametrize("storage_gone", STORAGE_GONE)
    def test_symlink_not_found_after_the_replace_by_the_update(
        self, own_client: Client, varray: VArray, storage_gone: bool, mocker: MockerFixture
    ):
        """The VArray is deleted while its json file is replaced: the file goes to the trash after it, the update tells
        that the VArray does not exist; the loss of the storage is critical.
        """
        adapter = varray._adapter
        missing = Missing(adapter.collection_path.parent, storage_gone)
        filename = adapter._get_main_path_to_file(varray)
        symlink = get_paths(varray, adapter.collection_path).symlink / (varray.id + adapter.file_ext)
        mocker.patch.object(deker_local_adapters.varray_adapter, "os", SymlinkGoneAfterTheReplace(symlink, missing))
        check_not_found(
            lambda: adapter.update_meta_custom_attributes(varray, {}, timeout=Sentinel, token=DefaultToken()),
            missing,
            f"{filename} doesn't exist",
        )
        trash = own_client._adapter.trash_resource
        if not storage_gone:
            assert not filename.exists()
            (moved,) = trash.iterdir()
            assert json.loads(moved.read_text())["id"] == varray.id
            own_client.empty_trash()
        assert list(trash.iterdir()) == []

    def test_collection_gone_after_the_replace_by_the_update(
        self, varray: VArray, tmp_path: Path, mocker: MockerFixture
    ):
        """The collection is deleted while the json file is replaced: the update tells that the collection is gone."""
        adapter = varray._adapter
        collection = adapter.collection_path
        stand = CollectionGoneAfterTheReplace(collection, tmp_path / "away")
        mocker.patch.object(deker_local_adapters.varray_adapter, "os", stand)
        with pytest.raises(DekerCollectionNotExistsError) as error:
            adapter.update_meta_custom_attributes(varray, {}, timeout=Sentinel, token=DefaultToken())
        assert type(error.value) is DekerCollectionNotExistsError
        assert str(error.value) == f"Collection {collection.name} does not exist at this storage"
        assert not collection.exists()
        assert (tmp_path / "away").is_dir()
