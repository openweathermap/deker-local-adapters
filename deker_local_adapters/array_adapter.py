# deker-local-adapters - local filesystem HDF5 storage for deker
# Copyright (C) 2023-2026  Openweather Ltd.
#
# This program is free software: you can redistribute it and/or modify
# it under the terms of the GNU General Public License as published by
# the Free Software Foundation, either version 3 of the License, or
# (at your option) any later version.
#
# This program is distributed in the hope that it will be useful,
# but WITHOUT ANY WARRANTY; without even the implied warranty of
# MERCHANTABILITY or FITNESS FOR A PARTICULAR PURPOSE.  See the
# GNU General Public License for more details.
#
# You should have received a copy of the GNU General Public License
# along with this program.  If not, see <https://www.gnu.org/licenses/>.

import json
import os

from collections.abc import Generator
from functools import partial
from pathlib import Path
from time import sleep
from typing import TYPE_CHECKING, Optional

from cantok import AbstractToken, TimeoutToken
from deker.ABC.base_adapters import BaseArrayAdapter
from deker.arrays import Array
from deker.ctx import CTX
from deker.errors import DekerArrayError, DekerInstanceNotExistsError, DekerLockError
from deker.locks import ClearingArrayLock, ReadArrayLock, WaitingReadArrayLock, WriteArrayLock
from deker.schemas import AttributeSchema
from deker.tools import get_main_path, get_symlink_path
from deker.tools.attributes import make_ordered_dict
from deker.tools.decorators import check_ctx_state
from deker.tools.path import check_storage_directory, get_temporary_path, raise_not_found
from deker.types import ArrayMeta, Data, Numeric, Slice
from deker_tools.cancel import check, mark_started, write_token
from deker_tools.slices import create_shape_from_slice
from deker_tools.typings import Sentinel, SentinelType, is_sentinel
from numpy import ndarray

from deker_local_adapters.collection_adapter import CheckStorage, check_walk_error, link_to_trash
from deker_local_adapters.mixin import LocalAdapterMixin
from deker_local_adapters.storage_adapters.hdf5.hdf5_storage_adapter import covers_whole_array

if TYPE_CHECKING:
    from concurrent.futures import ThreadPoolExecutor

    from deker.ABC import BaseStorageAdapter
    from deker.ABC.base_collection import BaseCollectionOptions
    from deker.collection import Collection


class LocalArrayAdapter(LocalAdapterMixin[Array], BaseArrayAdapter[Path]):
    """Adapter of the ``Arrays`` of a collection on the local disk.

    An ``Array`` is a main file in the data directory, named by its id, and a symlink to it in the symlinks
    directory, placed by its primary attributes. The reads hold a shared lock on the main file, the writes,
    the clears and the attribute updates an exclusive one; the deletion takes no lock, and its lookup reads the
    metadata without the lock too (``_read_meta_for_deletion``).
    """

    META_READ_RETRY_INTERVAL = 0.01  # seconds between the reads of the metadata for a deletion: a write is short

    def __init__(
        self,
        collection_path: Path,
        ctx: "CTX",
        storage_adapter: type["BaseStorageAdapter"],
        executor: "ThreadPoolExecutor",
        collection_options: Optional["BaseCollectionOptions"] = None,
    ) -> None:
        """LocalArrayAdapter constructor.

        :param collection_path: directory of the collection
        :param ctx: context of the client
        :param storage_adapter: type of the adapter of the files
        :param executor: thread pool the Arrays of a VArray are processed in
        :param collection_options: chunking and compression options of the collection
        """
        self.collection_options = collection_options
        self.data_dir = ctx.config.array_data_directory
        self.symlinks_dir = ctx.config.array_symlinks_directory
        self.file_ext = storage_adapter.file_ext
        self.collection_path = collection_path
        self.dirs = (self.data_dir, self.symlinks_dir)
        super().__init__(collection_path, ctx, executor, storage_adapter)

    def _get_symlink_filename(
        self,
        vid: str,
        vpos: tuple[int, ...],
        array_primary_attributes_schema: tuple[AttributeSchema, ...],
    ) -> Path | None:
        """Find the symlink of the Array of a VArray at a position.

        :param vid: id of the VArray
        :param vpos: ``v_position`` of the Array in the ``vgrid``
        :param array_primary_attributes_schema: schemas of the primary attributes of the Arrays
        :returns: the symlink, ``None`` if there is no Array at the position
        """
        sympath_to_dir = get_symlink_path(
            self.collection_path / self.symlinks_dir,
            array_primary_attributes_schema,
            {"vid": vid, "v_position": vpos},
        )
        try:
            files = [file for file in sympath_to_dir.iterdir() if file.is_file() and file.name.endswith(self.file_ext)]
            if files:
                # just one file is expected inside the list
                return files[0]
        except FileNotFoundError:
            check_storage_directory(self.collection_path.parent)
            return None

    def _varray_symlink(self, array: Array, vid: str) -> Path:
        """Find the symlink of the VArray of an Array by the primary attributes in the json file of the VArray.

        :param array: Array of a VArray
        :param vid: id of the VArray of the Array
        :returns: path of the symlink of the VArray
        :raises DekerInstanceNotExistsError: if the json file of the VArray does not exist
        :raises DekerArrayError: if the collection of the Array has no VArrays (a guard)
        """
        directory = get_main_path(vid, self.collection_path / self.ctx.config.varray_data_directory)
        try:
            with open(directory / f"{vid}.json", encoding="utf-8") as f:
                meta = json.load(f)
        except FileNotFoundError:
            check_storage_directory(self.collection_path.parent)
            raise DekerInstanceNotExistsError(f"VArray with id={vid} doesn't exist") from None
        schema = array._collection.varray_schema
        if schema is None:  # pragma: no cover  # guard: an Array with a VArray is in a collection of VArrays
            raise DekerArrayError(f"Collection {array._collection.name} has no VArrays")
        primary_attributes, _ = make_ordered_dict(
            meta["primary_attributes"], meta["custom_attributes"], schema.attributes or ()
        )
        symlinks = self.collection_path / self.ctx.config.varray_symlinks_directory
        return get_symlink_path(symlinks, schema.primary_attributes, primary_attributes) / f"{vid}.json"

    @check_ctx_state
    @CheckStorage()
    def create(self, array: Array, *, timeout: int | SentinelType, token: AbstractToken) -> Array:
        """Create a new array on disk storage.

        :param array: Array instance
        :param timeout: seconds to wait for the symlink directory of the primary attributes, as the call gave them;
          ``Sentinel`` -
          ``write_lock_timeout`` of the client
        :param token: token of the write operation
        :returns: the same instance, once its files are created
        :raises DekerArrayAlreadyExistsError: if an array with the same primary attributes or the same id exists
        :raises DekerInstanceNotExistsError: if its VArray does not exist, or the VArray is deleted or the collection
          cleared meanwhile; what was created is removed
        :raises DekerCollectionNotExistsError: if the collection is deleted meanwhile; what was created is removed
        """
        check(token)
        # an Array of a VArray is created only while the VArray exists, its symlink is checked after the creation
        vid = array._vid
        checked = (self._varray_symlink(array, vid),) if vid else ()
        return self._create_on_disk(array, timeout=timeout, token=token, checked=checked)

    def _create_main_file(self, array: Array, main_filename: Path) -> None:
        """Create the hdf5 file of an Array with its metadata.

        :param array: Array instance
        :param main_filename: path to the hdf5 file
        :raises FileExistsError: if the file already exists
        """
        self.storage_adapter.create(main_filename, array.shape, array._create_meta())

    @check_ctx_state
    @CheckStorage()
    @ReadArrayLock()
    def read_data(
        self, array: Array, bounds: Slice, *, timeout: int | SentinelType, token: AbstractToken
    ) -> Numeric | ndarray:
        """Read data from the existing array, holding its file shared.

        The data read are not returned if the read was cancelled while the file was read.

        :param array: Array instance
        :param bounds: array bounds to read
        :param timeout: seconds of the read as the call gave them; taken for the common signature of the adapters
          and not used here: the read lock of the method (``ReadArrayLock``) does not wait, a writer refuses it at
          once, and the limit of the read comes with the token
        :param token: token of the read operation
        :returns: data within the bounds; a scalar for a single cell
        :raises DekerLockError: if a writer holds the file
        :raises DekerInstanceNotExistsError: if the file is gone
        :raises DekerCollectionNotExistsError: if the collection is deleted
        """
        check(token)
        filename = self._get_main_path_to_file(array)
        try:
            data = self.storage_adapter.read_data(filename, array.shape, bounds, array.fill_value, array.dtype)
        except FileNotFoundError:
            raise_not_found(filename, self.collection_path.parent)
        check(token)
        return data

    @check_ctx_state
    @CheckStorage()
    @ReadArrayLock()
    def read_meta(self, array: Array | Path) -> ArrayMeta:
        """Read array metadata, holding its file shared.

        :param array: Array instance or the path to its main file
        :returns: array metadata
        :raises DekerLockError: if a writer holds the file
        :raises DekerInstanceNotExistsError: if the file is gone
        :raises DekerCollectionNotExistsError: if the collection is deleted
        """
        filename = array if isinstance(array, Path) else self._get_main_path_to_file(array)

        try:
            result = self.storage_adapter.read_meta(filename)
        except FileNotFoundError:
            raise_not_found(filename, self.collection_path.parent)
        return result

    def _try_read_meta(self, path: Path) -> ArrayMeta | SentinelType:
        """Read the metadata of the main file once, without any lock.

        :param path: path to the main file
        :returns: the metadata; ``Sentinel`` if a writer is changing the file: it does not open (``OSError``), has
          no ``meta`` dataset while the custom attributes are replaced, or holds a cut JSON
        :raises DekerInstanceNotExistsError: if the file is gone
        :raises DekerCollectionNotExistsError: if the collection is deleted
        """
        try:
            return self.storage_adapter.read_meta(path)
        except FileNotFoundError:
            raise_not_found(path, self.collection_path.parent)
        except (OSError, DekerArrayError, ValueError):
            return Sentinel

    def _read_meta_for_deletion(self, path: Path) -> ArrayMeta:
        """Read the metadata of the main file without its lock, again while a writer changes the file.

        Only the lookup of an Array for its deletion reads so (``get_by_id`` and ``get_by_primary_attributes`` with
        ``for_deletion``): the deletion takes no lock and does not care whether the file is whole. Every other
        operation reads the metadata under the shared lock (``read_meta``), which a writer refuses at once. A writer
        never makes this read return wrong metadata, it makes it fail for a moment: the read is tried again every
        ``META_READ_RETRY_INTERVAL`` seconds for ``write_lock_timeout`` of the client (the lookup has no timeout of
        its own), as long as the cancellation scope of the call is not cancelled. When the time is over, the file is
        read once more under the shared lock (``read_meta``), which does not wait: a writer refuses it - the Array is
        locked; nobody holds the file - it is broken, and the error of its read goes out.

        :param path: path to the main file
        :returns: array metadata
        :raises DekerLockError: if a writer still holds the file once ``write_lock_timeout`` of the client is over
        :raises DekerInstanceNotExistsError: if the file is gone
        :raises DekerCollectionNotExistsError: if the collection is deleted
        :raises TokenCancelledError: if the cancellation scope is cancelled while the read is tried again
        :raises DekerArrayError: if nobody writes the file and it has no ``meta`` dataset; any other error of the
          read of a broken file goes out as the storage adapter raises it
        """
        token = write_token()
        deadline = TimeoutToken(self.ctx.config.write_lock_timeout)
        meta = self._try_read_meta(path)
        while is_sentinel(meta):
            if deadline.cancelled:
                try:
                    return self.read_meta(path)
                except DekerLockError:
                    array_id = path.name.removesuffix(self.file_ext)
                    raise DekerLockError(
                        f"Array {array_id} is locked by a writer, its metadata cannot be read for the deletion"
                    ) from None
            check(token)
            sleep(self.META_READ_RETRY_INTERVAL)
            meta = self._try_read_meta(path)
        return meta

    @check_ctx_state
    @CheckStorage()
    @WriteArrayLock()
    def update(
        self, array: Array, bounds: Slice, data: Data, *, timeout: int | SentinelType, token: AbstractToken
    ) -> None:
        """Update data in the existing array, holding its file exclusively.

        :param array: Array instance
        :param bounds: array bounds to be updated
        :param data: new data of the shape of the bounds, or a number that fills them
        :param timeout: seconds to wait for the lock of the file as the call gave them; ``Sentinel`` -
          ``write_lock_timeout`` of the client. Read by the lock decorator of the method (``WriteArrayLock``), not
          by its body: the lock waits for the readers and the writer of the file no longer than that
        :param token: token of the write operation
        :raises DekerArrayError: if the data is ``None``
        :raises DekerArrayTypeError: if the data does not fit the dtype of the array
        :raises DekerIndexError: if the data does not fit the shape of the bounds
        :raises DekerLockError: if the file is not released within the write lock timeout
        :raises DekerInstanceNotExistsError: if the file is gone
        :raises DekerCollectionNotExistsError: if the collection is deleted
        """
        check(token)
        filename = self._get_main_path_to_file(array)

        if data is None:
            raise DekerArrayError("Updating data shall not be None")
        data = self._process_data(array.dtype, array.shape, data, bounds)
        mark_started(token)
        try:
            self.storage_adapter.update_data(
                filename,
                bounds,
                data,
                array.dtype,
                array.shape,
                array.fill_value,
                self.collection_options,
            )
        except FileNotFoundError:
            raise_not_found(filename, self.collection_path.parent)

    @check_ctx_state
    @CheckStorage()
    @WriteArrayLock()
    def update_meta_custom_attributes(
        self, array: Array, attributes: dict, *, timeout: int | SentinelType, token: AbstractToken
    ) -> None:
        """Replace the custom attributes in the file of the array, holding it exclusively, and in the object.

        :param array: Array instance
        :param attributes: new custom attributes
        :param timeout: seconds to wait for the lock of the file as the call gave them; ``Sentinel`` -
          ``write_lock_timeout`` of the client. Read by the lock decorator of the method (``WriteArrayLock``), not
          by its body: the lock waits for the readers and the writer of the file no longer than that
        :param token: token of the write operation
        :raises DekerLockError: if the file is not released within the write lock timeout
        :raises DekerInstanceNotExistsError: if the file is gone
        :raises DekerCollectionNotExistsError: if the collection is deleted
        """
        check(token)
        filename = self._get_main_path_to_file(array)

        mark_started(token)
        try:
            array.custom_attributes = self.storage_adapter.update_meta_custom_attributes(
                filename,
                attributes,
            )
        except FileNotFoundError:
            raise_not_found(filename, self.collection_path.parent)
        except Exception as e:
            self.logger.exception(e)
            raise e

    def _discard_new_file(self, temporary: Path) -> None:
        """Remove the new file of a full clearing that did not replace the main file, with the empty directories above.

        :param temporary: the new file
        """
        temporary.unlink(missing_ok=True)
        self._remove_empty_parents(temporary)

    @ClearingArrayLock()
    @WaitingReadArrayLock()
    def _clear_whole(self, array: Array, *, timeout: int | SentinelType, token: AbstractToken) -> None:
        """Put an empty file in place of the main file of the Array, the old file going to the trash by a hard link.

        Holds the directory of the main file exclusively (another full clearing waits) and the main file shared (the
        writer is waited for, the readers are not). The metadata of the new file are read from the old file, the new
        file is created next to it (``get_temporary_path``), the old file is linked into the trash, and the
        new file replaces it: the path never misses a file, the readers of the old file read it to its end. A failure
        before the replacement removes the new file and leaves the old one in place. A deletion of the Array meanwhile
        is found by its missing symlink (the deletion moves the symlink first): the new file follows the Array to the
        trash.

        :param array: Array instance
        :param timeout: seconds to wait for each lock as the call gave them; read by the lock decorators of the method
          (``ClearingArrayLock``, ``WaitingReadArrayLock``), not by its body
        :param token: token of the write operation
        :raises DekerLockError: if another full clearing or the writer does not release the Array within the timeout
        :raises DekerInstanceNotExistsError: if the Array is deleted, also while it is cleared
        :raises DekerCollectionNotExistsError: if the collection is deleted
        """
        check(token)
        filename = self._get_main_path_to_file(array)
        temporary = get_temporary_path(filename)
        collections = self.collection_path.parent
        mark_started(token)
        try:
            meta = self.storage_adapter.read_meta(filename)
            self.storage_adapter.create(temporary, array.shape, dict(meta))
            link_to_trash(filename, self.trash_resource, collections)
            os.replace(temporary, filename)
        except FileNotFoundError:
            self._discard_new_file(temporary)
            raise_not_found(filename, collections)
        except BaseException:
            self._discard_new_file(temporary)
            raise
        if not os.path.lexists(self._get_symlink_to_file(array)):
            self._move_to_trash(filename)  # deleted meanwhile: the new file follows the Array to the trash
            raise_not_found(filename, collections)

    @WriteArrayLock()
    def _clear_part(self, array: Array, bounds: Slice, *, timeout: int | SentinelType, token: AbstractToken) -> None:
        """Set the cells within the bounds to the fill value in the file, holding it exclusively.

        :param array: Array instance
        :param bounds: array bounds to clear
        :param timeout: seconds to wait for the lock of the file as the call gave them; ``Sentinel`` -
          ``write_lock_timeout`` of the client. Read by the lock decorator of the method (``WriteArrayLock``), not
          by its body: the lock waits for the readers and the writer of the file no longer than that
        :param token: token of the write operation
        :raises DekerLockError: if the file is not released within the write lock timeout
        :raises DekerInstanceNotExistsError: if the file is gone
        :raises DekerCollectionNotExistsError: if the collection is deleted
        """
        check(token)
        filename = self._get_main_path_to_file(array)
        mark_started(token)
        try:
            self.storage_adapter.clear_data(
                filename,
                array.shape,
                bounds,
                array.fill_value,
            )
        except FileNotFoundError:
            raise_not_found(filename, self.collection_path.parent)

    @check_ctx_state
    @CheckStorage(trash=True)
    def clear(
        self,
        array: Array,
        bounds: Slice,
        *,
        timeout: int | SentinelType,
        background: bool,
        _empty_trash: bool,
        token: AbstractToken,
    ) -> None:
        """Set the cells within the bounds to the fill value: every cell by an empty file in place of the file.

        The way is chosen before any lock is taken, by the number of the cells of the bounds (the criterion of the
        storage adapter, ``covers_whole_array``): every cell is cleared by ``_clear_whole``, which waits for the writer
        and for another full clearing, never for the readers; a part by ``_clear_part``, which waits for everybody.
        Only the full clearing puts something in the trash, so only it empties the trash afterwards, out of its locks.

        :param array: Array instance
        :param bounds: array bounds to clear
        :param timeout: seconds to wait for each lock as the call gave them; ``Sentinel`` - ``write_lock_timeout`` of
          the client. Read by the lock decorators of ``_clear_whole`` and ``_clear_part``, not by this method
        :param background: empty the trash in a daemon thread and return at once; the clearing of a part does not
          read it
        :param _empty_trash: empty the trash after the full clearing; ``False`` - leave the old file in the trash. The
          clearing of a part does not read it
        :param token: token of the write operation
        :raises DekerLockError: if the file is not released within the timeout
        :raises DekerInstanceNotExistsError: if the Array is deleted, also while it is cleared
        :raises DekerCollectionNotExistsError: if the collection is deleted
        :raises DekerTrashError: if something in the trash is not removed; not with ``background``
        """
        check(token)
        if covers_whole_array(array.shape, create_shape_from_slice(array.shape, bounds)):
            self._clear_whole(array, timeout=timeout, token=token)
            if _empty_trash:
                self.empty_trash(background=background)
            return
        self._clear_part(array, bounds, timeout=timeout, token=token)

    @check_ctx_state
    @CheckStorage()
    def _adapter_iter(self, vid: str) -> Generator[Path, None, None]:
        """Iterate over all the Arrays symlinks in VArray.

        :param vid: Array vid attribute value
        :yields: paths to the Arrays symlinks; nothing if the VArray has none, unless the collections directory of the
          storage is gone: ``DekerCriticalError``
        """
        root_path = self.collection_path / self.symlinks_dir / vid
        for root, _, files in os.walk(root_path, onerror=partial(check_walk_error, self.collection_path.parent)):
            for file in files:
                if file.endswith(self.file_ext):
                    symlink = Path(os.path.join(root, file))
                    yield symlink

    @check_ctx_state
    @CheckStorage(trash=True)
    def delete_all_by_vid(self, vid: str, collection: "Collection", *, token: AbstractToken) -> None:
        """Move every Array of a VArray to the trash, one after another, taking no lock; the trash is not emptied.

        The Arrays are found by their symlinks in the directory of the VArray id and by the targets of the symlinks,
        without reading their metadata. Once one Array is started, every Array is moved whatever happens to the token:
        the deletion of a VArray is cancelled only before any of its files is touched.

        :param vid: VArray id
        :param collection: taken for the common signature of the adapters and not used here: the Arrays are found by
          their symlinks
        :param token: token of the write operation
        """
        check(token)
        mark_started(token)
        try:
            for symlink in list(self._adapter_iter(vid)):
                self._delete(symlink)
        except Exception as e:
            self.logger.exception(e)
            raise e
