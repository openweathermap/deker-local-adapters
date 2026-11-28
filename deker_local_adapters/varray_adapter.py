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

from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

from cantok import AbstractToken
from deker.ABC import BaseStorageAdapter
from deker.ABC.base_adapters import BaseVArrayAdapter
from deker.arrays import VArray
from deker.ctx import CTX
from deker.errors import DekerArrayError, DekerInstanceNotExistsError
from deker.locks import UpdateMetaAttributeLock
from deker.tools import get_paths
from deker.tools.decorators import check_ctx_state
from deker.tools.path import check_storage_directory
from deker.types import ArrayMeta, Data, Numeric, Slice
from deker_tools.cancel import check, mark_started
from deker_tools.typings import SentinelType
from numpy import ndarray

from deker_local_adapters.collection_adapter import CheckStorage
from deker_local_adapters.mixin import LocalAdapterMixin


class LocalVArrayAdapter(LocalAdapterMixin[VArray], BaseVArrayAdapter[Path]):
    """Adapter of the ``VArrays`` of a collection on the local disk.

    A ``VArray`` is a json file with its metadata in the data directory, named by its id, and a symlink to it
    in the symlinks directory, placed by its primary attributes. It holds no data: the data live in its
    ``Arrays``, which a ``VSubset`` reads and writes through the ``Arrays`` adapter.
    """

    def __init__(
        self,
        collection_path: Path,
        ctx: "CTX",
        storage_adapter: type["BaseStorageAdapter"],
        executor: ThreadPoolExecutor,
    ) -> None:
        """LocalVArrayAdapter constructor.

        :param collection_path: directory of the collection
        :param ctx: context of the client
        :param storage_adapter: type of the adapter of the files of the Arrays
        :param executor: thread pool the Arrays of a VArray are processed in
        """
        self.data_dir = ctx.config.varray_data_directory
        self.symlinks_dir = ctx.config.varray_symlinks_directory
        self.file_ext = ".json"
        self.collection_path = collection_path
        self.dirs = (self.data_dir, self.symlinks_dir)
        super().__init__(collection_path, ctx, executor, storage_adapter)

    @check_ctx_state
    @CheckStorage()
    def read_data(
        self, array: "VArray", bounds: Slice, *, timeout: int | SentinelType, token: AbstractToken
    ) -> Numeric | ndarray:
        """Not implemented: a VArray holds no data, a VSubset reads its Arrays.

        :param array: VArray instance
        :param bounds: bounds to read
        :param timeout: timeout of the read; taken for the common signature of the adapters and not used: the
          method only raises
        :param token: token of the read
        :returns: nothing, the call never returns
        :raises NotImplementedError: always
        """
        raise NotImplementedError

    @check_ctx_state
    @CheckStorage()
    def update(
        self, array: "VArray", bounds: Slice, data: Data, *, timeout: int | SentinelType, token: AbstractToken
    ) -> None:
        """Not implemented: a VArray holds no data, a VSubset writes its Arrays.

        :param array: VArray instance
        :param bounds: bounds to update
        :param data: new data
        :param timeout: timeout of the write; taken for the common signature of the adapters and not used: the
          method only raises
        :param token: token of the write
        :raises NotImplementedError: always
        """
        raise NotImplementedError

    @check_ctx_state
    @CheckStorage(trash=True)
    def clear(self, array: "VArray", bounds: Slice, *, timeout: int | SentinelType, token: AbstractToken) -> None:
        """Not implemented: a VArray holds no data, a VSubset clears its Arrays.

        :param array: VArray instance
        :param bounds: bounds to clear
        :param timeout: timeout of the write; taken for the common signature of the adapters and not used: the
          method only raises
        :param token: token of the write
        :raises NotImplementedError: always
        """
        raise NotImplementedError

    @check_ctx_state
    @CheckStorage()
    def create(self, array: VArray, *, timeout: int | SentinelType, token: AbstractToken) -> VArray:
        """Create a new virtual array on disk storage.

        :param array: VArray instance
        :param timeout: seconds to wait for the symlink directory of the primary attributes, as the call gave them;
          ``Sentinel`` -
          ``write_lock_timeout`` of the client
        :param token: token of the write operation
        :returns: the same instance, once its files are created
        :raises DekerArrayError: if the varray file already exists
        :raises DekerValidationError: if a varray with the same primary attributes exists
        """
        check(token)
        return self._create_on_disk(array, timeout=timeout, token=token)

    def _create_main_file(self, array: VArray, main_filename: Path) -> None:
        """Create the json file of a VArray with its metadata.

        :param array: VArray instance
        :param main_filename: path to the json file
        :raises FileExistsError: if the file already exists
        """
        with open(main_filename, "x", encoding="utf-8") as f:
            f.write(array._create_meta())

    def _get_symlink_to_file(self, array: VArray) -> Path:
        """Get the path of the symlink of the VArray.

        :param array: VArray instance
        :returns: path of the symlink
        """
        return get_paths(array, self.collection_path).symlink / (array.id + self.file_ext)

    @check_ctx_state
    @CheckStorage(trash=True)
    def delete(self, array: VArray, *, background: bool, _empty_trash: bool, token: AbstractToken) -> None:
        """Move the symlink of the VArray to the trash, taking no lock; then empty the trash if asked.

        Without its symlink the VArray is not found by its attributes and the creators of its Arrays see it gone. Its
        Arrays follow, its json file goes last, by ``delete_main_file``.

        :param array: VArray instance
        :param background: empty the trash in a daemon thread and return at once
        :param _empty_trash: empty the trash after the move; ``False`` - only move
        :param token: token of the write operation
        """
        check(token)
        mark_started(token)
        self._move_to_trash(self._get_symlink_to_file(array))
        if _empty_trash:
            self.empty_trash(background=background)

    @check_ctx_state
    @CheckStorage(trash=True)
    def delete_main_file(self, array: VArray, *, background: bool, _empty_trash: bool) -> None:
        """Move the json file of the VArray to the trash, the last step of its deletion; then empty the trash if asked.

        :param array: VArray instance
        :param background: empty the trash in a daemon thread and return at once
        :param _empty_trash: empty the trash after the move; ``False`` - only move
        """
        self._move_to_trash(get_paths(array, self.collection_path).main / (array.id + self.file_ext))
        if _empty_trash:
            self.empty_trash(background=background)

    @check_ctx_state
    @CheckStorage()
    def read_meta(self, array: VArray | Path) -> ArrayMeta:
        """Read VArray metadata from its json file.

        :param array: VArray instance or the path to its main file
        :returns: VArray metadata
        :raises DekerInstanceNotExistsError: if the file is gone
        :raises DekerArrayError: if the file is not a json
        """
        filename = array if isinstance(array, Path) else self._get_main_path_to_file(array)
        try:
            with open(filename, encoding="utf-8") as f:
                data = f.read()
                meta = json.loads(data)
                return meta
        except FileNotFoundError:
            check_storage_directory(self.collection_path.parent)
            raise DekerInstanceNotExistsError(f"{filename} doesn't exist") from None
        except Exception as e:
            raise DekerArrayError(f"VArray metadata cannot be read from {filename}: {e}")

    @check_ctx_state
    @CheckStorage()
    @UpdateMetaAttributeLock()
    def update_meta_custom_attributes(
        self, array: VArray, attributes: dict, *, timeout: int | SentinelType, token: AbstractToken
    ) -> None:
        """Replace the custom attributes in the json file of the VArray, holding it exclusively, and in the object.

        The new metadata is written to a temporary file next to the json file and moved over it in one step,
        so a reader never meets a half-written file. The lock is on the file, not on its directory: the update
        does not wait for the creation of the Arrays of the VArray. The deletion of the VArray takes no lock: one that
        comes meanwhile is found by the missing directory of the temporary file, or by the missing symlink of the
        VArray once the file is replaced; the replaced file then follows the VArray to the trash.

        :param array: VArray instance
        :param attributes: new custom attributes
        :param timeout: seconds to wait for the lock of the file as the call gave them; ``Sentinel`` -
          ``write_lock_timeout`` of the client. Read by the lock decorator of the method (``UpdateMetaAttributeLock``),
          not by its body: the lock waits for the file no longer than that
        :param token: token of the write operation
        :raises DekerLockError: if the file is not released within the write lock timeout
        :raises DekerInstanceNotExistsError: if the file or its directory is gone, or the VArray is deleted meanwhile
        """
        check(token)
        filename = self._get_main_path_to_file(array)
        temporary = filename.with_name(filename.name + ".tmp")
        mark_started(token)
        try:
            try:
                with open(filename, encoding="utf-8") as f:
                    meta = json.loads(f.read())
            except FileNotFoundError:
                check_storage_directory(self.collection_path.parent)
                raise DekerInstanceNotExistsError(f"{filename} doesn't exist") from None
            meta["custom_attributes"] = attributes
            json_meta = json.dumps(meta, default=str)
            try:
                with open(temporary, "w", encoding="utf-8") as f:
                    f.write(json_meta)
                os.replace(temporary, filename)
            except FileNotFoundError:
                temporary.unlink(missing_ok=True)
                check_storage_directory(self.collection_path.parent)
                raise DekerInstanceNotExistsError(f"{filename} doesn't exist") from None  # deleted meanwhile
            except BaseException:
                temporary.unlink(missing_ok=True)
                raise
            if not os.path.lexists(self._get_symlink_to_file(array)):
                self._move_to_trash(filename)  # deleted meanwhile: the replaced file follows the VArray to the trash
                raise DekerInstanceNotExistsError(f"{filename} doesn't exist")
            array.custom_attributes = attributes
        except Exception as e:
            self.logger.exception(e)
            raise e
