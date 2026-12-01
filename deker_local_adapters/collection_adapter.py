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

import errno
import json
import logging
import os
import threading
import uuid

from collections.abc import Callable, Generator
from functools import partial, wraps
from pathlib import Path
from typing import TYPE_CHECKING, Any, Concatenate, ParamSpec, TypeVar

from cantok import AbstractToken
from deker.ABC.base_adapters import BaseCollectionAdapter
from deker.ctx import CTX
from deker.errors import (
    DekerCollectionAlreadyExistsError,
    DekerCollectionNotExistsError,
    DekerCriticalError,
    DekerLockError,
    DekerTrashError,
)
from deker.locks import CollectionLock
from deker.tools import check_memory
from deker.tools.decorators import check_ctx_state
from deker.tools.path import check_storage_directory, raise_not_found
from deker_tools.cancel import check, mark_started
from deker_tools.typings import Sentinel, SentinelType, is_sentinel

if TYPE_CHECKING:
    from deker.collection import Collection

P = ParamSpec("P")
R = TypeVar("R")


def _count_trash_failure(error: OSError, *, trash: Path, failures: list[str]) -> None:
    """Count what is not removed or listed, unless it is gone already or keeps something not removed.

    :param error: the error of the removal or of the listing
    :param trash: the trash directory of the storage
    :param failures: the reasons of what is not removed so far, the reason of ``error`` is added there
    """
    if error.filename == str(trash):  # the trash itself is not listed
        check_storage_directory(trash)
    if error.errno not in (errno.ENOENT, errno.ENOTEMPTY):
        failures.append(str(error.strerror))


def _remove_from_trash(function: Callable[[str], None], path: str, *, trash: Path, failures: list[str]) -> None:
    """Remove a file, a symlink or an empty directory.

    :param function: ``os.unlink`` or ``os.rmdir``
    :param path: what to remove
    :param trash: the trash directory of the storage
    :param failures: the reasons of what is not removed so far, the reason of an error of the removal is added there
    """
    try:
        function(path)
    except OSError as error:
        _count_trash_failure(error, trash=trash, failures=failures)


def empty_trash_directory(trash: Path, *, background: bool, logger: logging.Logger) -> None:
    """Remove everything that lies in the trash of the storage; the trash itself stays.

    The only code of the removal of the trash. The whole trash is walked without following its symlinks: a symlink
    is removed, its target stays. Everything that can be removed is removed; what is gone already is not an error
    (another removal of the trash took it). A cancelled operation does not stop the removal.

    :param trash: the trash directory of the storage
    :param background: return at once and remove in a daemon thread of its own, not of the executor of the client;
      nobody waits for it, its error goes to the log
    :param logger: logger of the adapter, for the error of the removal in the background
    :raises DekerTrashError: if something is not removed, once at the end: the number of what is not removed and the
      unique reasons; a directory left only because something in it is left is not counted. Not with ``background``
    """
    if background:
        threading.Thread(target=_empty_trash_in_background, args=(trash, logger), daemon=True).start()
        return
    failures: list[str] = []
    fail = partial(_count_trash_failure, trash=trash, failures=failures)
    for root, directories, files in os.walk(str(trash), topdown=False, onerror=fail):
        for name in files:
            _remove_from_trash(os.unlink, os.path.join(root, name), trash=trash, failures=failures)
        for name in directories:  # a symlink to a directory is listed here and not walked
            path = os.path.join(root, name)
            _remove_from_trash(os.unlink if os.path.islink(path) else os.rmdir, path, trash=trash, failures=failures)
    if failures:
        raise DekerTrashError(
            f"The trash of the storage is not emptied: {len(failures)} files are not removed from {trash}. "
            f"Reasons: {'; '.join(sorted(set(failures)))}"
        )


def _empty_trash_in_background(trash: Path, logger: logging.Logger) -> None:
    """Remove everything from the trash in the thread of the background removal: its error goes to the log.

    :param trash: the trash directory of the storage
    :param logger: logger of the adapter
    """
    try:
        empty_trash_directory(trash, background=False, logger=logger)
    except DekerCriticalError:
        pass  # logged as critical where it is raised
    except Exception as e:  # noqa: BLE001  # nobody waits for the thread: the log is the only one to tell
        logger.error(e)


def trash_directory_of(ctx: CTX) -> Path:
    """Get the trash of the storage of a client, next to its collections directory.

    The only code of the path of the trash, for the adapters of the collections and of the arrays.

    :param ctx: context of the client
    :returns: the trash directory
    """
    return Path(ctx.uri.path) / ctx.config.trash_directory


def _trash_entry(trash: Path) -> Path:
    """Name a new entry of the trash: flat and random, nothing of the path of what goes there.

    :param trash: the trash directory of the storage
    :returns: the path of the entry
    """
    return trash / uuid.uuid4().hex


def move_to_trash(path: Path, trash: Path, collections: Path) -> None:
    """Move a file, a symlink or a directory to the trash of the storage in one rename, under a flat random name.

    The only code of the move to the trash. What is gone already is not an error: another operation moved it. Unless
    the trash or the collections directory of the storage is gone: that is critical.

    :param path: what to move
    :param trash: the trash directory of the storage
    :param collections: the collections directory of the storage
    """
    try:
        os.rename(path, _trash_entry(trash))
    except FileNotFoundError:
        check_storage_directory(trash)
        check_storage_directory(collections)


def link_to_trash(path: Path, trash: Path, collections: Path) -> None:
    """Give a file a second name in the trash of the storage, a hard link under a flat random name; the file stays.

    The only code of the link to the trash: the full clearing of an Array links its old file there before it puts the
    new file at its path, so the path never misses a file, the readers of the old file read it to its end, and the
    emptying of the trash frees its space. Unlike the move, a file that is gone is an error: the array was deleted.

    :param path: the file
    :param trash: the trash directory of the storage
    :param collections: the collections directory of the storage
    :raises DekerInstanceNotExistsError: if the file does not exist
    :raises DekerCollectionNotExistsError: if the collection is deleted
    :raises DekerCriticalError: if the trash or the collections directory of the storage does not exist
    """
    try:
        os.link(path, _trash_entry(trash))
    except FileNotFoundError:
        check_storage_directory(trash)
        raise_not_found(path, collections)


def check_walk_error(collections: Path, error: OSError) -> None:  # noqa: ARG001  # the signature of os.walk onerror
    """Skip a directory a walk of the storage cannot list, as ``os.walk`` does without ``onerror``.

    The only code of the errors of the walks of the files of the collections. Unless the collections directory of the
    storage is gone: that is critical, never an empty walk.

    :param collections: the collections directory of the storage
    :param error: the error of the listing, as ``os.walk`` gives it
    """
    check_storage_directory(collections)


class CheckStorage:
    """Check the directories of the storage at the entry of a method of a local adapter, before anything else.

    The only check of the entries of the local adapters: the collections directory of the storage always, the trash too
    for the deletions and the clearings. A missing one is critical: ``check_storage_directory`` logs and raises it. The
    adapter gives the directories as ``collections_resource`` and ``trash_resource``. The decorated method keeps its
    signature for type checkers.
    """

    def __init__(self, *, trash: bool = False) -> None:
        """Keep what the check covers.

        :param trash: check the trash of the storage too
        """
        self.trash = trash

    def __call__(self, method: Callable[Concatenate[Any, P], R]) -> Callable[Concatenate[Any, P], R]:
        """Decorate a method of a local adapter with the check of the storage.

        :param method: method of a local adapter
        :returns: the decorated method
        """
        trash = self.trash

        @wraps(method)
        def storage_checker(self: Any, *args: P.args, **kwargs: P.kwargs) -> R:
            """Check the storage, then call the method.

            :param self: the adapter
            :param *args: arguments of the method
            :param **kwargs: keyword arguments of the method
            :returns: result of the method
            """
            check_storage_directory(self.collections_resource)
            if trash:
                check_storage_directory(self.trash_resource)
            return method(self, *args, **kwargs)

        return storage_checker


class LocalCollectionAdapter(BaseCollectionAdapter[Path]):
    """Adapter of the collections of a local storage.

    A collection is a directory under the collections directory of the storage, named by the collection,
    with a json file of the same name holding its metadata. The json file is the lock of the collection while it is
    created; an empty one is a collection not created yet.
    """

    def __init__(self, ctx: CTX) -> None:
        """LocalCollectionAdapter constructor: creates the collections directory and the trash of the storage.

        The client builds the adapter when it opens; it is the only place the directories are created. Nobody
        removes them: one missing when it is needed is critical.

        :param ctx: context of the client
        """
        super().__init__(ctx)
        self.metadata_version = "0.2"
        self.file_ext = ".json"
        self.collections_resource.mkdir(parents=True, exist_ok=True)
        self.trash_resource.mkdir(exist_ok=True)

    @CollectionLock()
    def __write(
        self,
        collection: "Collection",
        *,
        timeout: int | SentinelType,
        token: AbstractToken,
        descriptor: int | SentinelType = Sentinel,
    ) -> None:
        """Write the metadata file of the collection, holding the collection lock, unless it is written already.

        The lock makes the directory of the collection and its metadata file, empty, when they are not there. The file
        is read and written through the descriptor the lock holds, never through the path: a deletion of the collection
        while the lock is held moves the held file to the trash, and the creation writes it there (created, then
        deleted), leaving alone the file another creator of the name may hold at the path by then.

        :param collection: Collection to be created
        :param timeout: seconds to wait for the lock of the collection as the call gave them; ``Sentinel`` -
          ``write_lock_timeout`` of the client. Read by the lock decorator of the method (``CollectionLock``), not by
          its body: the lock waits for another creation of the collection no longer than that
        :param token: token of the write operation, started already; read by the lock decorator while it waits
        :param descriptor: descriptor of the metadata file the lock holds; given by the lock decorator
          (``CollectionLock.get_result``), never by the caller
        :raises DekerCollectionAlreadyExistsError: if the metadata file is written: the collection exists
        :raises DekerLockError: if no descriptor is given (a guard: the lock decorator gives it)
        """
        if is_sentinel(descriptor):  # pragma: no cover  # guard: the lock decorator gives it
            raise DekerLockError(f"Collection {collection.name} is not locked")
        if os.fstat(descriptor).st_size:
            raise DekerCollectionAlreadyExistsError(f"Collection {collection.name} already exists")
        with open(descriptor, mode="w", closefd=False) as f:
            f.write(json.dumps(collection.as_dict))

    @check_ctx_state
    @CheckStorage()
    def create(self, collection: "Collection", *, timeout: int | SentinelType, token: AbstractToken) -> None:
        """Add collection to the storage: its directory and its metadata file, written under the collection lock.

        A deletion of the collection that comes while the lock is held takes no lock and is after the creation: the
        creation returns, and the collection does not exist.

        :param collection: Collection to be created
        :param timeout: seconds to wait for the lock of the collection as the call gave them; ``Sentinel`` -
          ``write_lock_timeout`` of the client. Passed to the method that holds the lock (``CollectionLock``): the
          lock waits for another creation of the collection no longer than that
        :param token: token of the write operation
        :raises DekerMemoryError: if one array of the collection would not fit the memory limit, unless the
          check is skipped by the client
        :raises DekerCollectionAlreadyExistsError: if a collection of the name exists
        :raises DekerCriticalError: if the collections directory of the storage does not exist, checked at the entry
          (``CheckStorage``): a loss under the lock comes after the creation
        """
        check(token)
        try:
            schema = collection.array_schema
            shape = schema.arrays_shape if hasattr(schema, "arrays_shape") else schema.shape
            if not self.ctx.config.skip_collection_create_memory_check:
                check_memory(shape, schema.dtype, self.ctx.config.memory_limit)
            mark_started(token)
            self.__write(collection, timeout=timeout, token=token)
        except Exception as e:
            self.logger.exception(e)
            raise e

    @check_ctx_state
    @CheckStorage()
    def read(self, name: str) -> dict:
        """Read collection metadata.

        :param name: Collection name
        :returns: collection metadata as a dict
        :raises DekerCollectionNotExistsError: if there is no collection of the name, or its metadata file is empty:
          the collection is not created yet
        """
        path = self.collections_resource / name / (name + self.file_ext)
        try:
            with open(path) as f:
                text = f.read()
        except FileNotFoundError:
            text = ""  # no file, or taken away by a deletion meanwhile
        if text:
            return json.loads(text)
        check_storage_directory(self.collections_resource)
        raise DekerCollectionNotExistsError(f"{name} collection doesn't exist")

    @check_ctx_state
    @CheckStorage(trash=True)
    def delete(self, collection: "Collection", *, background: bool, _empty_trash: bool, token: AbstractToken) -> None:
        """Move the directory of the collection to the trash in one rename, taking no lock; then empty the trash.

        The readers and the writers of its arrays go on with their files in the trash. A directory that is gone already
        is not an error; any other failure to move it is raised.

        :param collection: Collection to delete
        :param background: empty the trash in a daemon thread and return at once
        :param _empty_trash: empty the trash after the move; ``False`` - only move
        :param token: token of the write operation
        """
        check(token)
        mark_started(token)
        move_to_trash(self.collections_resource / collection.name, self.trash_resource, self.collections_resource)
        if _empty_trash:
            self.empty_trash(background=background)

    def __remove_broken_symlinks(self, directory: Path) -> None:
        """Remove the symlinks under the directory that point to a missing file.

        A creator makes the file of an array before its symlink, so a symlink without its file is never an array being
        created: its file is moved away.

        :param directory: a symlinks directory of the collection; a missing one has nothing to remove, unless the
          collections directory of the storage is gone: ``DekerCriticalError``
        """
        for root, _, names in os.walk(directory, onerror=partial(check_walk_error, self.collections_resource)):
            for name in names:
                symlink = Path(root) / name
                if not symlink.exists():
                    symlink.unlink(missing_ok=True)

    @check_ctx_state
    @CheckStorage(trash=True)
    def clear(self, collection: "Collection", *, background: bool, _empty_trash: bool, token: AbstractToken) -> None:
        """Move everything of the collection but its metadata file to the trash, taking no lock; then empty the trash.

        The directories go one by one, in one thread: the symlinks of the VArrays, the symlinks of the Arrays, the data
        of the VArrays, the data of the Arrays, then whatever else lies in the directory of the collection; a directory
        made again by a creator meanwhile stays. A creator may make its file before the data is moved and its symlink
        after the symlinks are: the symlinks left without their files are removed at the end. The readers and the
        writers of the arrays go on with their files in the trash.

        :param collection: Collection to be cleared
        :param background: empty the trash in a daemon thread and return at once
        :param _empty_trash: empty the trash after the moves; ``False`` - only move
        :param token: token of the write operation
        """
        check(token)
        mark_started(token)
        directory = self.collections_resource / collection.name
        config = self.ctx.config
        symlinks = (config.varray_symlinks_directory, config.array_symlinks_directory)
        moved = (*symlinks, config.varray_data_directory, config.array_data_directory)
        for name in moved:
            move_to_trash(directory / name, self.trash_resource, self.collections_resource)
        try:
            names = os.listdir(directory)
        except FileNotFoundError:
            check_storage_directory(self.collections_resource)
            names = []  # the collection is deleted meanwhile: nothing is left to move
        for name in names:
            if name not in moved and name != collection.name + self.file_ext:
                move_to_trash(directory / name, self.trash_resource, self.collections_resource)
        for name in symlinks:
            self.__remove_broken_symlinks(directory / name)
        if _empty_trash:
            self.empty_trash(background=background)

    @property
    def collections_resource(self) -> Path:
        """Return a path to the directory with collections."""
        return Path(self.uri.path) / self.ctx.config.collections_directory

    @property
    def trash_resource(self) -> Path:
        """Return a path to the trash of the storage, next to the directory with collections."""
        return trash_directory_of(self.ctx)

    @check_ctx_state
    @CheckStorage(trash=True)
    def empty_trash(self, *, background: bool) -> None:
        """Remove everything from the trash of the storage.

        :param background: return at once and remove in a daemon thread, which nobody waits for; its error goes to the
          log
        """
        empty_trash_directory(self.trash_resource, background=background, logger=self.logger)

    @check_ctx_state
    @CheckStorage()
    def is_deleted(self, collection: "Collection") -> bool:
        """Check if collection was deleted.

        :param collection: Collection to check
        :returns: ``True`` if the collection directory no longer exists
        """
        # If it does not exist, then it's not created or deleted
        if (self.collections_resource / collection.name).exists():
            return False
        check_storage_directory(self.collections_resource)
        return True

    @check_ctx_state
    @CheckStorage()
    def __iter__(self) -> Generator[dict, None, None]:
        """Iterate over the metadata of the collections: every directory under the collections directory.

        :yields: the metadata of every collection; a directory without its collection file is skipped
        :raises DekerCriticalError: if the collections directory of the storage does not exist
        """
        try:
            directories = os.scandir(self.collections_resource)
        except FileNotFoundError:
            check_storage_directory(self.collections_resource)
            raise
        with directories:
            for directory in directories:
                if os.path.isdir(directory):
                    try:
                        meta = self.read(directory.name)
                    except DekerCollectionNotExistsError:
                        continue  # no collection file, or an empty one
                    yield meta
