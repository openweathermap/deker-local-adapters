# Changelog

All notable changes to deker-local-adapters, the local HDF5 storage of [DEKER™](https://github.com/openweathermap/deker),
are listed here, release by release, newest first. Only production releases are listed. The format
follows [Keep a Changelog](https://keepachangelog.com/en/1.1.0/), the versions follow
[Semantic Versioning](https://semver.org/).

## [2.0.0]

Released together with DEKER™ 2.0.0; requires `deker>=2,<3` and `deker-tools>=2,<3`. The locking
protocol changed, so every process working with one storage must be updated at once.

### Breaking changes

- Locks without marker files: a reader holds a shared lock on the array file for the whole read,
  a writer takes an exclusive lock and waits for the readers to leave. A VArray is written Array by
  Array. The marker files of 1.x are not created and not honoured; the locks do not work over NFS.
- Creating an array is atomic. The directory of its symlink (it is defined by the primary
  attributes) is locked for the whole creation, the HDF5 file is created in the `w-` mode and the
  metadata file in the `x` mode: a second creation of an array with the same primary attributes
  raises `DekerArrayAlreadyExistsError` of DEKER™ (a `DekerValidationError` and a `DekerArrayError`),
  and an existing file is never overwritten. A creation with the id of an existing array raises it
  too, instead of a plain `DekerArrayError`. Its text names the primary attributes or the id and the
  collection instead of the path of the file; the path goes to the log only, and
  `check_symlink_existence(array, file)` takes the array for it. The lock is on the directory
  itself, no extra files appear. `check_array_file_existence` is removed.
- A deletion takes no lock and waits for nobody: the files go to the trash of the storage,
  `<storage>/trash`, in one place (`move_to_trash`), and the trash is emptied afterwards when asked,
  in one place too (`empty_trash`, with a background mode). An `Array` goes as its symlink, then its
  file; the `Arrays` of a `VArray` are found by their symlinks, without reading their metadata; a
  deleted collection goes in one rename; a cleared one has its inner directories moved one by one,
  then the symlinks left without their files removed. The collection adapter creates the trash next
  to the collections directory when the client opens.
- The clearing of every cell of an `Array` creates a new file next to the old one, links the old one
  into the trash and replaces it, under an exclusive lock of the directory of the `Array` and a
  shared lock of its file: the readers of the old file read it to its end. The way of a clearing is
  chosen before any lock, by the number of cells.
- The collections directory of the storage is checked at the entry of every operation, the trash
  too at the deletions and the clearings (`CheckStorage`): a missing one raises
  `DekerCriticalError` of DEKER™. Every place that does not find a file tells a missing collections
  directory (`DekerCriticalError`) from a deleted collection (`DekerCollectionNotExistsError`) and
  from a missing file (`DekerInstanceNotExistsError`).
- The creation of a collection makes its directory and its json file, empty, takes an exclusive lock
  on the json file and writes it through the descriptor of the lock; no `<collection>.lock` is made.
  An empty or a vanished json file is read as no collection.
- The creation of an `Array` or a `VArray` never makes the directory of its collection again and
  checks its files afterwards (and, for an `Array` of a `VArray`, the symlink of the `VArray`): a
  creation that meets the deletion of its collection removes what it created and raises
  `DekerCollectionNotExistsError`; one that meets the clearing of its collection or the deletion of
  its `VArray` removes what it created and raises `DekerInstanceNotExistsError`. An `Array` of a
  `VArray` whose json file is missing is refused with `DekerInstanceNotExistsError` instead of
  `DekerArrayError`; the message is kept.
- `update()` with `None` raises `DekerArrayError` instead of `ValueError`.
- The storage adapter interface requires three new methods for the `counters` integrity check:
  `read_empty_cells`, `count_empty_cells` and `write_empty_cells`; the HDF5 adapter implements them.
- The adapter interfaces are generic over the path and the array type, and `create()` returns the
  created array (`deker` 2.0.0).
- `get_id_by_primary_attributes(primary_attributes, schema)` of the array adapters: the id of an array
  from the name of its symlink, without opening its file. A VArray finds its Arrays with it.
- `get_by_primary_attributes` and `get_id_by_primary_attributes` raise `DekerFilterError` unless the attributes
  are exactly the primary attributes of the schema: without them the search used to return the first file
  of the symlinks directory.
- Every operation of the adapters that waits for a lock takes keyword-only `timeout` and `token`
  (`deker` 2.0.0): `create`, `read_data`, `update`, `clear` and `update_meta_custom_attributes` of the
  array adapters, `create` of the collection adapter. The deletions take `background`, `_empty_trash`
  and `token` and no `timeout`: `delete` of the array adapters, `delete` and `clear` of the collection
  adapter; `clear` of the array adapters takes `background` and `_empty_trash` too,
  `delete_all_by_vid` takes `token`. New: `empty_trash` of the collection and the array adapters,
  `delete_main_file` of the VArray adapter.
- `storage_adapter_factory(None)` raises `DekerStorageError`: leave the argument out to get the HDF5
  adapter.

### Added

- Timeouts and cancellation of DEKER™ 2.0.0. The token is checked before an operation starts and, for a
  read, once the storage has returned the data; a write closes the start flag of its token right before
  its first change of a file, so a cancelled write changes nothing, and a started one goes to its end.
  `delete_all_by_vid` checks the token before each Array. The wait for a lock is limited by the `timeout`
  of the operation, or by `write_lock_timeout` of the client when it is not given; this includes the
  lock of the symlink directory taken while an array with primary attributes is created.
- The lookup of an `Array` for its deletion (`for_deletion=True` of `filter`, `get_by_id` and
  `get_by_primary_attributes`) reads its metadata without the lock of its file, trying again every
  10 ms while a writer changes the file, for `write_lock_timeout` of the client at most. Then the
  file is read once under the shared lock: a writer still there gives `DekerLockError`, a file
  nobody writes gives the error of its read (`DekerArrayError` for a file without metadata). A
  deletion is no longer refused at once because a writer holds the `Array`; every other operation
  reads under the lock as before.

### Changed

- New files are created with the HDF5 free-space tracking on (`fs_strategy=fsm`,
  `fs_persist=True`): the space freed by an update of the attributes is reused and the file does
  not grow with every update. The files of 1.x are not converted; the files of 2.0.0 are read by
  1.x.
- The first write into an array creates the data with the declared fill value and writes only the
  given region, instead of building the whole array in memory and writing it entirely. The
  unwritten parts take no disk space.
- Reading from an array that was never written builds only the requested region, not the whole
  array.
- A write that covers the whole array does not read it first; a write of nothing but the fill
  value over the whole array removes the data instead of writing them.
- The metadata block is sized by the encoded length and holds UTF-8 bytes: 33 bytes less per file,
  and attributes with non-ASCII characters work.
- An update of the custom attributes of a `VArray` writes the new metadata next to the json file and
  moves it over in one step: a reader never meets a half-written file. The update locks the json
  file; the creation of the Arrays locks the directory of the file, which stays. An update of a
  `VArray` deleted meanwhile raises `DekerInstanceNotExistsError` (`DekerCollectionNotExistsError` if
  its collection is deleted) and moves the json file it wrote to the trash.
- The errors of the adapters go to the DEKER™ logger, not to the root logger.
- `update()` with data that do not fit the bounds raises `DekerIndexError` of DEKER™, an `IndexError`
  too, instead of the built-in `IndexError`; the message is kept.

### Fixed

- Deleting the Arrays of a VArray from several threads left empty directories behind: the Arrays whose ids
  share the first characters share the directories of the data tree, and the deletion that lost the removal
  of a shared directory stopped there, before the directories of its own symlink. A directory removed by
  another deletion is skipped now and the climb goes on; a directory filled meanwhile stays.
- The empty-cell counter of a file drifted: every write decreased it by the size of the region,
  even when the region was written before. It is now computed from the data: how many empty cells
  the region had before the write and how many it has after. An old wrong counter is reported and
  fixed by the `counters` integrity check of DEKER™.
- Clearing a part of an array could delete all its data: the decision was taken by the counter.
  The data is removed only when every cell is empty, and that is checked against the data.
- An `Array` whose main file is gone does not exist: `is_deleted` checks the main file, not its
  directory; a search by id returns `None`, and the iteration skips what disappears meanwhile and
  any collection directory without its json file. A file gone while it is read, written, cleared or
  has its attributes updated raises `DekerInstanceNotExistsError` (`DekerCollectionNotExistsError`
  when its collection is deleted) instead of a raw `FileNotFoundError`, and a file moved away while HDF5
  opens or creates it raises the same instead of a bare `OSError`.
- An update of the custom attributes of a `VArray` no longer removes the temporary file of the next
  update, which made that update fail with `FileNotFoundError`; the temporary file is removed only
  when the update fails.
- The directory listings of the iteration over the collections and of the search by primary
  attributes are closed when the iteration ends or is abandoned.
- The filters of `hdf5plugin` are registered over the ones HDF5 loads from `HDF5_PLUGIN_PATH`, so a
  child process can write compressed datasets.

### Internals and tooling

- The messages of the log are formatted only when they are written.
- The build moved from poetry to uv, ruff and pydoclint replace black, flake8, isort and darglint;
  `make ci`, `make test-matrix`, `make install-matrix`; `py.typed`; 100% test coverage required;
  `pytest-timeout`; tests in random order; an unclosed resource fails the tests.
- The docstrings of the adapters say who reads the `timeout`: the lock decorator of the method, or
  nobody when the method does not wait.

## [1.2.0] - 2026-11-11

### Added

- Python 3.13 and 3.14 are supported.
- NumPy 2 is supported (`numpy>=1.26,<3`).

### Changed

- `h5py>=3.11,<4` (was `^3.8`), `hdf5plugin>=4.0.1,<8` (was `^4`); the other dependency ranges
  are widened to the current majors; the dev and docs tooling is updated.
- CI runs the tests on every supported Python.

### Removed

- Python 3.9. Pin `deker-local-adapters<1.2` to stay on it.

## [1.1.2] - 2024-07-03

### Changed

- The memory check of a collection creation is skipped when the client is created with
  `skip_collection_create_memory_check=True` (`deker>=1.1.7`).
- `HDF5_USE_FILE_LOCKING` is switched back to `FALSE`.

### Fixed

- Deleting an array removes the data file the symlink points to, then the symlink, then the
  empty parent directories of both; before, only the symlink side was cleaned.

## [1.1.1] - 2024-05-08

### Changed

- `LocalArrayAdapter.create` and `LocalVArrayAdapter.create` take no lock and return nothing
  anymore (`CreateArrayLock` of DEKER™ is removed).

## [1.1.0] - 2023-12-28

### Added

- `DekerBrokenSymlinkError` is raised when a symlink points to a file that does not exist, instead
  of a silent wrong result.

### Changed

- `deker` and `deker-tools` version requirements updated.

## [1.0.1] - 2023-08-18

### Changed

- `BaseArray._create_from_meta` replaces `create_array_from_meta`.
- All the configuration lives in `pyproject.toml`; the CI workflows moved to deker-actions; the
  README is rewritten.

## [1.0.0] - 2023-08-02

The pilot release of deker-local-adapters.

[2.0.0]: https://github.com/openweathermap/deker-local-adapters/compare/v1.2.0...v2.0.0
[1.2.0]: https://github.com/openweathermap/deker-local-adapters/compare/v1.1.2...v1.2.0
[1.1.2]: https://github.com/openweathermap/deker-local-adapters/compare/v1.1.1...v1.1.2
[1.1.1]: https://github.com/openweathermap/deker-local-adapters/compare/v1.1.0...v1.1.1
[1.1.0]: https://github.com/openweathermap/deker-local-adapters/compare/v1.0.1...v1.1.0
[1.0.1]: https://github.com/openweathermap/deker-local-adapters/compare/v1.0.0...v1.0.1
[1.0.0]: https://github.com/openweathermap/deker-local-adapters/releases/tag/v1.0.0
