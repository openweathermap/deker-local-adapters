# deker-local-adapters - local filesystem HDF5 storage for deker
# Copyright (C) 2023  OpenWeather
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
import sys

from pathlib import Path
from typing import Iterator, Optional, Tuple, Type, Union

import h5py
import hdf5plugin
import numpy as np

from deker.ABC.base_adapters import BaseStorageAdapter
from deker.errors import DekerArrayError
from deker.log import SelfLoggerMixin
from deker.tools import calculate_total_cells_in_array
from deker.types import ArrayMeta, Numeric, Slice
from deker_tools.slices import create_shape_from_slice
from h5py import Dataset
from numpy import ndarray

from deker_local_adapters.storage_adapters.hdf5.hdf5_options import HDF5Options

os.environ["HDF5_PLUGIN_PATH"] = hdf5plugin.PLUGIN_PATH
os.environ["HDF5_USE_FILE_LOCKING"] = "FALSE"

# Share of the Deker memory limit that may be read from a file at once to count the cells holding the fill value
EMPTY_CELLS_COUNT_MEMORY_SHARE = 0.001


class HDF5StorageAdapter(SelfLoggerMixin, BaseStorageAdapter):
    """Local HDF5 storage adapter.

    Wraps `h5py` files managing logic.
    """

    file_ext: str = ".hdf5"
    storage_options = HDF5Options
    memory_limit: int  # Deker memory limit in bytes, set by the array adapter that owns this storage adapter

    def create(self, path: Path, array_shape: Tuple[int, ...], metadata: Union[str, bytes, dict]) -> None:
        """Create new hdf5 file with metadata.

        :param path: path to hdf5 file
        :param array_shape: shape of the array
        :param metadata: array metadata
        """
        try:
            self.logger.debug(f"trying to create {path}")
            with h5py.File(path, "w", locking=False) as f:
                self.logger.debug(f"{path} opened in 'w'-mode")
                if not isinstance(metadata, (str, bytes)):
                    value = json.dumps(metadata, default=str)
                else:
                    value = metadata  # type: ignore[assignment]
                dtype = f"S{sys.getsizeof(value.encode('utf-8'))}"
                shape = ()
                meta_ds = f.create_dataset(
                    "meta",
                    data=value,
                    dtype=dtype,
                    shape=shape,
                )
                meta_ds.flush()
                empty_cells = f.create_dataset(
                    "empty_cells", data=calculate_total_cells_in_array(array_shape), shape=shape
                )
                empty_cells.flush()
                f.flush()
            self.logger.debug(f"{path} created and closed")
        except Exception as e:
            self.logger.exception(e)
            raise e

    def read_data(
        self,
        path: Path,
        array_shape: Tuple[int, ...],
        bounds: Slice,
        fill_value: Numeric,
        dtype: Type[Numeric],
    ) -> ndarray:
        """Read array data from hdf5 file.

        :param path: path to hdf5 file
        :param array_shape: shape of the array
        :param bounds: array slice
        :param fill_value: Value to fill empty array
        :param dtype: array dtype
        """
        self.logger.debug(f"trying to read data from {path}")
        with h5py.File(path, mode="r", locking=False) as f:
            self.logger.debug(f"{path} opened in 'r'-mode")
            self.logger.debug(f"trying to read data from {path}")
            ds = f.get("data")
            if not ds:
                ds = np.zeros(shape=array_shape, dtype=dtype)
                ds[:] = fill_value
            data = ds[bounds]
        self.logger.debug(f"{path} data read OK and closed")
        return data

    def read_meta(self, path: Path) -> ArrayMeta:
        """Read array metadata from hdf5 file.

        :param path: path to hdf5 file
        """
        self.logger.debug(f"trying to read meta from {path}")
        with h5py.File(path, mode="r", locking=False) as f:
            self.logger.debug(f"{path} opened in 'r'-mode")
            ds: Dataset = f.get("meta")
            if not ds:
                raise DekerArrayError("No metadata in the array. Try to delete and recreate the array.")
            data = ds[()]
        decoded = data.decode("utf-8")
        meta = json.loads(decoded)
        self.logger.debug(f"{path} meta read OK and closed")
        return meta

    @staticmethod
    def _count_fill_values(data: Union[ndarray, list, Numeric], fill_value: Numeric) -> int:
        """Count the cells holding the fill value.

        :param data: data to look through
        :param fill_value: array fill_value
        """
        values = np.asarray(data)
        mask = np.isnan(values) if np.isnan(fill_value) else (values == fill_value)
        return int(np.count_nonzero(mask))

    @staticmethod
    def _split_bounds(array_shape: Tuple[int, ...], bounds: Slice, portion: int) -> Iterator[Slice]:
        """Split bounds into consecutive parts of about ``portion`` cells each.

        The parts follow one another along the first dimension that bounds take as a slice.
        Bounds made of indexes only describe one cell and are returned as they are.

        :param array_shape: array shape
        :param bounds: array bounds to split
        :param portion: wanted number of cells in a part
        """
        parts = list(bounds) if isinstance(bounds, tuple) else [bounds]
        parts += [slice(None)] * (len(array_shape) - len(parts))

        split_axis = None
        for axis, part in enumerate(parts):
            if isinstance(part, slice):
                split_axis = axis
                break

        if split_axis is None:
            yield tuple(parts)
            return

        start, stop, _ = parts[split_axis].indices(array_shape[split_axis])
        subset_cells = calculate_total_cells_in_array(create_shape_from_slice(array_shape, bounds))
        if stop <= start or not subset_cells:
            return

        step = max(1, portion // (subset_cells // (stop - start)))
        for position in range(start, stop, step):
            parts[split_axis] = slice(position, min(position + step, stop))
            yield tuple(parts)

    def _count_fill_values_in_file(
        self, ds: Dataset, array_shape: Tuple[int, ...], bounds: Slice, fill_value: Numeric
    ) -> int:
        """Count the cells holding the fill value in a part of the data kept in hdf5 file.

        The part is read in portions, so it does not get into memory as a whole.
        A portion takes a share of the Deker memory limit, see ``EMPTY_CELLS_COUNT_MEMORY_SHARE``.
        Bounds are split along one dimension only: a portion is never less than one step along it.

        :param ds: dataset with array data
        :param array_shape: array shape
        :param bounds: array bounds to look through
        :param fill_value: array fill_value
        """
        portion_bytes = int(self.memory_limit * EMPTY_CELLS_COUNT_MEMORY_SHARE)
        portion_cells = max(1, portion_bytes // ds.dtype.itemsize)
        return sum(
            self._count_fill_values(ds[part], fill_value)
            for part in self._split_bounds(array_shape, bounds, portion_cells)
        )

    def _count_empty_cells_after_write(
        self,
        ds: Optional[Dataset],
        stored_empty_cells: int,
        array_shape: Tuple[int, ...],
        bounds: Slice,
        fill_value: Numeric,
        written_fill_values: int,
    ) -> int:
        """Count the empty cells an array will have after its part is updated or cleared.

        Data is read from the file only when the answer cannot be got without it:
        the file has data, the write covers a part of the array and the stored number of empty cells is not zero.
        Then the cells of that part are counted. If the result says that the whole array becomes empty,
        the stored number is not trusted and the cells of the whole array are counted instead.

        :param ds: dataset with array data, None if the file has no data
        :param stored_empty_cells: number of empty cells stored in the file
        :param array_shape: array shape
        :param bounds: array bounds to be written
        :param fill_value: array fill_value
        :param written_fill_values: number of fill values among the values to be written
        """
        total_cells = calculate_total_cells_in_array(array_shape)
        subset_cells = calculate_total_cells_in_array(create_shape_from_slice(array_shape, bounds))
        if subset_cells == total_cells:
            return written_fill_values
        if ds is None:
            return total_cells - subset_cells + written_fill_values
        if stored_empty_cells <= 0:
            return written_fill_values

        empty_in_bounds = self._count_fill_values_in_file(ds, array_shape, bounds, fill_value)
        empty_cells = max(stored_empty_cells - empty_in_bounds, 0) + written_fill_values
        if empty_cells < total_cells:
            return empty_cells

        empty_in_array = self._count_fill_values_in_file(ds, array_shape, (), fill_value)
        return empty_in_array - empty_in_bounds + written_fill_values

    def update_data(
        self,
        path: Path,
        bounds: Slice,
        data: ndarray,
        dtype: Type[Numeric],
        shape: tuple,
        fill_value: Numeric,
        collection_options: Optional[HDF5Options],
    ) -> None:
        """Update array data in hdf5 file.

        :param path: path to hdf5 file
        :param bounds: array slice
        :param data: new data for array slice
        :param dtype: array dtype
        :param shape: array shape
        :param fill_value: array fill_value
        :param collection_options: chunking and compression options
        """
        try:
            self.logger.debug(f"trying to update data in {path}")
            with h5py.File(path, mode="r+", locking=False) as f:
                self.logger.debug(f"{path} opened in 'r+'-mode")
                empty_cells_ds: Dataset = f["empty_cells"]
                total_cells = calculate_total_cells_in_array(shape)

                ds: Optional[Dataset] = f.get("data")
                updated_empty_cells = self._count_empty_cells_after_write(
                    ds=ds,
                    stored_empty_cells=int(empty_cells_ds[()]),
                    array_shape=shape,
                    bounds=bounds,
                    fill_value=fill_value,
                    written_fill_values=self._count_fill_values(data, fill_value),
                )

                if updated_empty_cells >= total_cells:
                    if ds is not None:
                        del f["data"]
                    fresh_empty_cells = total_cells
                else:
                    if ds is not None:
                        ds[bounds] = data
                    else:
                        to_storage: ndarray = ndarray(shape=shape, dtype=dtype)
                        to_storage.fill(fill_value)
                        to_storage[bounds] = data

                        ds_kwargs = {"data": to_storage, "dtype": dtype, "shape": shape}

                        if collection_options:
                            compression = collection_options.compression_opts.compression  # type: ignore[union-attr]
                            options = collection_options.compression_opts.compression_opts  # type: ignore[union-attr]
                            ds_kwargs.update(
                                {
                                    "chunks": collection_options.chunks,  # type: ignore[dict-item]
                                    "compression": compression,  # type: ignore[dict-item]
                                    "compression_opts": options,  # type: ignore[dict-item]
                                }
                            )

                        ds = f.create_dataset("data", **ds_kwargs)

                    ds.flush()
                    fresh_empty_cells = updated_empty_cells

                empty_cells_ds[()] = fresh_empty_cells
                empty_cells_ds.flush()
                f.flush()
            self.logger.debug(f"{path} data updated OK and closed")
        except Exception as e:
            self.logger.exception(e)
            raise e

    def update_meta_custom_attributes(self, path: Path, attributes: dict) -> dict:
        """Update metadata in the existing array in hdf5 file.

        :param path: path to hdf5 file
        :param attributes: new custom attributes
        """
        try:
            self.logger.debug(f"trying to update meta in {path}")
            with h5py.File(path, "r+", locking=False) as f:
                self.logger.debug(f"{path} opened in 'r+'-mode")
                ds = f.get("meta")
                if not ds:
                    raise DekerArrayError("No metadata in the array. Try to delete and recreate the array.")
                meta = json.loads(ds[()])
                del f["meta"]
                f.flush()

                meta["custom_attributes"] = attributes
                json_meta = json.dumps(meta, default=str)
                ds = f.create_dataset(
                    "meta",
                    dtype=f"S{sys.getsizeof(json_meta.encode('utf-8'))}",
                    shape=(),
                    data=json_meta,
                )
                ds.flush()
                f.flush()
            self.logger.debug(f"{path} meta updated OK and closed")
            return attributes
        except Exception as e:
            self.logger.exception(e)
            raise e

    def clear_data(self, path: Path, array_shape: Tuple[int, ...], bounds: Slice, fill_value: Numeric) -> None:
        """Clear array data in hdf5 file.

        :param path: path to hdf5 file
        :param array_shape: array shape
        :param bounds: array bounds to update
        :param fill_value: array fill_value
        """
        try:
            self.logger.debug(f"trying to clear data in {path}")
            with h5py.File(path, "r+", locking=False) as f:
                self.logger.debug(f"{path} opened in 'r+'-mode")
                ds: Optional[Dataset] = f.get("data")
                if ds is not None:
                    empty_cells_ds: Dataset = f["empty_cells"]
                    total_cells = calculate_total_cells_in_array(array_shape)
                    subset_cells = calculate_total_cells_in_array(create_shape_from_slice(array_shape, bounds))
                    updated_empty_cells = self._count_empty_cells_after_write(
                        ds=ds,
                        stored_empty_cells=int(empty_cells_ds[()]),
                        array_shape=array_shape,
                        bounds=bounds,
                        fill_value=fill_value,
                        written_fill_values=subset_cells,
                    )

                    if updated_empty_cells >= total_cells:
                        del f["data"]
                        empty_cells_ds[()] = total_cells
                    else:
                        ds[bounds] = fill_value
                        ds.flush()
                        empty_cells_ds[()] = updated_empty_cells

                    empty_cells_ds.flush()
                    f.flush()
            self.logger.debug(f"{path} data cleared OK and closed")
        except Exception as e:
            self.logger.exception(e)
            raise e
