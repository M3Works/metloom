"""
Location to keep readers that pull in a flat file like a csv.
"""
import json
import os

import pandas as pd

from metloom.pointdata import PointData
from metloom.variables import SensorDescription
from enum import Enum
from pathlib import Path
from datetime import datetime, timezone, timedelta
import logging
import requests
from typing import List
import geopandas as gpd
import numpy as np


LOG = logging.getLogger(__name__)


class StationInfo(Enum):
    """
    Since there is not enough info via an API, csv readers rely on a list of stations
    and info associated with them to build the calls. This should allow for a common
    dataset with multiple stations to be verified and isolated
    """

    # Defined: Name, id, lat, long, http sub path to file

    @property
    def station_name(self):
        return self.value[0]

    @property
    def station_id(self):
        return self.value[1]

    @property
    def latitude(self):
        return self.value[2]

    @property
    def longitude(self):
        return self.value[3]

    @property
    def elevation(self):
        return self.value[4]

    @property
    def path(self):
        return Path(self.value[5])

    @classmethod
    def all_station_ids(cls):
        return [e.station_id for e in cls]

    @classmethod
    def all_points(cls):
        return [e.point for e in cls]

    @classmethod
    def from_station_id(cls, station_id):
        result = None
        for e in cls:
            if station_id == e.station_id:
                result = e
                break
        return result

    @property
    def point(self):
        return gpd.points_from_xy([self.longitude],
                                  [self.latitude],
                                  [self.elevation])[0]


class CSVPointData(PointData):
    """
    Some met station data is stored off in flat csv files. This class enables the
    management of downloading those files while still allowing a similar interface
    """
    ALLOWED_STATIONS = StationInfo
    UTC_OFFSET_HOURS = 0  # Allows users to specificy the timezone of the datasets
    # Timeout (seconds) for the file download and the freshness HEAD check.
    DOWNLOAD_TIMEOUT = 300

    def __init__(self, station_id, name=None, metadata=None, cache='./cache'):
        """
        See docstring for PointData.__init__
        """
        super(CSVPointData, self).__init__(
            station_id, name,
            metadata=metadata
        )
        self._raw_metadata = None
        self._tzinfo = timezone(timedelta(hours=self.UTC_OFFSET_HOURS))
        self._cache = Path(cache)
        self._station_info = None
        self.valid = False

    def _verify_station(self):
        """ Verifies the station is valid using the associated enum"""
        self._station_info = self.ALLOWED_STATIONS.from_station_id(self.id)

        if self._station_info is not None:
            # Auto assign name
            if self.name is None:
                self.name = self._station_info.station_name

            return True
        else:
            LOG.error(f"Station ID {self.id} is not valid, allowed id's are "
                      f"{', '.join(self.ALLOWED_STATIONS.all_station_ids())}")
            return False

    def _verify_sensor(self, resp_df, variable: SensorDescription):
        """ Verifies the station is valid using the associated enum"""
        if variable.code in resp_df.columns:
            return True
        else:
            LOG.debug(f"{variable.name} not found in {self.id} data")
            return False

    def _file_urls(self, *args):
        """Returns the url to the file containing the station data"""
        raise NotImplementedError('CSVPointData._file_urls() must be implemented to '
                                  'download csv station data.')

    def _assign_datetime(self, resp_df):
        raise NotImplementedError('CSVPointData._assign_datetime() must be implemented '
                                  'to download csv station data.')

    def _meta_path(self, filename):
        """Sidecar file holding the cached file's remote freshness validators."""
        return filename.with_name(filename.name + ".meta")

    @staticmethod
    def _validators(headers):
        """Cache-freshness validators we understand, pulled from HTTP headers.

        Only string values are kept, so a response that doesn't carry these
        headers simply yields an empty dict (and the cache is then trusted
        rather than re-fetched on every call).
        """
        wanted = {"ETag": "etag", "Last-Modified": "last_modified",
                  "Content-Length": "content_length"}
        return {dest: headers[src] for src, dest in wanted.items()
                if isinstance(headers.get(src), str)}

    def _cache_is_current(self, url, filename):
        """Whether the cached file still matches the remote, via a HEAD request.

        Compares the strongest validator present in both the stored metadata and
        the current HEAD response (ETag, then Last-Modified, then Content-Length)
        so an upstream reprocess is picked up. Falls back to trusting the cache
        when we can't tell -- a network error, or a host/response that serves no
        validators -- so offline use and header-less hosts keep working.
        """
        meta_path = self._meta_path(filename)
        if not meta_path.exists():
            return False
        try:
            stored = json.loads(meta_path.read_text())
        except (ValueError, OSError):
            return False
        try:
            head = requests.head(url, allow_redirects=True,
                                 timeout=self.DOWNLOAD_TIMEOUT)
            head.raise_for_status()
        except requests.RequestException as e:
            LOG.warning(f"Could not check {Path(url).name} for updates ({e}); "
                        f"using cached copy")
            return True
        current = self._validators(head.headers)
        for key in ("etag", "last_modified", "content_length"):
            if key in stored and key in current:
                return stored[key] == current[key]
        # Nothing comparable from the server; keep the cache rather than
        # re-downloading the file on every call.
        return True

    def _fetch(self, url, filename):
        """Download ``url`` to ``filename``, refusing to cache error responses.

        The body is written to a temporary ``.part`` file and only moved into
        place once the whole download succeeds, so a non-200 response or a
        mid-download failure never leaves a poisoned file in the cache. If the
        download fails but a cached copy already exists, that copy is kept.
        """
        meta_path = self._meta_path(filename)
        part = filename.with_name(filename.name + ".part")
        try:
            with requests.get(url, stream=True,
                              timeout=self.DOWNLOAD_TIMEOUT) as r:
                r.raise_for_status()
                LOG.info(f"Downloading {Path(url).name}...")
                with open(part, mode="w+") as fp:
                    for line in r.iter_lines():
                        fp.write(line.decode("utf-8") + "\n")
                part.replace(filename)
                meta_path.write_text(json.dumps(self._validators(r.headers)))
        except requests.RequestException as e:
            if part.exists():
                part.unlink()
            if filename.exists():
                LOG.warning(f"Could not download {Path(url).name} ({e}); "
                            f"using existing cached copy")
                return
            raise

    def _download(self, urls):
        """Download the file(s), reusing the cache when the remote is unchanged.

        A cached file is reused only when its stored validators still match the
        remote (so an upstream reprocess triggers a re-download); error responses
        are never written to the cache.
        """
        filenames = []
        for url in urls:
            filename = self._cache.joinpath(Path(url).name)
            filenames.append(filename)
            if filename.exists() and self._cache_is_current(url, filename):
                LOG.debug(f"Using cached {filename.name}")
                continue
            self._fetch(url, filename)
        return filenames

    def _read_files(self, files):
        """Read the downloaded file(s) into a single dataframe"""
        dfs = [pd.read_csv(f, index_col=False, low_memory=False) for f in files]
        return pd.concat(dfs)

    def _get_one_variable(self, resp_df, period, variable: SensorDescription):
        """
        Retrieve a single variable and process it accordingly
        """
        method = "sum" if variable.accumulated else "average"
        if self._verify_sensor(resp_df, variable):
            # A single blank cell (e.g. one space) makes pandas read the whole
            # column as strings, which can't be averaged. Treat blank cells as
            # missing, but still raise on any other text so a bad file is not
            # silently read as all-NaN
            column = resp_df[variable.code]
            if not pd.api.types.is_numeric_dtype(column):
                column = column.where(column.astype(str).str.strip() != "")
            isolated = pd.to_numeric(column)

            # TODO: This may only be true for SNOWEX
            isolated.loc[isolated == -9999] = np.nan
            if method == 'average':
                data = isolated.resample(period).mean()
            elif method == 'sum':
                data = isolated.resample(period).sum()
            else:
                raise Exception('Invalid aggregation method')
        else:
            data = None
            LOG.debug(f"No data returned for {variable.name}")

        return data

    def _get_data(self, start_date, end_date, variables: List[SensorDescription],
                  period, desired_units=None):
        """
        Utilizes cached data or downloads the data
        """
        self.valid = self._verify_station()

        if not self.valid:
            return None

        urls = self._file_urls(self._station_info.station_id,
                               start_date, end_date)

        # Make the cache dir
        if not self._cache.is_dir():
            os.mkdir(self._cache)

        # Download data if it doesn't exist locally.
        files = self._download(urls)
        resp_df = self._read_files(files)
        if resp_df is None:
            return None
        resp_df = self._assign_datetime(resp_df)

        # use a predefined index to show nans in the event of patch data
        df = pd.DataFrame(index=pd.date_range(start_date, end_date, freq=period,
                                              name='datetime'),
                          columns=[v.name for v in variables])

        # Use this instead .loc to avoid index on patchy data
        ind = (resp_df.index >= pd.Timestamp(start_date)) & (
            resp_df.index < pd.Timestamp(end_date)
        )
        isolated = resp_df.loc[ind, resp_df.columns]
        for i, variable in enumerate(variables):
            df_var = self._get_one_variable(isolated, period, variable)
            if df_var is not None and not np.all(df_var.isnull()):
                df.loc[df_var.index, variable.name] = df_var
                df.loc[:, f"{variable.name}_units"] = variable.units
            else:
                df = df.drop(columns=[variable.name])

        # All nan data suggests no matching data
        if np.all(df.isnull()):
            return None

        # Make this a geodataframe
        df["site"] = [self.id] * len(df)
        df["datasource"] = [self.DATASOURCE] * len(df)
        # Make this a geodataframe
        df = gpd.GeoDataFrame(df, geometry=[self.metadata] * len(df))
        df = df.reset_index().set_index(["datetime", "site"])

        self.validate_sensor_df(df)
        df = self._convert_units(df, desired_units)
        return df

    def get_daily_data(self, start_date: datetime, end_date: datetime,
                       variables: List[SensorDescription],
                       desired_units=None):
        return self._get_data(
            start_date, end_date, variables, "D",
            desired_units=desired_units,
        )

    def get_hourly_data(self, start_date: datetime, end_date: datetime,
                        variables: List[SensorDescription],
                        desired_units=None):
        return self._get_data(
            start_date, end_date, variables, "h",
            desired_units=desired_units,
        )

    def _get_metadata(self):
        return self._station_info.point

    @classmethod
    def points_from_geometry(cls, geometry: gpd.GeoDataFrame,
                             variables: List[SensorDescription], within_geometry=True,
                             buffer=0.0, **kwargs):
        # Avoid multiple polys and use a buffer if requested.
        projected_geom = geometry.dissolve().buffer(buffer).to_crs(4326)

        gdf = gpd.GeoDataFrame(geometry=cls.ALLOWED_STATIONS.all_points(), data=[],
                               crs=4326)
        # Use the exact geometry to filter, otherwise use the bounds of the poly
        if within_geometry:
            search_area = projected_geom.iloc[0]
        else:
            search_area = projected_geom.envelope.iloc[0]

        filtered_gdf = gdf[gdf.within(search_area)]
        return filtered_gdf
