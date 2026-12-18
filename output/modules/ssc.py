# Standard imports
import glob
from pathlib import Path
import os

# Third-party imports
from netCDF4 import Dataset
import pandas as pd
import numpy as np

# Local imports
from output.modules.AbstractModule import AbstractModule

class ssc(AbstractModule):
    """
    A class that represents the results of the SSC module.
    """

    def __init__(self, cont_ids, input_dir, sos_new, logger, 
                 rids, nrids, nids):
        super().__init__(cont_ids, input_dir, sos_new, logger,
                         rids, nrids, nids)
        
        self.nids = nids

    def read_observations(self):
        """Read SSC CSVs; return (df, tile_names) of flat observations.

        Rows are restricted to this continent's nodes (self.nids) when given.
        df columns: node_id, unix_timestamp, SSC, tile_idx (index into
        tile_names). Duplicate (node, date) rows collapse, last one wins.
        """

        node_filter = None
        if self.nids is not None and len(self.nids):
            node_filter = pd.Index(np.asarray(self.nids))

        ssc_files = sorted(glob.glob(os.path.join(self.input_dir, '*.csv')))
        n_files = len(ssc_files)
        self.logger.info(f"SSC: reading {n_files} CSV files from {self.input_dir}")

        wanted = {"node_id", "date", "SSC"}
        epoch_diff = 946684800  # seconds between 1970-01-01 and 2000-01-01

        frames = []
        tile_names = []
        skipped = 0
        for i, f in enumerate(ssc_files):
            try:
                # Callable usecols tolerates missing columns; checked below
                df = pd.read_csv(f, usecols=lambda c: c in wanted)
            except (pd.errors.EmptyDataError, pd.errors.ParserError, UnicodeDecodeError) as e:
                self.logger.warning(f"SSC: skipping unreadable file {f}: {e}")
                skipped += 1
                continue
            if not wanted.issubset(df.columns):
                self.logger.warning(f"SSC: skipping {f}, missing columns {sorted(wanted - set(df.columns))}")
                skipped += 1
                continue

            dates = pd.to_datetime(df["date"], errors="coerce")
            keep = dates.notna().to_numpy()
            if node_filter is not None:
                keep &= df["node_id"].isin(node_filter).to_numpy()
            if not keep.any():
                continue  # nothing for this continent in this tile

            frames.append(pd.DataFrame({
                "node_id": df["node_id"].to_numpy()[keep],
                "unix_timestamp": (dates[keep].astype("int64") // 10**9 - epoch_diff).to_numpy(),
                "SSC": df["SSC"].to_numpy(dtype=np.float64)[keep],
                "tile_idx": np.int32(len(tile_names)),
            }))
            tile_names.append(os.path.basename(f).removesuffix(".csv"))

            if (i + 1) % 10000 == 0:
                self.logger.info(f"SSC: read {i + 1}/{n_files} files ({skipped} skipped)")

        self.logger.info(f"SSC: {len(frames)} files had matching data, {skipped} skipped")
        if not frames:
            raise ValueError("SSC: no usable observations found")

        df = pd.concat(frames, ignore_index=True)
        del frames
        df = df.drop_duplicates(subset=["node_id", "unix_timestamp"], keep="last")
        self.logger.info(f"SSC: {len(df)} observations, {df['node_id'].nunique()} nodes")
        return df, tile_names

    def get_module_data(self):
        """Dense (nodes x dates) arrays, used by the SoS Append path."""

        df, tile_names = self.read_observations()
        self.sorted_dates = sorted(df["unix_timestamp"].unique().astype(int).tolist())
        self.ssc_node_ids = df["node_id"].unique()

        n_nodes, n_dates = len(self.ssc_node_ids), len(self.sorted_dates)
        self.logger.info(f"SSC: {n_nodes} nodes x {n_dates} dates, "
                         f"estimated dense array memory {n_nodes * n_dates * 56 / 1e9:.2f} GB")

        ssc_dict = self.create_data_dict()
        dates = np.array(self.sorted_dates, dtype=np.int64)
        ssc_dict['ssc_date'] = dates
        ssc_dict['ssc_nodes'] = np.asarray(self.ssc_node_ids)

        node_idx = pd.Index(self.ssc_node_ids).get_indexer(df["node_id"])
        date_idx = np.searchsorted(dates, df["unix_timestamp"].to_numpy())
        values = df["SSC"].to_numpy(dtype=np.float64)
        valid = ~np.isnan(values)
        ssc_dict['ssc_pred'][node_idx[valid], date_idx[valid]] = values[valid]
        names = np.array(tile_names).astype("S48")
        ssc_dict['tile_name'][node_idx, date_idx] = names[df["tile_idx"].to_numpy()]
        return ssc_dict

    def create_data_dict(self):
      
        # num_dates = len(self.sorted_dates)
        self.fill_f8 = self.FILL["f8"]
        self.fill_s48 = self.FILL["S48"]

        self.num_nodes = len(self.ssc_node_ids)
        self.num_dates = len(self.sorted_dates)
        self.num_byte_padding = len(self.fill_s48)



        data_dict = {
            "ssc_pred": np.full((self.num_nodes, self.num_dates), self.fill_f8, dtype=np.float64),
            "ssc_nodes": np.full((self.num_nodes,), self.fill_f8, dtype=np.int64),
            "ssc_date": np.full(self.num_dates, self.fill_f8, dtype=np.int64),
            "tile_name": np.full(
                        (self.num_nodes, self.num_dates),  # or just (num_nodes,) if one string per node
                        fill_value= self.fill_s48,  # or any default
                        dtype="S48"  # fixed-length byte string
                    ),
            "attrs": {
                "ssc_pred": {},
                "ssc_nodes": {},
                "ssc_date": {},
                "tile_name": {}
            }
        }


        return data_dict

    def append_module_data(self, data_dict, metadata_json):
        sos_ds = Dataset(self.sos_new, 'a')
        ssc_grp = sos_ds.createGroup("ssc")
        ssc_grp.createDimension("ssc_dates", len(self.sorted_dates))
        ssc_grp.createDimension("num_ssc_nodes")


        # Dates
        var = self.write_var(ssc_grp, "ssc_date", "f8", ("ssc_dates",), data_dict)
        if "ssc" in metadata_json and "ssc_date" in metadata_json["ssc"]:
            self.set_variable_atts(var, metadata_json["ssc"]["ssc_date"])
        
        var = self.write_var(ssc_grp, "ssc_nodes", "f8", ("num_ssc_nodes",), data_dict)
        if "ssc" in metadata_json and "ssc_nodes" in metadata_json["ssc"]:
            self.set_variable_atts(var, metadata_json["ssc"]["ssc_nodes"])

        # Time-varying vars
        var = self.write_var_nt(ssc_grp, "ssc_pred", "f8", ("num_ssc_nodes", "ssc_dates"), data_dict)
        if "ssc" in metadata_json and "ssc_pred" in metadata_json["ssc"]:
            self.set_variable_atts(var, metadata_json["ssc"]["ssc_pred"])


        var = self.write_var_nt(ssc_grp, "tile_name", "S48", ("num_ssc_nodes", "ssc_dates"), data_dict)
        if "ssc" in metadata_json and "tile_name" in metadata_json["ssc"]:
            self.set_variable_atts(var, metadata_json["ssc"]["tile_name"])


        sos_ds.close()
