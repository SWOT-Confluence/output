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

    def get_module_data(self):

        ssc_files = sorted(glob.glob(os.path.join(self.input_dir, '*.csv')))
        self.logger.info(f"SSC: reading {len(ssc_files)} CSV files from {self.input_dir}")

        dfs = []
        for f in ssc_files:
            tile_name = os.path.basename(f).removesuffix(".csv")
            df = pd.read_csv(f, usecols=["node_id", "date", "SSC"])
            df["tile_name"] = tile_name
            dfs.append(df)

        df = pd.concat(dfs, ignore_index=True)
        del dfs
        self.logger.info(f"SSC: loaded {len(df)} rows")

        # Parse dates, dropping rows that could not be parsed (NaT would
        # otherwise become a garbage int64 timestamp)
        date_parsed = pd.to_datetime(df["date"], errors="coerce")
        df = df.loc[date_parsed.notna()].copy()
        date_parsed = date_parsed.loc[df.index]

        epoch_diff = 946684800  # seconds between 1970-01-01 and 2000-01-01
        df["unix_timestamp"] = date_parsed.astype("int64") // 10**9 - epoch_diff
        del date_parsed

        # Last row wins for duplicate (node, date) pairs, as in the original loop
        df = df.drop_duplicates(subset=["node_id", "unix_timestamp"], keep="last")

        self.sorted_dates = sorted(df["unix_timestamp"].unique().astype(int).tolist())
        self.ssc_node_ids = df["node_id"].unique()

        n_nodes, n_dates = len(self.ssc_node_ids), len(self.sorted_dates)
        est_gb = n_nodes * n_dates * (8 + 48) / 1e9
        self.logger.info(f"SSC: {n_nodes} nodes x {n_dates} dates, "
                         f"estimated array memory {est_gb:.2f} GB")

        ssc_dict = self.create_data_dict()
        ssc_dict['ssc_date'] = np.array(self.sorted_dates, dtype=np.int64)
        ssc_dict['ssc_nodes'] = np.asarray(self.ssc_node_ids)

        # Vectorized index mapping instead of per-node filtering
        node_idx = pd.Index(self.ssc_node_ids).get_indexer(df["node_id"])
        date_idx = np.searchsorted(np.array(self.sorted_dates, dtype=np.int64),
                                   df["unix_timestamp"].to_numpy())

        values = df["SSC"].to_numpy(dtype=np.float64)
        valid = ~np.isnan(values)
        ssc_dict['ssc_pred'][node_idx[valid], date_idx[valid]] = values[valid]
        ssc_dict['tile_name'][node_idx, date_idx] = df["tile_name"].to_numpy().astype("S48")

        self.logger.info("SSC: data arrays populated")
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
