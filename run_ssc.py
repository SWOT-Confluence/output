"""Script to run the standalone SSC product.

Writes a single global SSC-only NetCDF file, independent of the SoS results
files produced by run_output.py. Observations are stored as a flat table (one
row per node/date observation) rather than a dense nodes x dates grid. Users
wanting one continent can subset by node_id.
"""

# Standard imports
import argparse
import json
import logging
import sys
from datetime import datetime, timedelta
from pathlib import Path

# Third-party imports
import botocore
import numpy as np
from netCDF4 import Dataset

# Local imports
from output.Upload import Upload
from output.modules.ssc import ssc

SSC_DIR = Path("/mnt/data/flpe/ssc")
OUTPUT = Path("/mnt/data/output")

SSC_EPOCH = datetime(2000, 1, 1)


def create_args():
    p = argparse.ArgumentParser(description="Create a standalone SSC product.")
    p.add_argument("-r", "--runtype", choices=["constrained", "unconstrained"], default="constrained")
    p.add_argument("-j", "--metadatajson", type=Path,
                   default=Path(__file__).parent / "metadata" / "metadata.json")
    p.add_argument("-s", "--sosbucket", type=str, default="confluence-sos",
                   help="S3 bucket to upload to, or 'local' to skip upload")
    p.add_argument("-v", "--swordversion", type=str, default="17")
    p.add_argument("-p", "--productversion", type=str, required=True,
                   help="Product version to record in the file and use in the S3 key")
    return p


def get_logger():
    logger = logging.getLogger(__name__)
    logger.setLevel(logging.DEBUG)
    h = logging.StreamHandler()
    h.setFormatter(logging.Formatter("%(asctime)s - %(module)s - %(levelname)s : %(message)s"))
    logger.addHandler(h)
    return logger


def write_ssc_file(out_file, df, tile_names, meta, prior_version, logger):
    """Write flat observation table to NetCDF."""

    df = df.sort_values(["node_id", "unix_timestamp"], kind="stable")
    n = len(df)
    fill_f8 = ssc.FILL["f8"]

    with Dataset(out_file, "w") as ds:
        for name, value in meta.get("global_attributes", {}).items():
            setattr(ds, name, value)
        ds.product_version = prior_version
        ds.date_created = datetime.now().strftime("%Y-%m-%dT%H:%M:%S")
        ds.title = "SWOT Confluence suspended sediment concentration (SSC)"

        ds.createDimension("num_obs", n)
        ds.createDimension("num_tiles", len(tile_names))
        ds.createDimension("tile_strlen", 48)

        v = ds.createVariable("node_id", "i8", ("num_obs",), compression="zlib")
        v[:] = df["node_id"].to_numpy(dtype=np.int64)
        v = ds.createVariable("ssc_date", "f8", ("num_obs",), compression="zlib")
        v[:] = df["unix_timestamp"].to_numpy(dtype=np.float64)
        v = ds.createVariable("ssc_pred", "f8", ("num_obs",), fill_value=fill_f8, compression="zlib")
        v[:] = np.nan_to_num(df["SSC"].to_numpy(dtype=np.float64), nan=fill_f8)
        v = ds.createVariable("tile_idx", "i4", ("num_obs",), compression="zlib")
        v[:] = df["tile_idx"].to_numpy(dtype=np.int32)
        v = ds.createVariable("tile_name", "S1", ("num_tiles", "tile_strlen"))
        v[:] = np.array([n_.ljust(48).encode()[:48] for n_ in tile_names], dtype="S48").view("S1").reshape(len(tile_names), 48)

        # Attributes from the existing SSC metadata
        for var, key in (("ssc_date", "ssc_date"), ("ssc_pred", "ssc_pred")):
            for k, val in meta.get("ssc", {}).get(key, {}).items():
                setattr(ds[var], k, val)
        ds["tile_idx"].comment = "Index into tile_name for the HLS tile each observation came from."
        ds["node_id"].comment = "SWORD node identifier of the observation."

        if n:
            t0 = SSC_EPOCH + timedelta(seconds=float(df["unix_timestamp"].min()))
            t1 = SSC_EPOCH + timedelta(seconds=float(df["unix_timestamp"].max()))
            ds.time_coverage_start = t0.strftime("%Y-%m-%dT%H:%M:%S")
            ds.time_coverage_end = t1.strftime("%Y-%m-%dT%H:%M:%S")
    logger.info(f"Wrote {n} observations to {out_file}")


def main():
    logger = get_logger()
    args = create_args().parse_args()
    for a in vars(args):
        logger.info("%s: %s", a, getattr(args, a))

    with open(args.metadatajson) as jf:
        meta = json.load(jf)

    # No node filter: global product
    module = ssc(None, SSC_DIR, None, logger, None, None, None)
    df, tile_names = module.read_observations()

    out_dir = OUTPUT / "ssc"
    out_dir.mkdir(parents=True, exist_ok=True)
    out_file = out_dir / f"sword_v{args.swordversion}_SOS_ssc.nc"
    write_ssc_file(out_file, df, tile_names, meta, args.productversion, logger)

    if args.sosbucket != "local":
        up = Upload(out_file, args.sosbucket, False, None, "global", datetime.now(),
                    args.runtype, logger, args.swordversion)
        try:
            up.upload_data(out_dir, None, args.runtype, [])
        except botocore.exceptions.ClientError as error:
            logger.error(error)
            sys.exit(1)
    else:
        logger.info("Global run, local only: skipping upload")


if __name__ == "__main__":
    main()
