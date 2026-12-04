"""Self-contained runoff read/write tests; no external SoS fixtures required."""
import json
import logging
from pathlib import Path

from netCDF4 import Dataset
import numpy as np
import pytest

from output.modules.Moi import Moi


def make_module(tmp_path, rids):
    inputs = tmp_path / 'inputs'
    inputs.mkdir()
    target = tmp_path / 'sos.nc'
    with Dataset(target, 'w') as ds:
        ds.createDimension('num_reaches', len(rids))
        vlen = ds.createVLType(np.float64, 'vlen_float')
    return Moi([7], inputs, target, logging.getLogger(__name__), vlen, None,
               None, np.array(rids), np.array([]), np.array([]))


def make_input(module, reach, state='valid'):
    with Dataset(module.input_dir / f'{reach}_integrator.nc', 'w') as ds:
        ds.createDimension('nt', 2)
        for index, alg in enumerate(module.METADATA_GROUP_MAP):
            g = ds.createGroup(alg)
            g.createVariable('q', 'f8', ('nt',))[:] = [12., 13.]
            g.createVariable('qbar_basinScale', 'f8')[...] = 12.5
            if state == 'legacy':
                continue
            v = g.createVariable('runoff_region_id', 'i8', fill_value=-999999999999)
            v[...] = int(str(reach)[:6])
            v = g.createVariable('runoff_mean', 'f8', fill_value=-999999999999.)
            v.units = 'mm yr-1'
            v[...] = {'valid': 250. + index, 'masked': -999999999999.,
                      'nan': np.nan, 'inf': np.inf}[state]
            # The final output deliberately excludes these additional inputs.
            g.createVariable('runoff_prior_mean', 'f8')[...] = 100.
            g.createVariable('runoff_q33', 'f8')[...] = 150.


def export(module):
    data = module.get_module_data()
    metadata = json.loads((Path(__file__).parents[1] / 'metadata/metadata.json').read_text())
    module.append_module_data(data, metadata)
    return data


def test_runoff_roundtrip_aligns_reaches_and_preserves_algorithm_values(tmp_path):
    rids = [74290200001, 74290100002, 74290100001, 74290300001]
    module = make_module(tmp_path, rids)
    for reach in reversed(rids[:3]):
        make_input(module, reach)
    export(module)
    with Dataset(module.sos_new) as ds:
        for index, alg in enumerate(module.METADATA_GROUP_MAP):
            g = ds['moi'][alg]
            assert g['runoff_region_id'].dtype == np.dtype('int64')
            assert g['runoff_mean'].dimensions == ('num_reaches',)
            assert g['runoff_mean'].units == 'mm yr-1'
            np.testing.assert_array_equal(g['runoff_region_id'][:3], [742902, 742901, 742901])
            np.testing.assert_allclose(g['runoff_mean'][:3], 250. + index)
            assert np.ma.is_masked(g['runoff_mean'][3])
            assert np.ma.is_masked(g['runoff_region_id'][3])
            np.testing.assert_allclose(g['qbar_basinScale'][:3], 12.5)
            np.testing.assert_allclose(g['q'][0], [12., 13.])
            assert 'runoff_prior_mean' not in g.variables
            assert 'runoff_q33' not in g.variables


@pytest.mark.parametrize('state', ['legacy', 'masked', 'nan', 'inf', 'no_file'])
def test_missing_runoff_remains_fill(tmp_path, state):
    module = make_module(tmp_path, [74290100001])
    if state != 'no_file':
        make_input(module, 74290100001, state)
    export(module)
    with Dataset(module.sos_new) as ds:
        for alg in module.METADATA_GROUP_MAP:
            g = ds['moi'][alg]
            assert np.ma.is_masked(g['runoff_mean'][0])
            if state in ('legacy', 'no_file'):
                assert np.ma.is_masked(g['runoff_region_id'][0])
            else:
                assert g['runoff_region_id'][0] == 742901
