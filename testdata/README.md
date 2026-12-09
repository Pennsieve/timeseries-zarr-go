# Test data

`conformance/` holds the conformance fixtures of the TS-Zarr 1.0 spec, built
by `timeseries-zarr` 0.1.0a14. `manifest.json` lists the fixtures and the
values a reader must return. The `invalid/` directory holds fixtures that
violate the spec.

`sample.zarr` is a bundle copied from the `test-data/` directory of
`timeseries-zarr-reader` at commit 6adc438. It holds channels of several
kinds, including an event channel with labels, waveform means, and count
levels.

`parity.json` records what the Python reader of `timeseries-zarr` 0.1.0a14
returns for a fixed list of windows over `sample.zarr` and every valid
fixture in `conformance/`. The list includes windows drawn from a fixed random
seed. Each fixture is numbered by its position in the list, so adding a
fixture changes the random windows of the fixtures after it.

Run `make fixtures` to rebuild `conformance/` and `parity.json`. The target
downloads the source distribution of the pinned release, runs its
`scripts/build_fixtures.py`, and stops when the generated `manifest.json`
differs from the one in the release. Install `scripts/requirements.txt` in a
virtual environment first, and pass its interpreter as `PYTHON`:

    python3 -m venv .venv
    .venv/bin/pip install -r scripts/requirements.txt
    make fixtures PYTHON=.venv/bin/python

Do not edit these files by hand. `.gitattributes` marks them as binary so that
checkouts keep every byte.
