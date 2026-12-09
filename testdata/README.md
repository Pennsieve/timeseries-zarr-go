# Test data

`conformance/` holds the conformance fixtures of the TS-Zarr 1.0 spec, built
by `timeseries-zarr` 0.1.0a14. `manifest.json` lists the fixtures and the
values a reader must return. The `invalid/` directory holds fixtures that
violate the spec.

Run `make fixtures` to rebuild this directory. The target downloads the source
distribution of the pinned release, runs its `scripts/build_fixtures.py`, and
stops when the generated `manifest.json` differs from the one in the release.
Install `scripts/requirements.txt` in a virtual environment first, and pass
its interpreter as `PYTHON`:

    python3 -m venv .venv
    .venv/bin/pip install -r scripts/requirements.txt
    make fixtures PYTHON=.venv/bin/python

Do not edit these files by hand. `.gitattributes` marks them as binary so that
checkouts keep every byte.
