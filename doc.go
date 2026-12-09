// Package tszarr reads TS-Zarr bundles: Zarr v3 groups that hold
// neurophysiology time series as continuous channels and event channels.
//
// The package reads version 1 of the TS-Zarr specification, published as
// docs/spec.md in the timeseries-zarr-py repository. A bundle of any
// 1.x minor version opens; parts that version 1.0 does not define are
// ignored.
//
// Every time is an integer number of microseconds from the reference
// time of the bundle, as stored. The package never adds the reference
// time; [Recording] reports it. Sample values are float32 in the unit of
// their channel, and NaN marks a sample that holds no value.
package tszarr
