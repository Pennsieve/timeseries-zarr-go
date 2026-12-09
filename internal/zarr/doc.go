// Package zarr reads the subset of Zarr v3 that TS-Zarr 1.0 arrays use.
//
// An array has a regular chunk grid, the default chunk key encoding with
// the separator "/", and one of two codec chains: bytes optionally followed
// by zstd, or sharding_indexed over that chain with a bytes and crc32c
// index at the end of each shard. The element types are float32, int64,
// uint32, uint16, and uint8, stored little endian.
//
// A metadata error, a checksum error, and a corrupt chunk match ErrInvalid
// with errors.Is. An error from the store passes through wrapped, so it
// matches the sentinels of package store.
package zarr
