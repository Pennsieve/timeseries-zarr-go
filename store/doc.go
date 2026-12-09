// Package store reads named byte objects, such as the files of a Zarr
// bundle, from a directory, an HTTP server, or a disk cache.
//
// A key is a relative path of slash-separated elements, for example
// "0/raw/c/0". Every [Store] is safe for concurrent use.
package store
