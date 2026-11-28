# Synthetic metainfo vectors

`single-file-unsorted.torrent` is a synthetic, single-file bencoded metainfo fixture. Its `info` dictionary keys are intentionally out of order, and its two piece digests are fixed non-identifying byte patterns. It contains no public content identifier or stream name.

`multi-file-padded.torrent` is a synthetic multi-file bencoded metainfo fixture. Its `info.files` list holds, in raw order, two media-like entries, a BEP 47 padding entry (`attr` `p`), a zero-length entry and a nested path, over three fixed non-identifying piece digest patterns. It contains no public content identifier or stream name, and no infohash is recorded: tests derive it from the original `info` bytes.
