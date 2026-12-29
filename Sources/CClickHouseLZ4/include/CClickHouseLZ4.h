#ifndef CCLICKHOUSELZ4_H
#define CCLICKHOUSELZ4_H

/// The largest size that `size` bytes can have after compression, or 0 if `size` is out of range.
int chn_lz4_bound(int size);

/// Returns the number of bytes written, or 0 if they do not fit.
int chn_lz4_compress(const void *source, void *target, int size, int capacity);

/// Returns the number of bytes written, or a negative number if the data is damaged or does not fit.
int chn_lz4_decompress(const void *source, void *target, int size, int capacity);

#endif
