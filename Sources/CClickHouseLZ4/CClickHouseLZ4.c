// LZ4 1.12.0 is included as a whole with all its functions hidden in this file, so that it cannot collide with another
// copy of LZ4 in the same program. To update it, replace the files in the folder lz4.
#define LZ4LIB_VISIBILITY static __attribute__((unused))
#define LZ4_PUBLISH_STATIC_FUNCTIONS
// LZ4 does not declare these, so they need other names instead.
#define LZ4_compress_forceExtDict chn_lz4_compress_forceExtDict
#define LZ4_compress_destSize_extState chn_lz4_compress_destSize_extState
#define LZ4_decompress_incomplete chn_lz4_decompress_incomplete
#define LZ4_decompress_safe_forceExtDict chn_lz4_decompress_safe_forceExtDict
#define LZ4_decompress_safe_partial_forceExtDict chn_lz4_decompress_safe_partial_forceExtDict
#include "lz4/lz4.c"

#include "CClickHouseLZ4.h"

int chn_lz4_bound(int size) {
    return LZ4_compressBound(size);
}

int chn_lz4_compress(const void *source, void *target, int size, int capacity) {
    return LZ4_compress_default(source, target, size, capacity);
}

int chn_lz4_decompress(const void *source, void *target, int size, int capacity) {
    return LZ4_decompress_safe(source, target, size, capacity);
}
