/* Links with the static library through the host's C compiler, writes a file and reads it back.
 * .github/workflows/test.yml builds and runs it. */
#include "libparquet.h"

int main(void) {
    zp_row_writer_t writer = 0;
    zp_row_reader_t reader = 0;
    const uint8_t *data;
    size_t len;
    int ok = zp_row_writer_open_memory(&writer) == ZP_OK &&
             zp_row_writer_add_column(writer, "x", ZP_TYPE_INT32) == ZP_OK &&
             zp_row_writer_begin(writer) == ZP_OK &&
             zp_row_writer_set_int32(writer, 0, 5) == ZP_OK &&
             zp_row_writer_add_row(writer) == ZP_OK &&
             zp_row_writer_close(writer) == ZP_OK &&
             zp_row_writer_get_buffer(writer, &data, &len) == ZP_OK &&
             zp_row_reader_open_memory(data, len, &reader) == ZP_OK &&
             zp_row_reader_read_row_group(reader, 0) == ZP_OK &&
             zp_row_reader_next(reader) == ZP_OK &&
             zp_row_reader_get_int32(reader, 0) == 5;
    zp_row_reader_close(reader);
    zp_row_writer_free(writer);
    return !ok;
}
