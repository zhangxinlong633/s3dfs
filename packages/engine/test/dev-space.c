#include "../native/dev.h"

#include <stdio.h>
#include <string.h>
#include <unistd.h>

static void expect(int cond, const char *msg)
{
    if (!cond) {
        fprintf(stderr, "fail: %s\n", msg);
        _exit(1);
    }
}

int main(void)
{
    char path[] = "/tmp/s3dfs-dev-XXXXXX";
    int tmp = mkstemp(path);
    s3dfs_dev_options opt;
    s3dfs_dev *dev = NULL;
    s3dfs_dev *again = NULL;
    uint64_t data_id = 0, kv_id = 0, start = 0, length = 0, at = 0;
    char buf[8];
    expect(tmp >= 0, "temp file");
    close(tmp);

    memset(&opt, 0, sizeof(opt));
    opt.segment_bytes = 64 * 1024;
    opt.device_bytes = 512 * 1024;
    opt.format = 1;
    expect(s3dfs_dev_open(path, &opt, &dev) == S3DFS_DEV_OK, "format open");
    expect(s3dfs_dev_segment_count(dev) >= 2, "at least two segments");

    expect(s3dfs_dev_alloc(dev, S3DFS_SEG_DATA, &data_id, &start, &length) == S3DFS_DEV_OK, "alloc data");
    expect(length == opt.segment_bytes, "data segment length");
    expect(s3dfs_dev_alloc(dev, S3DFS_SEG_KV, &kv_id, NULL, NULL) == S3DFS_DEV_OK, "alloc kv");
    expect(s3dfs_dev_append(dev, data_id, "hello", 5, &at) == S3DFS_DEV_OK, "append");
    expect(at == 0, "first append offset");
    expect(s3dfs_dev_append(dev, kv_id, "kv", 2, &at) == S3DFS_DEV_OK, "append kv");
    expect(s3dfs_dev_sync(dev) == S3DFS_DEV_OK, "sync");
    s3dfs_dev_close(dev);

    opt.format = 0;
    opt.device_bytes = 0;
    expect(s3dfs_dev_open(path, &opt, &again) == S3DFS_DEV_OK, "reopen");
    expect(s3dfs_dev_segment_used(again, data_id) == 5, "data cursor survived");
    expect(s3dfs_dev_pread(again, data_id, 0, buf, 5) == S3DFS_DEV_OK, "read data");
    expect(memcmp(buf, "hello", 5) == 0, "bytes on device");
    expect(s3dfs_dev_pread(again, kv_id, 0, buf, 2) == S3DFS_DEV_OK, "read kv");
    expect(memcmp(buf, "kv", 2) == 0, "kv bytes");
    expect(s3dfs_dev_seal(again, data_id) == S3DFS_DEV_OK, "seal");
    expect(s3dfs_dev_append(again, data_id, "x", 1, NULL) == S3DFS_DEV_ERR_ARGS, "sealed rejects append");
    expect(s3dfs_dev_reclaim(again, data_id) == S3DFS_DEV_OK, "reclaim");
    expect(s3dfs_dev_alloc(again, S3DFS_SEG_DATA, &data_id, NULL, NULL) == S3DFS_DEV_OK, "alloc after reclaim");
    s3dfs_dev_close(again);
    unlink(path);
    printf("ok dev-space\n");
    return 0;
}
