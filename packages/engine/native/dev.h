#ifndef S3DFS_DEV_H
#define S3DFS_DEV_H

#include <stddef.h>
#include <stdint.h>

#ifdef __cplusplus
extern "C" {
#endif

#define S3DFS_DEV_OK        0
#define S3DFS_DEV_ERR       -1
#define S3DFS_DEV_ERR_IO    -3
#define S3DFS_DEV_ERR_ARGS  -4
#define S3DFS_DEV_ERR_NOMEM -5
#define S3DFS_DEV_ERR_FULL  -6

/* 段的状态。空闲才能再分配；DATA 放变长记录，KV 放键值日志或排序表。 */
#define S3DFS_SEG_FREE   0
#define S3DFS_SEG_DATA   1
#define S3DFS_SEG_KV     2
#define S3DFS_SEG_SEALED 3 /* 已封存，不再追加，回收前仍占着这段空间 */

typedef struct s3dfs_dev s3dfs_dev;

typedef struct s3dfs_dev_options {
    uint64_t segment_bytes; /* 每段字节数，0 表示默认 1 GiB */
    uint64_t device_bytes;  /* 路径是空文件时，先把它扩到这个大小再格式化 */
    int format;             /* 非 0：没有盘头魔数时写出新的段表 */
} s3dfs_dev_options;

/* 打开块设备或当作设备用的普通文件。两种路径都用 pwrite/pread。 */
int s3dfs_dev_open(const char *path, const s3dfs_dev_options *opt, s3dfs_dev **out);

/* 领一段空闲空间。段表先落盘，调用方才开始往这段里写。kind 取 DATA 或 KV。 */
int s3dfs_dev_alloc(s3dfs_dev *dev, uint32_t kind, uint64_t *id, uint64_t *start, uint64_t *length);

/* 往 DATA 或 KV 段的尾部追加。字节写到设备上之后，才把已用长度往前移。at 返回这段内的起始偏移。 */
int s3dfs_dev_append(s3dfs_dev *dev, uint64_t id, const void *data, uint32_t len, uint64_t *at);

/* 按段内偏移读取已经追加过的字节。 */
int s3dfs_dev_pread(s3dfs_dev *dev, uint64_t id, uint64_t off, void *buf, uint32_t len);

/* 指定编号领一段空闲空间。块层用自己的 block id 时走这里，段号和 block id 相同。 */
int s3dfs_dev_claim(s3dfs_dev *dev, uint64_t id, uint32_t kind);

/* 记下这段已经写到的位置。字节先落到设备上，再改这个游标。 */
int s3dfs_dev_set_used(s3dfs_dev *dev, uint64_t id, uint64_t used);

/* 查出一段的起点、长度、已用长度和状态。起点是设备上的字节偏移。 */
int s3dfs_dev_locate(const s3dfs_dev *dev, uint64_t id, uint64_t *start, uint64_t *length, uint64_t *used, uint32_t *state);

/* 停止追加。这段仍算占用，直到 reclaim。 */
int s3dfs_dev_seal(s3dfs_dev *dev, uint64_t id);

/* 把占用的段还回空闲列表。DATA、KV、SEALED 都可以。原字节留在盘上，下次分配再覆盖。 */
int s3dfs_dev_reclaim(s3dfs_dev *dev, uint64_t id);

/* 把设备和段表刷到稳定存储。 */
int s3dfs_dev_sync(s3dfs_dev *dev);
void s3dfs_dev_close(s3dfs_dev *dev);

uint32_t s3dfs_dev_segment_count(const s3dfs_dev *dev);
uint64_t s3dfs_dev_segment_bytes(const s3dfs_dev *dev);
uint64_t s3dfs_dev_segment_used(const s3dfs_dev *dev, uint64_t id);

#ifdef __cplusplus
}
#endif

#endif
