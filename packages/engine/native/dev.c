#define _GNU_SOURCE
/* 设备上的块空间。
 * 开头 4 KiB 是盘头（魔数 S3DV、段长、段数、段表和数据区的起点）。
 * 接着是段表，每段 40 字节：编号、起始偏移、长度、已用长度、状态。
 * 数据区再按段长切成若干段。变长记录和键值存储都只是这些段的不同用法。
 */
#include "dev.h"

#include <errno.h>
#include <fcntl.h>
#include <stdlib.h>
#include <string.h>
#include <sys/stat.h>
#include <unistd.h>

#ifdef __linux__
#include <sys/ioctl.h>
#include <linux/fs.h>
#endif

#define DEV_MAGIC 0x56443353u /* 小端魔数，字节顺序是 "S3DV" */
#define DEV_VERSION 1u
#define DEV_SECTOR 4096u
#define DEV_ENTRY 40u

enum {
    OFF_MAGIC = 0,
    OFF_VERSION = 4,
    OFF_SECTOR = 8,
    OFF_SEGMENT_BYTES = 16,
    OFF_SEGMENT_COUNT = 24,
    OFF_TABLE = 32,
    OFF_DATA = 40,
    OFF_GENERATION = 48
};

typedef struct s3dfs_seg {
    uint64_t id;     /* 从 1 起的段编号 */
    uint64_t start;  /* 在设备上的字节偏移 */
    uint64_t length; /* 这一段的总长度 */
    uint64_t used;   /* 已经追加到的位置，段内偏移 */
    uint32_t state;
} s3dfs_seg;

struct s3dfs_dev {
    int fd;
    uint64_t segment_bytes;
    uint32_t segment_count;
    uint64_t table_off; /* 段表起点 */
    uint64_t data_off;  /* 第一段数据的起点 */
    uint64_t generation; /* 每次成功分配加一，便于看出段表写过 */
    s3dfs_seg *segs;
};

static void wr_u32(uint8_t *p, uint32_t v)
{
    p[0] = (uint8_t)v;
    p[1] = (uint8_t)(v >> 8);
    p[2] = (uint8_t)(v >> 16);
    p[3] = (uint8_t)(v >> 24);
}

static void wr_u64(uint8_t *p, uint64_t v)
{
    wr_u32(p, (uint32_t)v);
    wr_u32(p + 4, (uint32_t)(v >> 32));
}

static uint32_t rd_u32(const uint8_t *p)
{
    return (uint32_t)p[0] | ((uint32_t)p[1] << 8) | ((uint32_t)p[2] << 16) | ((uint32_t)p[3] << 24);
}

static uint64_t rd_u64(const uint8_t *p)
{
    return (uint64_t)rd_u32(p) | ((uint64_t)rd_u32(p + 4) << 32);
}

static int pwrite_fully(int fd, const void *data, size_t len, off_t at)
{
    const uint8_t *p = (const uint8_t *)data;
    size_t off = 0;
    while (off < len) {
        ssize_t n = pwrite(fd, p + off, len - off, at + (off_t)off);
        if (n < 0) {
            if (errno == EINTR) {
                continue;
            }
            return -1;
        }
        if (n == 0) {
            return -1;
        }
        off += (size_t)n;
    }
    return 0;
}

static int pread_fully(int fd, void *data, size_t len, off_t at)
{
    uint8_t *p = (uint8_t *)data;
    size_t off = 0;
    while (off < len) {
        ssize_t n = pread(fd, p + off, len - off, at + (off_t)off);
        if (n < 0) {
            if (errno == EINTR) {
                continue;
            }
            return -1;
        }
        if (n == 0) {
            return -1;
        }
        off += (size_t)n;
    }
    return 0;
}

/* 块设备用字节数 ioctl；普通文件用当前长度。都没有则返回 0。 */
static uint64_t device_size(int fd, const struct stat *st)
{
#ifdef __linux__
    if (S_ISBLK(st->st_mode)) {
        uint64_t bytes = 0;
        if (ioctl(fd, BLKGETSIZE64, &bytes) == 0 && bytes > 0) {
            return bytes;
        }
    }
#else
    (void)fd;
#endif
    if (S_ISREG(st->st_mode) && st->st_size > 0) {
        return (uint64_t)st->st_size;
    }
    return 0;
}

/* 扣掉 4 KiB 盘头和按 4 KiB 对齐的段表之后，还能放下多少整段。 */
static uint32_t fit_segments(uint64_t device_bytes, uint64_t segment_bytes, uint64_t *table_off, uint64_t *data_off)
{
    uint32_t count = 0;
    if (segment_bytes < DEV_SECTOR || device_bytes <= DEV_SECTOR) {
        return 0;
    }
    *table_off = DEV_SECTOR;
    for (;;) {
        uint64_t table_bytes = (uint64_t)(count + 1) * DEV_ENTRY;
        uint64_t table_span = (table_bytes + DEV_SECTOR - 1) & ~((uint64_t)DEV_SECTOR - 1);
        uint64_t data = *table_off + table_span;
        if (data + (uint64_t)(count + 1) * segment_bytes > device_bytes) {
            *data_off = data;
            return count;
        }
        count++;
        *data_off = data;
        if (count == 4096) {
            return count;
        }
    }
}

/* 把盘头写到设备偏移 0。分配或格式化之后调用。 */
static int write_super(s3dfs_dev *dev)
{
    uint8_t sector[DEV_SECTOR];
    memset(sector, 0, sizeof(sector));
    wr_u32(sector + OFF_MAGIC, DEV_MAGIC);
    wr_u32(sector + OFF_VERSION, DEV_VERSION);
    wr_u32(sector + OFF_SECTOR, DEV_SECTOR);
    wr_u64(sector + OFF_SEGMENT_BYTES, dev->segment_bytes);
    wr_u32(sector + OFF_SEGMENT_COUNT, dev->segment_count);
    wr_u64(sector + OFF_TABLE, dev->table_off);
    wr_u64(sector + OFF_DATA, dev->data_off);
    wr_u64(sector + OFF_GENERATION, dev->generation);
    if (pwrite_fully(dev->fd, sector, sizeof(sector), 0) != 0) {
        return S3DFS_DEV_ERR_IO;
    }
    return S3DFS_DEV_OK;
}

/* 把内存里的一段写回段表。布局是 id、start、length、used 各 8 字节，state 4 字节。 */
static int write_entry(s3dfs_dev *dev, uint32_t index)
{
    uint8_t raw[DEV_ENTRY];
    const s3dfs_seg *seg = &dev->segs[index];
    off_t at = (off_t)(dev->table_off + (uint64_t)index * DEV_ENTRY);
    memset(raw, 0, sizeof(raw));
    wr_u64(raw + 0, seg->id);
    wr_u64(raw + 8, seg->start);
    wr_u64(raw + 16, seg->length);
    wr_u64(raw + 24, seg->used);
    wr_u32(raw + 32, seg->state);
    if (pwrite_fully(dev->fd, raw, sizeof(raw), at) != 0) {
        return S3DFS_DEV_ERR_IO;
    }
    return S3DFS_DEV_OK;
}

static int read_entry(int fd, uint64_t table_off, uint32_t index, s3dfs_seg *seg)
{
    uint8_t raw[DEV_ENTRY];
    off_t at = (off_t)(table_off + (uint64_t)index * DEV_ENTRY);
    if (pread_fully(fd, raw, sizeof(raw), at) != 0) {
        return S3DFS_DEV_ERR_IO;
    }
    seg->id = rd_u64(raw + 0);
    seg->start = rd_u64(raw + 8);
    seg->length = rd_u64(raw + 16);
    seg->used = rd_u64(raw + 24);
    seg->state = rd_u32(raw + 32);
    return S3DFS_DEV_OK;
}

/* 按设备长度划段，段表先写，盘头最后写并 fsync。 */
static int format_device(s3dfs_dev *dev, uint64_t device_bytes, uint64_t segment_bytes)
{
    uint32_t i;
    dev->segment_bytes = segment_bytes;
    dev->segment_count = fit_segments(device_bytes, segment_bytes, &dev->table_off, &dev->data_off);
    dev->generation = 1;
    if (dev->segment_count == 0) {
        return S3DFS_DEV_ERR_ARGS;
    }
    dev->segs = (s3dfs_seg *)calloc(dev->segment_count, sizeof(s3dfs_seg));
    if (!dev->segs) {
        return S3DFS_DEV_ERR_NOMEM;
    }
    for (i = 0; i < dev->segment_count; i++) {
        dev->segs[i].id = (uint64_t)i + 1;
        dev->segs[i].start = dev->data_off + (uint64_t)i * segment_bytes;
        dev->segs[i].length = segment_bytes;
        dev->segs[i].used = 0;
        dev->segs[i].state = S3DFS_SEG_FREE;
        if (write_entry(dev, i) != S3DFS_DEV_OK) {
            return S3DFS_DEV_ERR_IO;
        }
    }
    if (write_super(dev) != S3DFS_DEV_OK) {
        return S3DFS_DEV_ERR_IO;
    }
    if (fsync(dev->fd) != 0) {
        return S3DFS_DEV_ERR_IO;
    }
    return S3DFS_DEV_OK;
}

/* 读盘头和段表。魔数或版本不对就拒绝打开。 */
static int load_device(s3dfs_dev *dev)
{
    uint8_t sector[DEV_SECTOR];
    uint32_t i;
    if (pread_fully(dev->fd, sector, sizeof(sector), 0) != 0) {
        return S3DFS_DEV_ERR_IO;
    }
    if (rd_u32(sector + OFF_MAGIC) != DEV_MAGIC || rd_u32(sector + OFF_VERSION) != DEV_VERSION) {
        return S3DFS_DEV_ERR_ARGS;
    }
    dev->segment_bytes = rd_u64(sector + OFF_SEGMENT_BYTES);
    dev->segment_count = rd_u32(sector + OFF_SEGMENT_COUNT);
    dev->table_off = rd_u64(sector + OFF_TABLE);
    dev->data_off = rd_u64(sector + OFF_DATA);
    dev->generation = rd_u64(sector + OFF_GENERATION);
    if (dev->segment_count == 0 || dev->segment_count > 4096 || dev->segment_bytes < DEV_SECTOR) {
        return S3DFS_DEV_ERR_ARGS;
    }
    dev->segs = (s3dfs_seg *)calloc(dev->segment_count, sizeof(s3dfs_seg));
    if (!dev->segs) {
        return S3DFS_DEV_ERR_NOMEM;
    }
    for (i = 0; i < dev->segment_count; i++) {
        if (read_entry(dev->fd, dev->table_off, i, &dev->segs[i]) != S3DFS_DEV_OK) {
            return S3DFS_DEV_ERR_IO;
        }
    }
    return S3DFS_DEV_OK;
}

static s3dfs_seg *find_seg(s3dfs_dev *dev, uint64_t id)
{
    uint32_t i;
    for (i = 0; i < dev->segment_count; i++) {
        if (dev->segs[i].id == id) {
            return &dev->segs[i];
        }
    }
    return NULL;
}

int s3dfs_dev_open(const char *path, const s3dfs_dev_options *opt, s3dfs_dev **out)
{
    struct stat st;
    s3dfs_dev *dev;
    uint64_t bytes;
    uint64_t segment_bytes;
    int format;
    if (!path || !out) {
        return S3DFS_DEV_ERR_ARGS;
    }
    segment_bytes = opt && opt->segment_bytes ? opt->segment_bytes : (1ull << 30);
    format = opt ? opt->format : 0;
    dev = (s3dfs_dev *)calloc(1, sizeof(*dev));
    if (!dev) {
        return S3DFS_DEV_ERR_NOMEM;
    }
    dev->fd = open(path, O_RDWR | O_CREAT, 0644);
    if (dev->fd < 0) {
        free(dev);
        return S3DFS_DEV_ERR_IO;
    }
    if (fstat(dev->fd, &st) != 0) {
        s3dfs_dev_close(dev);
        return S3DFS_DEV_ERR_IO;
    }
    bytes = device_size(dev->fd, &st);
    if (bytes == 0 && opt && opt->device_bytes > 0 && S_ISREG(st.st_mode)) {
        if (ftruncate(dev->fd, (off_t)opt->device_bytes) != 0) {
            s3dfs_dev_close(dev);
            return S3DFS_DEV_ERR_IO;
        }
        bytes = opt->device_bytes;
        format = 1;
    }
    if (bytes == 0) {
        s3dfs_dev_close(dev);
        return S3DFS_DEV_ERR_ARGS;
    }
    if (format) {
        if (format_device(dev, bytes, segment_bytes) != S3DFS_DEV_OK) {
            s3dfs_dev_close(dev);
            return S3DFS_DEV_ERR_IO;
        }
    } else if (load_device(dev) != S3DFS_DEV_OK) {
        s3dfs_dev_close(dev);
        return S3DFS_DEV_ERR_ARGS;
    }
    *out = dev;
    return S3DFS_DEV_OK;
}

int s3dfs_dev_alloc(s3dfs_dev *dev, uint32_t kind, uint64_t *id, uint64_t *start, uint64_t *length)
{
    uint32_t i;
    if (!dev || !id || (kind != S3DFS_SEG_DATA && kind != S3DFS_SEG_KV)) {
        return S3DFS_DEV_ERR_ARGS;
    }
    for (i = 0; i < dev->segment_count; i++) {
        s3dfs_seg *seg = &dev->segs[i];
        if (seg->state != S3DFS_SEG_FREE) {
            continue;
        }
        seg->state = kind;
        seg->used = 0;
        dev->generation++;
        /* 段表和盘头落盘之后才把这段交给调用方，避免崩溃后两处同时认为这段空闲。 */
        if (write_entry(dev, i) != S3DFS_DEV_OK || write_super(dev) != S3DFS_DEV_OK || fsync(dev->fd) != 0) {
            seg->state = S3DFS_SEG_FREE;
            return S3DFS_DEV_ERR_IO;
        }
        *id = seg->id;
        if (start) {
            *start = seg->start;
        }
        if (length) {
            *length = seg->length;
        }
        return S3DFS_DEV_OK;
    }
    return S3DFS_DEV_ERR_FULL;
}

int s3dfs_dev_append(s3dfs_dev *dev, uint64_t id, const void *data, uint32_t len, uint64_t *at)
{
    s3dfs_seg *seg;
    uint32_t index;
    if (!dev || (!data && len) || len == 0) {
        return S3DFS_DEV_ERR_ARGS;
    }
    seg = find_seg(dev, id);
    if (!seg || (seg->state != S3DFS_SEG_DATA && seg->state != S3DFS_SEG_KV)) {
        return S3DFS_DEV_ERR_ARGS;
    }
    if (seg->used + len > seg->length) {
        return S3DFS_DEV_ERR_FULL;
    }
    /* 先写字节，再推进已用长度。写失败时游标不动。 */
    if (pwrite_fully(dev->fd, data, len, (off_t)(seg->start + seg->used)) != 0) {
        return S3DFS_DEV_ERR_IO;
    }
    if (at) {
        *at = seg->used;
    }
    seg->used += len;
    index = (uint32_t)(seg - dev->segs);
    if (write_entry(dev, index) != S3DFS_DEV_OK) {
        seg->used -= len;
        return S3DFS_DEV_ERR_IO;
    }
    return S3DFS_DEV_OK;
}

int s3dfs_dev_pread(s3dfs_dev *dev, uint64_t id, uint64_t off, void *buf, uint32_t len)
{
    s3dfs_seg *seg;
    if (!dev || !buf || len == 0) {
        return S3DFS_DEV_ERR_ARGS;
    }
    seg = find_seg(dev, id);
    if (!seg || seg->state == S3DFS_SEG_FREE || off + len > seg->used) {
        return S3DFS_DEV_ERR_ARGS;
    }
    if (pread_fully(dev->fd, buf, len, (off_t)(seg->start + off)) != 0) {
        return S3DFS_DEV_ERR_IO;
    }
    return S3DFS_DEV_OK;
}

int s3dfs_dev_claim(s3dfs_dev *dev, uint64_t id, uint32_t kind)
{
    s3dfs_seg *seg;
    if (!dev || !id || (kind != S3DFS_SEG_DATA && kind != S3DFS_SEG_KV)) {
        return S3DFS_DEV_ERR_ARGS;
    }
    seg = find_seg(dev, id);
    if (!seg) {
        return S3DFS_DEV_ERR_FULL;
    }
    if (seg->state != S3DFS_SEG_FREE) {
        return S3DFS_DEV_ERR_ARGS;
    }
    seg->state = kind;
    seg->used = 0;
    dev->generation++;
    if (write_entry(dev, (uint32_t)(seg - dev->segs)) != S3DFS_DEV_OK || write_super(dev) != S3DFS_DEV_OK || fsync(dev->fd) != 0) {
        seg->state = S3DFS_SEG_FREE;
        return S3DFS_DEV_ERR_IO;
    }
    return S3DFS_DEV_OK;
}

int s3dfs_dev_set_used(s3dfs_dev *dev, uint64_t id, uint64_t used)
{
    s3dfs_seg *seg;
    if (!dev || !id) {
        return S3DFS_DEV_ERR_ARGS;
    }
    seg = find_seg(dev, id);
    if (!seg || seg->state == S3DFS_SEG_FREE) {
        return S3DFS_DEV_ERR_ARGS;
    }
    if (used > seg->length) {
        return S3DFS_DEV_ERR_FULL;
    }
    seg->used = used;
    return write_entry(dev, (uint32_t)(seg - dev->segs));
}

int s3dfs_dev_locate(const s3dfs_dev *dev, uint64_t id, uint64_t *start, uint64_t *length, uint64_t *used, uint32_t *state)
{
    uint32_t i;
    if (!dev || !id) {
        return S3DFS_DEV_ERR_ARGS;
    }
    for (i = 0; i < dev->segment_count; i++) {
        if (dev->segs[i].id != id) {
            continue;
        }
        if (start) {
            *start = dev->segs[i].start;
        }
        if (length) {
            *length = dev->segs[i].length;
        }
        if (used) {
            *used = dev->segs[i].used;
        }
        if (state) {
            *state = dev->segs[i].state;
        }
        return S3DFS_DEV_OK;
    }
    return S3DFS_DEV_ERR_ARGS;
}

int s3dfs_dev_seal(s3dfs_dev *dev, uint64_t id)
{
    s3dfs_seg *seg;
    if (!dev) {
        return S3DFS_DEV_ERR_ARGS;
    }
    seg = find_seg(dev, id);
    if (!seg || (seg->state != S3DFS_SEG_DATA && seg->state != S3DFS_SEG_KV)) {
        return S3DFS_DEV_ERR_ARGS;
    }
    seg->state = S3DFS_SEG_SEALED; /* 封存后 append 会拒绝 */
    if (write_entry(dev, (uint32_t)(seg - dev->segs)) != S3DFS_DEV_OK || fsync(dev->fd) != 0) {
        return S3DFS_DEV_ERR_IO;
    }
    return S3DFS_DEV_OK;
}

int s3dfs_dev_reclaim(s3dfs_dev *dev, uint64_t id)
{
    s3dfs_seg *seg;
    if (!dev) {
        return S3DFS_DEV_ERR_ARGS;
    }
    seg = find_seg(dev, id);
    if (!seg || seg->state == S3DFS_SEG_FREE) {
        return S3DFS_DEV_ERR_ARGS;
    }
    seg->state = S3DFS_SEG_FREE;
    seg->used = 0; /* 字节不擦，下次分配从偏移 0 覆盖 */
    if (write_entry(dev, (uint32_t)(seg - dev->segs)) != S3DFS_DEV_OK || fsync(dev->fd) != 0) {
        return S3DFS_DEV_ERR_IO;
    }
    return S3DFS_DEV_OK;
}

int s3dfs_dev_sync(s3dfs_dev *dev)
{
    if (!dev) {
        return S3DFS_DEV_ERR_ARGS;
    }
    if (fsync(dev->fd) != 0) {
        return S3DFS_DEV_ERR_IO;
    }
    return S3DFS_DEV_OK;
}

void s3dfs_dev_close(s3dfs_dev *dev)
{
    if (!dev) {
        return;
    }
    if (dev->fd >= 0) {
        fsync(dev->fd);
        close(dev->fd);
    }
    free(dev->segs);
    free(dev);
}

uint32_t s3dfs_dev_segment_count(const s3dfs_dev *dev)
{
    return dev ? dev->segment_count : 0;
}

uint64_t s3dfs_dev_segment_bytes(const s3dfs_dev *dev)
{
    return dev ? dev->segment_bytes : 0;
}

uint64_t s3dfs_dev_segment_used(const s3dfs_dev *dev, uint64_t id)
{
    uint32_t i;
    if (!dev) {
        return 0;
    }
    for (i = 0; i < dev->segment_count; i++) {
        if (dev->segs[i].id == id) {
            return dev->segs[i].used;
        }
    }
    return 0;
}
