import { describe, expect, test } from 'bun:test';
import { listBucketsXml, listObjectsXml, errorXml, copyObjectXml } from '../../api/src/s3/s3.xml.ts';
import { deleteObjectsXml, parseCopyResult, parseDeleteResult, parseErrorXml, parseListBuckets, parseListObjects } from '../src/xml.ts';

describe('S3 XML', () => {
  test('reads the bucket and object listings the API writes', () => {
    const buckets = parseListBuckets(listBucketsXml([{ name: 'logs', mtimeMs: Date.parse('2026-11-20T00:00:00Z') }]));
    expect(buckets).toEqual([{ name: 'logs', created: '2026-11-20T00:00:00.000Z' }]);

    const page = parseListObjects(listObjectsXml({
      bucket: 'logs',
      prefix: 'a',
      maxKeys: 10,
      truncated: true,
      objects: [{ key: 'a&b', size: 3, crc: 0xabc, mtimeMs: Date.parse('2026-11-20T00:00:00Z') }],
      delimiter: '/',
      prefixes: ['a/dir/'],
      nextToken: 'a&b',
    }));
    expect(page.name).toBe('logs');
    expect(page.prefix).toBe('a');
    expect(page.truncated).toBe(true);
    expect(page.nextToken).toBe('a&b');
    expect(page.prefixes).toEqual(['a/dir/']);
    expect(page.objects[0]).toMatchObject({ key: 'a&b', size: 3 });
  });

  test('reads error and copy XML, and writes a delete body the API can scan', () => {
    expect(parseErrorXml(errorXml('NoSuchKey', 'missing', '/logs/a'))).toEqual({ code: 'NoSuchKey', message: 'missing' });
    expect(parseCopyResult(copyObjectXml('"0000abcd"', '2026-11-20T00:00:00.000Z'))).toEqual({
      etag: '"0000abcd"',
      lastModified: '2026-11-20T00:00:00.000Z',
    });
    const xml = deleteObjectsXml(['a<b', 'c'], true);
    expect(xml).toContain('<Key>a&lt;b</Key>');
    expect(xml).toContain('<Quiet>true</Quiet>');
    expect(parseDeleteResult(`<DeleteResult><Deleted><Key>a&lt;b</Key></Deleted><Error><Key>c</Key><Code>AccessDenied</Code><Message>held</Message></Error></DeleteResult>`)).toEqual({
      deleted: ['a<b'],
      errors: [{ key: 'c', code: 'AccessDenied', message: 'held' }],
    });
  });
});
