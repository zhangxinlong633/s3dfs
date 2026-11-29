export function escapeXml(value: string): string {
  return value
    .replaceAll('&', '&amp;')
    .replaceAll('<', '&lt;')
    .replaceAll('>', '&gt;')
    .replaceAll('"', '&quot;')
    .replaceAll("'", '&apos;');
}

export function unescapeXml(value: string): string {
  return value
    .replaceAll('&lt;', '<')
    .replaceAll('&gt;', '>')
    .replaceAll('&quot;', '"')
    .replaceAll('&apos;', "'")
    .replaceAll('&amp;', '&');
}

function tag(body: string, name: string): string {
  return unescapeXml(new RegExp(`<${name}>([^<]*)</${name}>`).exec(body)?.[1] ?? '');
}

export interface ListedBucket {
  name: string;
  created: string;
}

export function parseListBuckets(xml: string): ListedBucket[] {
  return [...xml.matchAll(/<Bucket>([\s\S]*?)<\/Bucket>/g)]
    .map((match) => ({
      name: tag(match[1] ?? '', 'Name'),
      created: tag(match[1] ?? '', 'CreationDate'),
    }))
    .filter((bucket) => bucket.name.length > 0);
}

export interface ListedObject {
  key: string;
  size: number;
  etag: string;
  lastModified: string;
}

export interface ListObjectsPage {
  name: string;
  prefix: string;
  truncated: boolean;
  nextToken?: string;
  objects: ListedObject[];
  prefixes: string[];
}

export function parseListObjects(xml: string): ListObjectsPage {
  const objects = [...xml.matchAll(/<Contents>([\s\S]*?)<\/Contents>/g)].map((match) => {
    const body = match[1] ?? '';
    return {
      key: tag(body, 'Key'),
      size: Number(tag(body, 'Size') || '0'),
      etag: tag(body, 'ETag'),
      lastModified: tag(body, 'LastModified'),
    };
  });
  const prefixes = [...xml.matchAll(/<CommonPrefixes>([\s\S]*?)<\/CommonPrefixes>/g)]
    .map((match) => tag(match[1] ?? '', 'Prefix'))
    .filter((prefix) => prefix.length > 0);
  const nextToken = tag(xml, 'NextContinuationToken');
  const firstPrefix = /<Prefix>([^<]*)<\/Prefix>/.exec(xml)?.[1] ?? '';
  return {
    name: tag(xml, 'Name'),
    prefix: unescapeXml(firstPrefix),
    truncated: /<IsTruncated>\s*true\s*<\/IsTruncated>/i.test(xml),
    nextToken: nextToken || undefined,
    objects,
    prefixes,
  };
}

export function parseErrorXml(xml: string): { code: string; message: string } | undefined {
  if (!xml.includes('<Code>')) {
    return undefined;
  }
  const code = tag(xml, 'Code');
  if (!code) {
    return undefined;
  }
  return { code, message: tag(xml, 'Message') || code };
}

export function parseCopyResult(xml: string): { etag: string; lastModified: string } {
  return { etag: tag(xml, 'ETag'), lastModified: tag(xml, 'LastModified') };
}

export interface DeleteResult {
  deleted: string[];
  errors: { key: string; code: string; message: string }[];
}

export function parseDeleteResult(xml: string): DeleteResult {
  const deleted = [...xml.matchAll(/<Deleted>([\s\S]*?)<\/Deleted>/g)]
    .map((match) => tag(match[1] ?? '', 'Key'))
    .filter((key) => key.length > 0);
  const errors = [...xml.matchAll(/<Error>([\s\S]*?)<\/Error>/g)].map((match) => {
    const body = match[1] ?? '';
    return { key: tag(body, 'Key'), code: tag(body, 'Code'), message: tag(body, 'Message') };
  });
  return { deleted, errors };
}

export function deleteObjectsXml(keys: string[], quiet: boolean): string {
  const rows = keys.map((key) => `<Object><Key>${escapeXml(key)}</Key></Object>`).join('');
  const quietTag = quiet ? '<Quiet>true</Quiet>' : '';
  return `<?xml version="1.0" encoding="UTF-8"?><Delete>${quietTag}${rows}</Delete>`;
}
