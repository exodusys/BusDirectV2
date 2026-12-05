// Accès à R2 depuis GitHub Actions (API compatible S3), avec la même interface que le binding du Worker.
import { S3Client, GetObjectCommand, PutObjectCommand, HeadObjectCommand, ListObjectsV2Command, DeleteObjectsCommand } from '@aws-sdk/client-s3';

export function r2Bucket() {
  const { R2_ACCOUNT_ID, R2_ACCESS_KEY_ID, R2_SECRET_ACCESS_KEY, R2_BUCKET = 'busdirect-gtfs' } = process.env;
  if (!R2_ACCOUNT_ID || !R2_ACCESS_KEY_ID || !R2_SECRET_ACCESS_KEY) throw new Error('Secrets R2_ACCOUNT_ID, R2_ACCESS_KEY_ID et R2_SECRET_ACCESS_KEY manquants');
  const s3 = new S3Client({ region: 'auto', endpoint: `https://${R2_ACCOUNT_ID}.r2.cloudflarestorage.com`,
    credentials: { accessKeyId: R2_ACCESS_KEY_ID, secretAccessKey: R2_SECRET_ACCESS_KEY } });
  const Bucket = R2_BUCKET;
  const notFound = (e) => e?.$metadata?.httpStatusCode === 404 || e?.name === 'NoSuchKey' || e?.name === 'NotFound';
  const wrap = (r) => {
    const body = r.Body.transformToWebStream();
    return { body, size: r.ContentLength, arrayBuffer: () => new Response(body).arrayBuffer(), text: () => new Response(body).text(), json: () => new Response(body).json() };
  };
  const toBuf = async (v) => typeof v === 'string' ? Buffer.from(v) : v instanceof ReadableStream ? Buffer.from(await new Response(v).arrayBuffer()) : Buffer.from(v instanceof ArrayBuffer ? new Uint8Array(v) : v);
  return {
    async head(Key) { try { const r = await s3.send(new HeadObjectCommand({ Bucket, Key })); return { size: r.ContentLength }; } catch (e) { if (notFound(e)) return null; throw e; } },
    async get(Key, o) {
      const Range = o?.range ? `bytes=${o.range.offset}-${o.range.offset + o.range.length - 1}` : undefined;
      try { return wrap(await s3.send(new GetObjectCommand({ Bucket, Key, Range }))); } catch (e) { if (notFound(e)) return null; throw e; }
    },
    async put(Key, v, opts = {}) {
      await s3.send(new PutObjectCommand({ Bucket, Key, Body: await toBuf(v), ContentType: opts.httpMetadata?.contentType || 'application/json', Metadata: opts.customMetadata }));
    },
    async list({ prefix = '', cursor, limit = 1000 } = {}) {
      const r = await s3.send(new ListObjectsV2Command({ Bucket, Prefix: prefix, ContinuationToken: cursor, MaxKeys: limit }));
      return { objects: (r.Contents || []).map((o) => ({ key: o.Key, size: o.Size })), truncated: !!r.IsTruncated, cursor: r.NextContinuationToken };
    },
    async delete(keys) {
      keys = [].concat(keys);
      for (let i = 0; i < keys.length; i += 1000)
        await s3.send(new DeleteObjectsCommand({ Bucket, Delete: { Objects: keys.slice(i, i + 1000).map((Key) => ({ Key })) } }));
    },
  };
}
