"""Lean, stdlib-only S3 client (raw HTTPS + SigV4 + multipart upload), used to
avoid boto3's per-thread-client memory cost under the free-threaded build. One
http.client connection per worker thread (connections are not shared), so it is
free-threading-safe by construction. Implements the Storage / MultipartUpload
protocols so the archiver core uses it unchanged.

Credentials come from the standard Lambda env vars (AWS_ACCESS_KEY_ID,
AWS_SECRET_ACCESS_KEY, AWS_SESSION_TOKEN). Bodies are sent/received without a
content hash (x-amz-content-sha256: UNSIGNED-PAYLOAD) to avoid hashing 5-10 MB
payloads.
"""
import datetime
import hashlib
import hmac
import http.client
import os
import threading
import urllib.parse
import xml.etree.ElementTree as ET
from concurrent.futures import ThreadPoolExecutor

from .storage import MultipartUpload, Storage

_ALGO = "AWS4-HMAC-SHA256"
_UNSIGNED = "UNSIGNED-PAYLOAD"


def _sha256_hex(b: bytes) -> str:
    return hashlib.sha256(b).hexdigest()


def _signing_key(secret: str, datestamp: str, region: str, service: str = "s3") -> bytes:
    k = hmac.new(("AWS4" + secret).encode(), datestamp.encode(), hashlib.sha256).digest()
    for part in (region, service, "aws4_request"):
        k = hmac.new(k, part.encode(), hashlib.sha256).digest()
    return k


def _enc_path(key: str) -> str:
    return "/".join(urllib.parse.quote(seg, safe="") for seg in key.split("/"))


def _canonical_query(query: dict) -> str:
    return "&".join(
        f"{urllib.parse.quote(k, safe='')}={urllib.parse.quote(v, safe='')}"
        for k, v in sorted(query.items()))


def _canonical_request(method: str, canon_uri: str, query: dict, headers: dict) -> str:
    canon_headers = "".join(f"{k}:{headers[k]}\n" for k in sorted(headers))
    signed = ";".join(sorted(headers))
    return "\n".join([method, canon_uri, _canonical_query(query),
                      canon_headers, signed, _UNSIGNED])


class _Endpoint:
    """Resolves host/port/scheme and request path style. With endpoint_url set
    (MinIO) we use path-style http; otherwise virtual-hosted-style HTTPS S3."""

    def __init__(self, bucket: str, endpoint_url: str | None, region: str):
        self.bucket = bucket
        self.region = region
        if endpoint_url:
            u = urllib.parse.urlparse(endpoint_url)
            self.use_tls = u.scheme == "https"
            self.host = u.hostname
            self.port = u.port or (443 if self.use_tls else 80)
            self.path_style = True
        else:
            self.use_tls = True
            self.host = f"{bucket}.s3.{region}.amazonaws.com"
            self.port = 443
            self.path_style = False

    @property
    def host_header(self) -> str:
        default = 443 if self.use_tls else 80
        return self.host if self.port == default else f"{self.host}:{self.port}"

    def canon_uri(self, key: str) -> str:
        if self.path_style:
            return "/" + _enc_path(f"{self.bucket}/{key}" if key else self.bucket)
        return "/" + _enc_path(key)


class _Conn(threading.local):
    """Per-thread keep-alive connection holder (http.client conns aren't shared)."""
    conn = None


class RawS3Storage(Storage):
    def __init__(self, bucket: str, endpoint_url: str | None = None,
                 region: str = "us-east-1"):
        self._ep = _Endpoint(bucket, endpoint_url, region)
        self._access = os.environ["AWS_ACCESS_KEY_ID"]
        self._secret = os.environ["AWS_SECRET_ACCESS_KEY"]
        self._token = os.environ.get("AWS_SESSION_TOKEN")
        self._tls = _Conn()

    def _new_conn(self):
        if self._ep.use_tls:
            return http.client.HTTPSConnection(self._ep.host, self._ep.port, timeout=60)
        return http.client.HTTPConnection(self._ep.host, self._ep.port, timeout=60)

    def _signed(self, method, key, query, body):
        """Build the signed (url, headers) for one request. Shared by _request
        (reads the whole body) and get_object_into (streams the body into a slab)."""
        now = datetime.datetime.now(datetime.UTC)
        amzdate = now.strftime("%Y%m%dT%H%M%SZ")
        datestamp = now.strftime("%Y%m%d")
        headers = {"host": self._ep.host_header,
                   "x-amz-content-sha256": _UNSIGNED, "x-amz-date": amzdate}
        if self._token:
            headers["x-amz-security-token"] = self._token
        canon_uri = self._ep.canon_uri(key)
        cr = _canonical_request(method, canon_uri, query, headers)
        scope = f"{datestamp}/{self._ep.region}/s3/aws4_request"
        sts = "\n".join([_ALGO, amzdate, scope, _sha256_hex(cr.encode())])
        sig = hmac.new(_signing_key(self._secret, datestamp, self._ep.region),
                       sts.encode(), hashlib.sha256).hexdigest()
        signed = ";".join(sorted(headers))
        headers["Authorization"] = (f"{_ALGO} Credential={self._access}/{scope}, "
                                    f"SignedHeaders={signed}, Signature={sig}")
        url = canon_uri + ("?" + _canonical_query(query) if query else "")
        return url, headers

    def _request(self, method, key, query=None, body=b""):
        query = query or {}
        url, headers = self._signed(method, key, query or {}, body)

        for attempt in (1, 2):
            conn = self._tls.conn or self._new_conn()
            self._tls.conn = conn
            try:
                conn.request(method, url, body=body, headers=headers)
                resp = conn.getresponse()
                data = resp.read()
                if resp.status >= 500:
                    raise OSError(f"S3 {resp.status}: {data[:200]!r}")
                if resp.status >= 400:
                    raise OSError(f"S3 {method} {key} -> {resp.status}: {data[:300]!r}")
                return resp.status, {k.lower(): v for k, v in resp.getheaders()}, data
            except (http.client.HTTPException, OSError):
                try:
                    conn.close()
                finally:
                    self._tls.conn = None
                if attempt == 2:
                    raise

    def list_keys(self, prefix: str) -> list[str]:
        keys, token = [], None
        ns = "{http://s3.amazonaws.com/doc/2006-03-01/}"
        while True:
            q = {"list-type": "2", "prefix": prefix}
            if token:
                q["continuation-token"] = token
            _, _, body = self._request("GET", "", query=q)
            root = ET.fromstring(body)
            for c in root.findall(f"{ns}Contents"):
                k = c.findtext(f"{ns}Key")
                if k and not k.endswith("/"):
                    keys.append(k)
            if root.findtext(f"{ns}IsTruncated") == "true":
                token = root.findtext(f"{ns}NextContinuationToken")
            else:
                return keys

    def get_object(self, key: str) -> bytes:
        _, _, data = self._request("GET", key)
        return data

    def get_object_into(self, key: str, buf: bytearray) -> tuple[bytes | None, int]:
        """Zero-copy GET. If the object fits `buf`, stream its body straight into
        the slab via readinto and return (None, n) -- no fresh per-object bytes are
        allocated, which is the whole point of the pool. If the object is larger
        than the slab, read it into fresh bytes from the *same* response and return
        (data, n); the caller then uses `data` and leaves the slab unused. This
        keeps correctness for any object size without a wasted request."""
        url, headers = self._signed("GET", key, {}, b"")
        for attempt in (1, 2):
            conn = self._tls.conn or self._new_conn()
            self._tls.conn = conn
            try:
                conn.request("GET", url, body=b"", headers=headers)
                resp = conn.getresponse()
                if resp.status >= 400:
                    data = resp.read()
                    raise OSError(f"S3 GET {key} -> {resp.status}: {data[:300]!r}")
                clen = int(resp.getheader("Content-Length", "-1"))
                if 0 <= clen <= len(buf):
                    mv = memoryview(buf)
                    total = 0
                    while total < clen:
                        n = resp.readinto(mv[total:clen])
                        if n == 0:
                            break
                        total += n
                    if total != clen:  # premature EOF -> retry rather than truncate
                        raise OSError(f"S3 GET {key}: short read {total}/{clen}")
                    return None, total
                data = resp.read()  # object exceeds the slab: fall back to fresh bytes
                return data, len(data)
            except (http.client.HTTPException, OSError):
                try:
                    conn.close()
                finally:
                    self._tls.conn = None
                if attempt == 2:
                    raise

    def open_multipart_upload(self, key: str, n_upload: int = 4) -> MultipartUpload:
        return RawS3MultipartUpload(self, key, n_upload)


class RawS3MultipartUpload(MultipartUpload):
    def __init__(self, storage: RawS3Storage, key: str, n_upload: int):
        self._s = storage
        self._key = key
        ns = "{http://s3.amazonaws.com/doc/2006-03-01/}"
        _, _, body = storage._request("POST", key, query={"uploads": ""})
        self._upload_id = ET.fromstring(body).findtext(f"{ns}UploadId")
        self._pool = ThreadPoolExecutor(max_workers=n_upload)
        self._inflight = threading.BoundedSemaphore(n_upload * 2)
        self._futures = []

    def _do_part(self, part_no: int, data: bytes) -> str:
        _, hdrs, _ = self._s._request(
            "PUT", self._key,
            query={"partNumber": str(part_no), "uploadId": self._upload_id}, body=data)
        return hdrs["etag"]

    def upload_part(self, part_no: int, data: bytes) -> None:
        self._inflight.acquire()
        fut = self._pool.submit(self._do_part, part_no, data)
        fut.add_done_callback(lambda f: self._inflight.release())
        self._futures.append((part_no, fut))

    def complete(self) -> None:
        try:
            parts = sorted(((pn, fut.result()) for pn, fut in self._futures))
            xml = ("<CompleteMultipartUpload>" + "".join(
                f"<Part><PartNumber>{pn}</PartNumber><ETag>{etag}</ETag></Part>"
                for pn, etag in parts) + "</CompleteMultipartUpload>")
            self._s._request("POST", self._key,
                             query={"uploadId": self._upload_id}, body=xml.encode())
        finally:
            self._pool.shutdown()

    def abort(self) -> None:
        self._pool.shutdown(cancel_futures=True)
        try:
            self._s._request("DELETE", self._key, query={"uploadId": self._upload_id})
        except OSError:
            pass
