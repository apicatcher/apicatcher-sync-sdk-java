package com.apicatcher.sync;

import com.google.gson.JsonArray;
import com.google.gson.JsonObject;
import java.time.Instant;
import java.time.format.DateTimeFormatter;
import java.io.ByteArrayOutputStream;
import java.io.ByteArrayInputStream;
import java.io.IOException;
import java.util.Base64;
import java.util.zip.GZIPInputStream;
import java.util.zip.InflaterInputStream;
import org.brotli.dec.BrotliInputStream;
import java.nio.charset.StandardCharsets;
import java.util.Iterator;

/**
 * Responsible for collecting WebSocket streaming fragments and assembling them into the standard HAR 1.2 Entry format.
 */
public class HarEntryBuilder {
    private final JsonObject harEntry;
    private final JsonObject request;
    private final JsonObject response;

    private final ByteArrayOutputStream reqBodyBytes;
    private final ByteArrayOutputStream resBodyBytes;

    public HarEntryBuilder(JsonObject reqStartPayload, long timestamp) {
        this.harEntry = new JsonObject();
        this.request = new JsonObject();
        this.response = new JsonObject();

        this.reqBodyBytes = new ByteArrayOutputStream();
        this.resBodyBytes = new ByteArrayOutputStream();

        // Initialize default HAR Entry fields
        String startedDateTime = DateTimeFormatter.ISO_INSTANT.format(Instant.ofEpochMilli(timestamp));
        harEntry.addProperty("startedDateTime", startedDateTime);
        harEntry.addProperty("time", 0);

        // Initialize Request object
        request.addProperty("method", getString(reqStartPayload, "method", "GET"));
        request.addProperty("url", getString(reqStartPayload, "url", ""));
        request.addProperty("httpVersion", getString(reqStartPayload, "httpVersion", "HTTP/1.1"));
        request.add("headers",
                reqStartPayload.has("headers") ? reqStartPayload.get("headers").getAsJsonArray() : new JsonArray());
        request.add("queryString", new JsonArray());
        request.add("cookies", new JsonArray());
        request.addProperty("headersSize", -1);
        request.addProperty("bodySize", 0);

        // Mount internal objects to the parent node
        harEntry.add("request", request);
        harEntry.add("response", response);
        harEntry.add("cache", new JsonObject());
    }

    public void appendReqBody(JsonObject payload) {
        String data = getString(payload, "data", "");
        if (!data.isEmpty()) {
            try {
                reqBodyBytes.write(Base64.getDecoder().decode(data));
            } catch (Exception e) {
            }
        }
    }

    public void setResStart(JsonObject payload) {
        response.addProperty("status", payload.has("status") ? payload.get("status").getAsInt() : 0);
        response.addProperty("statusText", "");
        response.addProperty("httpVersion", getString(payload, "httpVersion", "HTTP/1.1"));
        response.add("headers", payload.has("headers") ? payload.get("headers").getAsJsonArray() : new JsonArray());
        response.add("cookies", new JsonArray());
        response.addProperty("redirectURL", "");
        response.addProperty("headersSize", -1);
        response.addProperty("bodySize", 0);
    }

    public void appendResBody(JsonObject payload) {
        String data = getString(payload, "data", "");
        if (!data.isEmpty()) {
            try {
                resBodyBytes.write(Base64.getDecoder().decode(data));
            } catch (Exception e) {
            }
        }
    }

    public void setReqEnd(JsonObject payload) {
        // 1. Set network duration and convert to HAR standard specifications
        long totalTime = 0;
        if (payload.has("timings")) {
            JsonObject reqTimings = payload.get("timings").getAsJsonObject();
            harEntry.add("timings", reqTimings);
            long send = reqTimings.has("send") ? reqTimings.get("send").getAsLong() : 0;
            long wait = reqTimings.has("wait") ? reqTimings.get("wait").getAsLong() : 0;
            long receive = reqTimings.has("receive") ? reqTimings.get("receive").getAsLong() : 0;
            totalTime = send + wait + receive;
        } else {
            JsonObject timings = new JsonObject();
            timings.addProperty("send", 0);
            timings.addProperty("wait", 0);
            timings.addProperty("receive", 0);
            harEntry.add("timings", timings);
        }
        harEntry.addProperty("time", totalTime);

        // 2. Finalize Request Body
        if (reqBodyBytes.size() > 0) {
            byte[] body = reqBodyBytes.toByteArray();
            JsonArray reqHeaders = request.getAsJsonArray("headers");

            // 1. Decode Chunked first
            String transferEncoding = getHeaderValue(reqHeaders, "Transfer-Encoding", "");
            if ("chunked".equalsIgnoreCase(transferEncoding)) {
                byte[] decoded = decodeChunked(body);
                if (decoded != null)
                    body = decoded;
            }

            // 2. Then decompress
            String encoding = getHeaderValue(reqHeaders, "Content-Encoding", "");
            byte[] decompressed = decompress(body, encoding);
            boolean isDecompressed = (decompressed.length != body.length || (encoding != null && !encoding.isEmpty()));
            String mimeType = getHeaderValue(reqHeaders, "Content-Type", "application/octet-stream");

            // Update headers: Decompression complete, need to correct Content-Length
            patchHeaders(reqHeaders, decompressed.length, isDecompressed);

            JsonObject postData = new JsonObject();
            postData.addProperty("mimeType", mimeType);
            String text = isTextMimeType(mimeType) ? safeToString(decompressed) : null;
            if (text != null) {
                postData.addProperty("text", text);
            } else {
                // The postData specification does not have a clear encoding field for binary,
                // but it is recommended to store it via base64.
                postData.addProperty("text", Base64.getEncoder().encodeToString(decompressed));
            }
            request.add("postData", postData);
            request.addProperty("bodySize", reqBodyBytes.size());
        }

        // 3. Finalize Response Body
        JsonObject content = new JsonObject();
        int originSize = resBodyBytes.size();
        content.addProperty("size", originSize);
        JsonArray resHeaders = response.has("headers") ? response.getAsJsonArray("headers") : new JsonArray();
        String mimeType = getHeaderValue(resHeaders, "Content-Type", "application/octet-stream");
        String encoding = getHeaderValue(resHeaders, "Content-Encoding", "");
        content.addProperty("mimeType", mimeType);

        if (originSize > 0) {
            byte[] body = resBodyBytes.toByteArray();

            // 1. Decode Chunked transfer coding first (refer to RFC 7230)
            String transferEncoding = getHeaderValue(resHeaders, "Transfer-Encoding", "");
            if ("chunked".equalsIgnoreCase(transferEncoding)) {
                byte[] decoded = decodeChunked(body);
                if (decoded != null)
                    body = decoded;
            }

            // 2. Then execute decompression
            byte[] decompressed = decompress(body, encoding);
            boolean isDecompressed = (decompressed.length != body.length || (encoding != null && !encoding.isEmpty()));

            // Update headers
            patchHeaders(resHeaders, decompressed.length, isDecompressed);

            content.addProperty("size", decompressed.length);
            String text = isTextMimeType(mimeType) ? safeToString(decompressed) : null;

            if (text != null) {
                content.addProperty("text", text);
            } else {
                content.addProperty("text", Base64.getEncoder().encodeToString(decompressed));
                content.addProperty("encoding", "base64");
            }
        }
        response.add("content", content);
        response.addProperty("bodySize", originSize);
    }

    public String buildHarJson() {
        return harEntry.toString();
    }

    // ======== Utility Methods ========

    private String getString(JsonObject obj, String key, String defaultVal) {
        return obj.has(key) && !obj.get(key).isJsonNull() ? obj.get(key).getAsString() : defaultVal;
    }

    private String getHeaderValue(JsonArray headers, String targetName, String defaultValue) {
        if (headers == null)
            return defaultValue;
        for (int i = 0; i < headers.size(); i++) {
            JsonObject h = headers.get(i).getAsJsonObject();
            if (h.has("name") && targetName.equalsIgnoreCase(h.get("name").getAsString())) {
                return h.has("value") ? h.get("value").getAsString() : "";
            }
        }
        return defaultValue;
    }

    private void patchHeaders(JsonArray headers, int newContentLength, boolean isDecompressed) {
        if (headers == null)
            return;
        boolean lengthFound = false;
        Iterator<com.google.gson.JsonElement> it = headers.iterator();
        while (it.hasNext()) {
            JsonObject h = it.next().getAsJsonObject();
            String name = h.has("name") ? h.get("name").getAsString() : "";
            // 1. If already processed (decompressed or chunked merged),相關 flags must be removed to prevent viewer loading errors
            if ("Content-Encoding".equalsIgnoreCase(name) || "Transfer-Encoding".equalsIgnoreCase(name)) {
                it.remove();
            }
            // 2. Update Content-Length to the true decompressed/merged size
            else if ("Content-Length".equalsIgnoreCase(name)) {
                h.addProperty("value", String.valueOf(newContentLength));
                lengthFound = true;
            }
        }
        // 3. According to HAR strict requirements, if Content-Length doesn't exist, it's better to add it to match content.size
        if (!lengthFound) {
            JsonObject cl = new JsonObject();
            cl.addProperty("name", "Content-Length");
            cl.addProperty("value", String.valueOf(newContentLength));
            headers.add(cl);
        }
    }

    private byte[] decodeChunked(byte[] data) {
        if (data == null || data.length < 2)
            return null;
        try (ByteArrayOutputStream out = new ByteArrayOutputStream()) {
            int offset = 0;
            while (offset < data.length) {
                // Read chunk-size line
                int lineEnd = offset;
                while (lineEnd + 1 < data.length) {
                    if (data[lineEnd] == '\r' && data[lineEnd + 1] == '\n')
                        break;
                    lineEnd++;
                }
                if (lineEnd + 1 >= data.length)
                    break;

                String line = new String(data, offset, lineEnd - offset, StandardCharsets.US_ASCII);
                offset = lineEnd + 2;

                // Parse hex size
                String sizePart = line.split(";")[0].trim();
                if (sizePart.isEmpty())
                    break;
                int chunkSize = Integer.parseInt(sizePart, 16);

                if (chunkSize == 0)
                    return out.toByteArray();

                if (offset + chunkSize > data.length)
                    break;
                out.write(data, offset, chunkSize);
                offset += chunkSize + 2; // Skip \r\n after data
            }
            return out.size() > 0 ? out.toByteArray() : null;
        } catch (Exception e) {
            return null;
        }
    }

    private byte[] decompress(byte[] compressed, String encoding) {
        if (compressed == null || compressed.length == 0 || encoding == null || encoding.isEmpty()) {
            return compressed;
        }
        if ("gzip".equalsIgnoreCase(encoding)) {
            try (GZIPInputStream gis = new GZIPInputStream(new ByteArrayInputStream(compressed));
                    ByteArrayOutputStream out = new ByteArrayOutputStream()) {
                byte[] buffer = new byte[8192];
                int n;
                while ((n = gis.read(buffer)) >= 0) {
                    out.write(buffer, 0, n);
                }
                return out.toByteArray();
            } catch (IOException e) {
                return compressed;
            }
        } else if ("deflate".equalsIgnoreCase(encoding)) {
            try (InflaterInputStream iis = new InflaterInputStream(new ByteArrayInputStream(compressed));
                    ByteArrayOutputStream out = new ByteArrayOutputStream()) {
                byte[] buffer = new byte[8192];
                int n;
                while ((n = iis.read(buffer)) >= 0) {
                    out.write(buffer, 0, n);
                }
                return out.toByteArray();
            } catch (IOException e) {
                return compressed;
            }
        } else if ("br".equalsIgnoreCase(encoding) || "brotli".equalsIgnoreCase(encoding)) {
            try (BrotliInputStream bis = new BrotliInputStream(new ByteArrayInputStream(compressed));
                    ByteArrayOutputStream out = new ByteArrayOutputStream()) {
                byte[] buffer = new byte[8192];
                int n;
                while ((n = bis.read(buffer)) >= 0) {
                    out.write(buffer, 0, n);
                }
                return out.toByteArray();
            } catch (IOException e) {
                return compressed;
            }
        }
        return compressed;
    }

    private boolean isTextMimeType(String mimeType) {
        if (mimeType == null)
            return false;
        String lower = mimeType.toLowerCase();
        return lower.contains("text") ||
                lower.contains("json") ||
                lower.contains("javascript") ||
                lower.contains("xml") ||
                lower.contains("html");
    }

    private String safeToString(byte[] data) {
        if (data == null || data.length == 0)
            return "";
        try {
            // Use strict UTF-8 decoding. If it's not valid text (e.g., binary stream), it will throw an exception or fail during the check.
            java.nio.charset.CharsetDecoder decoder = StandardCharsets.UTF_8.newDecoder();
            decoder.onMalformedInput(java.nio.charset.CodingErrorAction.REPORT);
            decoder.onUnmappableCharacter(java.nio.charset.CodingErrorAction.REPORT);
            return decoder.decode(java.nio.ByteBuffer.wrap(data)).toString();
        } catch (Exception e) {
            return null;
        }
    }
}
