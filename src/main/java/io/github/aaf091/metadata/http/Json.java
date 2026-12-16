package io.github.aaf091.metadata.http;

import io.github.aaf091.metadata.ListResult;
import io.github.aaf091.metadata.ObjectMetadata;
import java.util.Map;
import java.util.TreeMap;

/** Minimal JSON writer, enough for the API's responses (no dependencies). */
final class Json {
    private Json() {}

    static String str(String s) {
        StringBuilder b = new StringBuilder(s.length() + 2).append('"');
        for (int i = 0; i < s.length(); i++) {
            char c = s.charAt(i);
            switch (c) {
                case '"' -> b.append("\\\"");
                case '\\' -> b.append("\\\\");
                case '\n' -> b.append("\\n");
                case '\r' -> b.append("\\r");
                case '\t' -> b.append("\\t");
                default -> {
                    if (c < 0x20) b.append(String.format("\\u%04x", (int) c));
                    else b.append(c);
                }
            }
        }
        return b.append('"').toString();
    }

    static String object(ObjectMetadata m) {
        StringBuilder b = new StringBuilder("{");
        b.append("\"bucket\":").append(str(m.id().bucket()));
        b.append(",\"key\":").append(str(m.id().key()));
        b.append(",\"size\":").append(m.size());
        b.append(",\"contentType\":").append(str(m.contentType()));
        b.append(",\"etag\":").append(str(m.etag()));
        b.append(",\"version\":").append(m.version());
        b.append(",\"lastModified\":").append(str(m.lastModified().toString()));
        b.append(",\"userMetadata\":").append(stringMap(new TreeMap<>(m.userMetadata())));
        return b.append('}').toString();
    }

    static String list(ListResult r) {
        StringBuilder b = new StringBuilder("{\"items\":[");
        for (int i = 0; i < r.items().size(); i++) {
            if (i > 0) b.append(',');
            b.append(object(r.items().get(i)));
        }
        b.append("],\"truncated\":").append(r.truncated());
        b.append(",\"nextStartAfter\":").append(r.nextStartAfter().map(Json::str).orElse("null"));
        return b.append('}').toString();
    }

    static String stringMap(Map<String, String> m) {
        StringBuilder b = new StringBuilder("{");
        boolean first = true;
        for (var e : m.entrySet()) {
            if (!first) b.append(',');
            first = false;
            b.append(str(e.getKey())).append(':').append(str(e.getValue()));
        }
        return b.append('}').toString();
    }

    static String intMap(Map<String, Integer> m) {
        StringBuilder b = new StringBuilder("{");
        boolean first = true;
        for (var e : m.entrySet()) {
            if (!first) b.append(',');
            first = false;
            b.append(str(e.getKey())).append(':').append(e.getValue());
        }
        return b.append('}').toString();
    }

    static String error(String code, String message) {
        return "{\"error\":" + str(code) + ",\"message\":" + str(message) + "}";
    }
}
