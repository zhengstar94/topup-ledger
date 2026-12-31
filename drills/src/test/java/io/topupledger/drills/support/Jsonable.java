package io.topupledger.drills.support;

import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/** Turns JDBC result rows into plain JSON-friendly values. */
final class Jsonable {

    private Jsonable() {}

    static List<Map<String, Object>> rows(List<Map<String, Object>> rows) {
        List<Map<String, Object>> out = new ArrayList<>();
        for (Map<String, Object> row : rows) {
            Map<String, Object> copy = new LinkedHashMap<>();
            row.forEach((k, v) -> copy.put(k, v == null || v instanceof Number || v instanceof Boolean
                    ? v : String.valueOf(v)));
            out.add(copy);
        }
        return out;
    }
}
