package es.ulpgc.piedata.bench;

import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;

/**
 * Probe terms for {@code freshness}: for each book of {@code --books} (one id per line), the term
 * with df = 1 in the reference datamart (it occurs only in that book) that is most frequent in the
 * book; ties by term. Books without such a term are skipped. Writes {@code book_id TAB term}.
 */
final class Probes {

    private Probes() {
    }

    static Map<String, Object> run(Args args) throws Exception {
        Path datamart = args.getPath("datamart");
        Path books = args.getPath("books");
        int n = args.getInt("n", Integer.MAX_VALUE);
        Path out = args.getPath("out");
        args.rejectUnknown();
        if (!Files.isRegularFile(datamart)) {
            throw new IllegalArgumentException("datamart not found: " + datamart);
        }

        List<Long> ids = new ArrayList<>();
        for (String raw : Files.readAllLines(books, StandardCharsets.UTF_8)) {
            String s = raw.strip();
            if (!s.isEmpty() && !s.startsWith("#")) {
                ids.add(Long.parseLong(s));
            }
        }
        StringBuilder sb = new StringBuilder("# probe terms (df = 1) from " + datamart.getFileName()
                + " for " + books.getFileName() + "\n");
        int written = 0;
        int missing = 0;
        String sql = "SELECT p.term FROM postings p JOIN terms t ON t.term = p.term "
                + "WHERE p.book_id = ? AND t.df = 1 ORDER BY p.tf DESC, p.term LIMIT 1";
        try (Connection c = DriverManager.getConnection("jdbc:sqlite:" + datamart.toAbsolutePath());   // SELECT only
             PreparedStatement ps = c.prepareStatement(sql)) {
            for (long id : ids) {
                if (written >= n) {
                    break;
                }
                ps.setLong(1, id);
                try (ResultSet rs = ps.executeQuery()) {
                    if (rs.next()) {
                        sb.append(id).append('\t').append(rs.getString(1)).append('\n');
                        written++;
                    } else {
                        missing++;
                    }
                }
            }
        }
        Path parent = out.toAbsolutePath().getParent();
        if (parent != null) {
            Files.createDirectories(parent);
        }
        Files.writeString(out, sb.toString(), StandardCharsets.UTF_8);
        return Map.of("probes", written, "books_without_unique_term", missing, "out", out.toString());
    }
}
