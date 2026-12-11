package es.ulpgc.piedata.worker.designb;

import com.hazelcast.cluster.Member;
import es.ulpgc.piedata.common.datamart.CanonicalExport;
import es.ulpgc.piedata.common.text.Tokenizer;
import es.ulpgc.piedata.search.SearchRequest;
import es.ulpgc.piedata.search.SearchService;

import java.util.ArrayList;
import java.util.Collections;
import java.util.Comparator;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Locale;
import java.util.Map;

/**
 * Search over the design B index with exactly the Stage 2 semantics (SearchService): AND of the
 * query terms, author substring / language / year filters, TF-IDF {@code tf · ln(N / df)} with N and
 * df counted over visible books, terms summed in UTF-8 order (the SQLite order of Stage 2, so the
 * scores are bit-identical), results by score descending then book id.
 */
public final class DistributedSearch {

    /** Where tf is computed: on the members that own the terms, or here after copying postings. */
    public enum Mode { OWNERS, LOCAL }

    /** One search with the index state it used (for the X-Index-Version header and the logs). */
    public record Result(SearchService.SearchResponse response, long indexVersion, int visibleBooks,
                         Map<String, String> termOwners) {
    }

    private final DistributedIndex index;
    private final Mode mode;
    private final Tokenizer tokenizer = Tokenizer.english();

    public DistributedSearch(DistributedIndex index, Mode mode) {
        this.index = index;
        this.mode = mode;
    }

    public Result search(SearchRequest request) {
        long version = index.version();
        List<String> terms = new ArrayList<>(tokenizer.queryTerms(request.query()));
        terms.sort(CanonicalExport.UTF8_ORDER);
        int n = index.visibleBooks();

        Map<String, String> owners = new LinkedHashMap<>();
        for (String t : terms) {
            Member owner = index.ownerOf(t);
            owners.put(t, owner == null ? "unassigned" : String.valueOf(owner.getAddress()));
        }
        List<SearchService.BookHit> hits = terms.isEmpty() || n == 0 ? List.of() : match(request, terms, n);

        int total = hits.size();
        int from = Math.min(request.offset(), total);
        int to = (int) Math.min((long) from + request.limit(), total);
        SearchService.SearchResponse response = new SearchService.SearchResponse(
                request.query(), filters(request), total, request.offset(), request.limit(),
                List.copyOf(hits.subList(from, to)));
        return new Result(response, version, n, owners);
    }

    private List<SearchService.BookHit> match(SearchRequest request, List<String> terms, int n) {
        Map<String, Map<Long, Integer>> tfs = mode == Mode.OWNERS
                ? index.termFrequenciesOnOwners(new LinkedHashSet<>(terms))
                : index.termFrequenciesLocally(new LinkedHashSet<>(terms));

        // df over visible books only: postings of a book still being published are ignored.
        Map<String, Map<Long, Integer>> visibleTf = new HashMap<>();
        for (String t : terms) {
            Map<Long, Integer> all = tfs.get(t);
            if (all == null) {
                return List.of();                // AND: a term absent from the index matches nothing
            }
            Map<Long, Integer> v = new HashMap<>();
            all.forEach((id, tf) -> {
                if (index.isVisible(id)) {
                    v.put(id, tf);
                }
            });
            if (v.isEmpty()) {
                return List.of();
            }
            visibleTf.put(t, v);
        }

        // Candidates: books containing every term (start from the rarest term).
        String rarest = Collections.min(terms, Comparator.comparingInt(t -> visibleTf.get(t).size()));
        List<SearchService.BookHit> results = new ArrayList<>();
        for (long id : visibleTf.get(rarest).keySet()) {
            boolean all = true;
            for (String t : terms) {
                if (!visibleTf.get(t).containsKey(id)) {
                    all = false;
                    break;
                }
            }
            if (!all) {
                continue;
            }
            BookMeta book = index.visibleBook(id);
            if (book == null || !matchesFilters(book, request)) {
                continue;
            }
            double score = 0;
            for (String t : terms) {                       // UTF-8 order, as Stage 2
                long tf = visibleTf.get(t).get(id);
                long df = visibleTf.get(t).size();
                score += tf * Math.log((double) n / df);
            }
            results.add(new SearchService.BookHit(id, book.title(), book.author(), book.language(),
                    book.releaseYear(), score));
        }
        results.sort(Comparator.comparingDouble(SearchService.BookHit::score).reversed()
                .thenComparingLong(SearchService.BookHit::bookId));
        return results;
    }

    private static boolean matchesFilters(BookMeta b, SearchRequest r) {
        if (r.language() != null && !r.language().equals(b.language())) {
            return false;
        }
        if (r.year() != null && !r.year().equals(b.releaseYear())) {
            return false;
        }
        return r.author() == null || (b.author() != null
                && b.author().toLowerCase(Locale.ROOT).contains(r.author().toLowerCase(Locale.ROOT)));
    }

    private static Map<String, Object> filters(SearchRequest request) {
        Map<String, Object> filters = new LinkedHashMap<>();
        if (request.author() != null) {
            filters.put("author", request.author());
        }
        if (request.language() != null) {
            filters.put("language", request.language());
        }
        if (request.year() != null) {
            filters.put("year", request.year());
        }
        return Collections.unmodifiableMap(filters);
    }
}
