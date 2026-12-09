package es.ulpgc.piedata.worker.crawl;

import io.javalin.Javalin;
import io.javalin.http.Context;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.Objects;
import java.util.Set;
import java.util.TreeSet;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Function;

final class LocalCorpusMirrorServer implements AutoCloseable {

    record MirrorResponse(int statusCode, byte[] bodyBytes) {
    }

    private final Javalin server;
    private final ConcurrentHashMap<Long, Function<Integer, MirrorResponse>> responders = new ConcurrentHashMap<>();
    private final ConcurrentHashMap<Long, AtomicInteger> requestsByBook = new ConcurrentHashMap<>();
    private final AtomicInteger totalRequests = new AtomicInteger();

    private volatile int gateAfterRequests = Integer.MAX_VALUE;
    private volatile CountDownLatch gateReachedLatch;
    private volatile CountDownLatch gateReleaseLatch;

    LocalCorpusMirrorServer() {
        this.server = Javalin.create(cfg -> cfg.showJavalinBanner = false);
        this.server.get("/cache/epub/{bookId}/{fileName}", this::handleDownload);
        this.server.start("127.0.0.1", 0);
    }

    String baseUrl() {
        return "http://127.0.0.1:" + server.port();
    }

    void serveGoldenBooks(Path specDir) {
        Path goldenDir = specDir.resolve("golden");
        try {
            List<String> lines = Files.readAllLines(goldenDir.resolve("manifest_20.txt"), StandardCharsets.UTF_8);
            for (String line : lines) {
                String trimmed = line.strip();
                if (!trimmed.isEmpty() && !trimmed.startsWith("#")) {
                    long bookId = Long.parseLong(trimmed);
                    byte[] rawBytes = Files.readAllBytes(goldenDir.resolve(bookId + ".txt"));
                    serveRawBytes(bookId, rawBytes);
                }
            }
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
    }

    void serveRawBytes(long bookId, byte[] rawBytes) {
        Objects.requireNonNull(rawBytes, "rawBytes must not be null");
        byte[] copy = rawBytes.clone();
        responders.put(bookId, attempt -> new MirrorResponse(200, copy));
    }

    void serveRawText(long bookId, String rawText) {
        Objects.requireNonNull(rawText, "rawText must not be null");
        serveRawBytes(bookId, rawText.getBytes(StandardCharsets.UTF_8));
    }

    void serveSyntheticGutenbergBook(long bookId, String title, String author, String language, String bodyContent) {
        String rawBook = "The Project Gutenberg eBook of " + title + "\n\n"
                + "Title: " + title + "\n"
                + "Author: " + author + "\n"
                + "Release date: October 1, 2026 [eBook #" + bookId + "]\n"
                + "Language: " + language + "\n\n"
                + "*** START OF THE PROJECT GUTENBERG EBOOK " + title.toUpperCase() + " ***\n\n"
                + bodyContent + "\n\n"
                + "*** END OF THE PROJECT GUTENBERG EBOOK " + title.toUpperCase() + " ***\n";
        serveRawText(bookId, rawBook);
    }

    void serveTransientFailuresThenBook(long bookId, int failuresBeforeSuccess, int failureHttpStatus, String rawText) {
        byte[] successBytes = rawText.getBytes(StandardCharsets.UTF_8);
        byte[] errorBytes = ("transient error " + failureHttpStatus).getBytes(StandardCharsets.UTF_8);
        responders.put(bookId, requestNumber -> requestNumber <= failuresBeforeSuccess
                ? new MirrorResponse(failureHttpStatus, errorBytes)
                : new MirrorResponse(200, successBytes));
    }

    void installConcurrencyGateAfter(
            int unblockedRequestsBeforeGate,
            CountDownLatch gateReached,
            CountDownLatch gateRelease
    ) {
        this.gateReachedLatch = Objects.requireNonNull(gateReached, "gateReached must not be null");
        this.gateReleaseLatch = Objects.requireNonNull(gateRelease, "gateRelease must not be null");
        this.gateAfterRequests = unblockedRequestsBeforeGate;
    }

    int requestCount(long bookId) {
        AtomicInteger count = requestsByBook.get(bookId);
        return count == null ? 0 : count.get();
    }

    int totalRequests() {
        return totalRequests.get();
    }

    Set<Long> duplicateBookIds() {
        Set<Long> duplicates = new TreeSet<>();
        requestsByBook.forEach((bookId, counter) -> {
            if (counter.get() > 1) {
                duplicates.add(bookId);
            }
        });
        return duplicates;
    }

    private void handleDownload(Context ctx) throws InterruptedException {
        long bookId;
        try {
            bookId = Long.parseLong(ctx.pathParam("bookId"));
        } catch (NumberFormatException e) {
            ctx.status(404).result("invalid book id");
            return;
        }
        String expectedFile = "pg" + bookId + ".txt";
        if (!expectedFile.equals(ctx.pathParam("fileName"))) {
            ctx.status(404).result("file not found");
            return;
        }

        int globalOrder = totalRequests.incrementAndGet();
        int bookAttempt = requestsByBook.computeIfAbsent(bookId, ignored -> new AtomicInteger()).incrementAndGet();

        if (globalOrder > gateAfterRequests) {
            CountDownLatch reached = this.gateReachedLatch;
            CountDownLatch release = this.gateReleaseLatch;
            if (reached != null && release != null) {
                reached.countDown();
                if (!release.await(20, TimeUnit.SECONDS)) {
                    ctx.status(504).result("mirror gate timed out");
                    return;
                }
            }
        }

        Function<Integer, MirrorResponse> responder = responders.get(bookId);
        if (responder == null) {
            ctx.status(404).result("book not found");
            return;
        }

        MirrorResponse response = responder.apply(bookAttempt);
        ctx.status(response.statusCode())
                .contentType("text/plain; charset=utf-8")
                .result(response.bodyBytes());
    }

    @Override
    public void close() {
        server.stop();
    }
}
