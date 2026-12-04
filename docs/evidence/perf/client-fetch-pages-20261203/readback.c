#define _POSIX_C_SOURCE 200809L
#include <rdkafka.h>
#include <inttypes.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <time.h>

static void fail(const char *message) {
    fprintf(stderr, "%s\n", message);
    exit(EXIT_FAILURE);
}

static uint64_t nanos(void) {
    struct timespec t;
    if (clock_gettime(CLOCK_MONOTONIC, &t) != 0) fail("monotonic clock unavailable");
    return (uint64_t)t.tv_sec * UINT64_C(1000000000) + (uint64_t)t.tv_nsec;
}

static void check(rd_kafka_resp_err_t err) {
    if (err) fail(rd_kafka_err2str(err));
}

static void set(rd_kafka_conf_t *cfg, const char *name, const char *value) {
    char err[512];
    if (rd_kafka_conf_set(cfg, name, value, err, sizeof(err)) != RD_KAFKA_CONF_OK) fail(err);
}

static void array(const uint64_t *values, size_t n) {
    putchar('[');
    for (size_t i = 0; i < n; ++i) printf("%s%" PRIu64, i ? "," : "", values[i]);
    putchar(']');
}

struct value { char bytes[32]; size_t len; };

static void scan(const char *address, const char *topic, size_t count, int page, size_t limit) {
    rd_kafka_conf_t *cfg = rd_kafka_conf_new();
    char page_text[32], error[512];
    snprintf(page_text, sizeof(page_text), "%d", page);
    set(cfg, "bootstrap.servers", address);
    set(cfg, "client.id", "client-readback");
    set(cfg, "group.id", "client-readback");
    set(cfg, "enable.auto.commit", "false");
    set(cfg, "isolation.level", "read_uncommitted");
    set(cfg, "check.crcs", "true");
    set(cfg, "fetch.wait.max.ms", "10");
    set(cfg, "fetch.min.bytes", "1");
    set(cfg, "message.max.bytes", page_text);
    set(cfg, "fetch.max.bytes", page_text);
    set(cfg, "max.partition.fetch.bytes", page_text);
    rd_kafka_t *client = rd_kafka_new(RD_KAFKA_CONSUMER, cfg, error, sizeof(error));
    if (!client) fail(error);
    check(rd_kafka_poll_set_consumer(client));
    rd_kafka_queue_t *queue = rd_kafka_queue_get_consumer(client);
    if (!queue) fail("consumer queue unavailable");
    int64_t low, high;
    check(rd_kafka_query_watermark_offsets(client, topic, 0, &low, &high, 5000));
    if (low != 0 || high != (int64_t)count) fail("unexpected watermarks");
    rd_kafka_topic_partition_list_t *parts = rd_kafka_topic_partition_list_new(1);
    rd_kafka_topic_partition_list_add(parts, topic, 0)->offset = 0;
    struct value *expected = calloc(count, sizeof(*expected));
    rd_kafka_message_t **batch = calloc(limit, sizeof(*batch));
    uint64_t *poll_ns = calloc(count + 1024, sizeof(*poll_ns));
    uint64_t *poll_records = calloc(count + 1024, sizeof(*poll_records));
    if (!expected || !batch || !poll_ns || !poll_records) fail("allocation failed");
    for (size_t i = 0; i < count; ++i) {
        int n = snprintf(expected[i].bytes, sizeof(expected[i].bytes), "%zu", i);
        if (n < 0 || (size_t)n >= sizeof(expected[i].bytes)) fail("decimal format failed");
        expected[i].len = (size_t)n;
    }
    size_t seen = 0, polls = 0;
    uint64_t first = 0, start = nanos();
    check(rd_kafka_assign(client, parts));
    uint64_t assigned = nanos() - start;
    while (seen < count) {
        size_t left = count - seen;
        uint64_t before = nanos();
        ssize_t got = rd_kafka_consume_batch_queue(queue, 5000, batch, left < limit ? left : limit);
        uint64_t after = nanos();
        if (got < 0) fail(rd_kafka_err2str(rd_kafka_last_error()));
        if (polls == count + 1024) fail("too many empty polls");
        poll_ns[polls] = after - before;
        poll_records[polls++] = (uint64_t)got;
        if (got && !first) first = after - start;
        for (ssize_t i = 0; i < got; ++i) {
            rd_kafka_message_t *m = batch[i];
            check(m->err);
            if (m->partition != 0 || m->offset != (int64_t)seen ||
                m->len != expected[seen].len || memcmp(m->payload, expected[seen].bytes, m->len))
                fail("offset or payload mismatch");
            ++seen;
            rd_kafka_message_destroy(m);
        }
        if (after - start > UINT64_C(20000000000)) fail("scan timed out");
    }
    uint64_t elapsed = nanos() - start;
    printf("{\"records\":%zu,\"scan_ns\":%" PRIu64 ",\"first_ns\":%" PRIu64 ",\"assign_ns\":%" PRIu64 ",\"poll_ns\":",
           seen, elapsed, first, assigned);
    array(poll_ns, polls);
    fputs(",\"poll_records\":", stdout); array(poll_records, polls); puts("}");
    rd_kafka_topic_partition_list_destroy(parts);
    rd_kafka_queue_destroy(queue);
    check(rd_kafka_consumer_close(client));
    rd_kafka_destroy(client);
    free(expected); free(batch); free(poll_ns); free(poll_records);
    fflush(stdout);
}

int main(int argc, char **argv) {
    if (argc != 2) fail("expected a bootstrap address");
    if (strcmp(rd_kafka_version_str(), "2.16.0")) fail("expected librdkafka 2.16.0");
    char topic[256]; size_t count, limit; int page;
    while (scanf("%255s %zu %d %zu", topic, &count, &page, &limit) == 4) {
        if (!count || count > 1000000 || page < 1000 || !limit || limit > count)
            fail("invalid scan configuration");
        scan(argv[1], topic, count, page, limit);
    }
    return ferror(stdin) || !feof(stdin);
}
