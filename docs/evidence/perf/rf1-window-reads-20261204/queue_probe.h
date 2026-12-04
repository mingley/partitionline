/* Compile only the diagnostic copy of the pinned readback.c driver with this header.
   The production comparator and both servers retain their usual settings. */
#include <rdkafka.h>
#include <stdlib.h>

static rd_kafka_t *consumer_with_fetch_log(rd_kafka_type_t type, rd_kafka_conf_t *conf,
                                            char *error, size_t error_size) {
    const char *backoff = getenv("PL_BENCH_FETCH_QUEUE_BACKOFF_MS");
    if (rd_kafka_conf_set(conf, "debug", "fetch", error, error_size) != RD_KAFKA_CONF_OK ||
        (backoff && rd_kafka_conf_set(conf, "fetch.queue.backoff.ms", backoff, error, error_size) != RD_KAFKA_CONF_OK)) {
        return NULL;
    }
    return rd_kafka_new(type, conf, error, error_size);
}

#define rd_kafka_new consumer_with_fetch_log
