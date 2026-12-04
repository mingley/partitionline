/* Timestamp Fetch at librdkafka's public socket callbacks. One diagnostic
 * consumer runs per process. Callbacks perform no allocation or I/O. */
#define _POSIX_C_SOURCE 200809L
#include <stdatomic.h>
#include <stdint.h>
#include <time.h>
#include "rdkafka.h"

struct fetch_event {
    int64_t nanos, kind, broker, version, correlation, bytes, error, rtt_us;
};

enum { SLOTS = 64 };
static struct {
    struct fetch_event event;
    _Atomic int ready;
} slots[SLOTS];
static _Atomic unsigned int count;

static void record(int kind, int32_t broker, int16_t version, int32_t correlation,
                   size_t bytes, rd_kafka_resp_err_t error, int64_t rtt_us) {
    struct timespec now;
    unsigned int i = atomic_fetch_add_explicit(&count, 1, memory_order_relaxed);
    if (i >= SLOTS || clock_gettime(CLOCK_MONOTONIC, &now) != 0)
        return;
    slots[i].event = (struct fetch_event){
        .nanos = (int64_t)now.tv_sec * 1000000000 + now.tv_nsec,
        .kind = kind, .broker = broker, .version = version,
        .correlation = correlation, .bytes = (int64_t)bytes, .error = error, .rtt_us = rtt_us};
    atomic_store_explicit(&slots[i].ready, 1, memory_order_release);
}

unsigned int fetch_probe_count(void) {
    return atomic_load_explicit(&count, memory_order_acquire);
}

int fetch_probe_get(unsigned int i, struct fetch_event *event) {
    if (i >= SLOTS || !atomic_load_explicit(&slots[i].ready, memory_order_acquire))
        return 0;
    *event = slots[i].event;
    return 1;
}

static rd_kafka_resp_err_t sent(rd_kafka_t *rk, int sockfd, const char *name,
        int32_t broker, int16_t api, int16_t version, int32_t corr,
        size_t bytes, void *opaque) {
    (void)rk; (void)sockfd; (void)name; (void)opaque;
    if (api == 1)
        record(0, broker, version, corr, bytes, RD_KAFKA_RESP_ERR_NO_ERROR, -1);
    return RD_KAFKA_RESP_ERR_NO_ERROR;
}

static rd_kafka_resp_err_t received(rd_kafka_t *rk, int sockfd, const char *name,
        int32_t broker, int16_t api, int16_t version, int32_t corr,
        size_t bytes, int64_t rtt, rd_kafka_resp_err_t error, void *opaque) {
    (void)rk; (void)sockfd; (void)name; (void)opaque;
    if (api == 1)
        record(1, broker, version, corr, bytes, error, rtt);
    return RD_KAFKA_RESP_ERR_NO_ERROR;
}

static rd_kafka_resp_err_t on_new(rd_kafka_t *rk, const rd_kafka_conf_t *conf,
        void *opaque, char *error, size_t error_size) {
    (void)conf; (void)opaque; (void)error; (void)error_size;
    rd_kafka_resp_err_t ret =
        rd_kafka_interceptor_add_on_request_sent(rk, "fetch-phase-sent", sent, NULL);
    if (ret == RD_KAFKA_RESP_ERR_NO_ERROR)
        ret = rd_kafka_interceptor_add_on_response_received(
            rk, "fetch-phase-received", received, NULL);
    return ret;
}

rd_kafka_resp_err_t conf_init(rd_kafka_conf_t *conf, void **opaque,
        char *error, size_t error_size) {
    (void)opaque; (void)error; (void)error_size;
    return rd_kafka_conf_interceptor_add_on_new(conf, "fetch-phases", on_new, NULL);
}
