/*
 * A client whose name lookup outlasts the handshake timeout still connects.
 *
 * The managed picoquic facade resolves the host inside
 * moq_pq_threaded_create(), then creates the connection. picoquic counts the
 * handshake timeout from the connection's start time. A start time taken
 * before the lookup made a slow lookup use up the timeout before the first
 * packet: the connection was closed at once with an idle timeout, on every
 * attempt, for as long as lookups stayed slow.
 *
 * The test supplies its own getaddrinfo, which answers after 1 s, and sets a
 * handshake timeout of 500 ms. Over a real loopback connection the client
 * must complete SETUP and must not become fatal.
 */
#include <moq/picoquic_threaded.h>
#include <picoquic.h>
#include <moq/types.h>
#include <arpa/inet.h>
#include <netdb.h>
#include <netinet/in.h>
#include <stdbool.h>
#include <stddef.h>
#include <stdint.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/socket.h>
#include <unistd.h>

static int failures = 0;
#define CHECK(e) do { if (!(e)) { fprintf(stderr, "FAIL: %s:%d: %s\n", \
    __FILE__, __LINE__, #e); failures++; } } while (0)

#define LOOKUP_DELAY_US     1000000u
#define HANDSHAKE_TIMEOUT_US 500000u

static int lookups;   /* calls of the slow getaddrinfo below */

/* The slow resolver: a numeric host and port, answered after a delay. It
 * replaces the C library's for this executable; freeaddrinfo matches. */
int getaddrinfo(const char *node, const char *service,
                const struct addrinfo *hints, struct addrinfo **res)
{
    (void)hints;
    struct sockaddr_storage ss;
    struct sockaddr_in *v4 = (struct sockaddr_in *)&ss;
    struct sockaddr_in6 *v6 = (struct sockaddr_in6 *)&ss;
    socklen_t len;
    memset(&ss, 0, sizeof(ss));
    if (!node || !service) return EAI_NONAME;
    uint16_t port = htons((uint16_t)atoi(service));
    if (inet_pton(AF_INET, node, &v4->sin_addr) == 1) {
        v4->sin_family = AF_INET;
        v4->sin_port = port;
        len = sizeof(*v4);
    } else if (inet_pton(AF_INET6, node, &v6->sin6_addr) == 1) {
        v6->sin6_family = AF_INET6;
        v6->sin6_port = port;
        len = sizeof(*v6);
    } else {
        return EAI_NONAME;
    }
    struct addrinfo *ai = calloc(1, sizeof(*ai) + sizeof(ss));
    if (!ai) return EAI_MEMORY;
    ai->ai_family = ss.ss_family;
    ai->ai_socktype = SOCK_DGRAM;
    ai->ai_addrlen = len;
    ai->ai_addr = (struct sockaddr *)(ai + 1);
    memcpy(ai->ai_addr, &ss, len);
    lookups++;
    usleep(LOOKUP_DELAY_US);
    *res = ai;
    return 0;
}

void freeaddrinfo(struct addrinfo *res)
{
    free(res);
}

static int setups;   /* atomic: SETUP_COMPLETE events seen by the server */

static int server_pump(moq_pq_threaded_t *t, moq_pq_threaded_lane_t *lane,
                       uint64_t now, void *u)
{
    (void)t; (void)now; (void)u;
    for (moq_pq_threaded_conn_t *cn = moq_pq_threaded_lane_next_conn(lane, NULL); cn;
         cn = moq_pq_threaded_lane_next_conn(lane, cn)) {
        moq_session_t *s = moq_pq_threaded_conn_session(cn);
        if (!s) continue;
        moq_event_t ev;
        while (moq_session_poll_events(s, &ev, 1) > 0) {
            if (ev.kind == MOQ_EVENT_SETUP_COMPLETE)
                __atomic_add_fetch(&setups, 1, __ATOMIC_ACQ_REL);
            moq_event_cleanup(&ev);
        }
    }
    return 0;
}

static int client_pump(moq_pq_threaded_t *t, moq_pq_threaded_lane_t *lane,
                       uint64_t now, void *u)
{
    (void)t; (void)lane; (void)now; (void)u;
    return 0;
}

static int short_handshake(picoquic_quic_t *quic, void *ctx)
{
    (void)ctx;
    picoquic_set_default_handshake_timeout(quic, HANDSHAKE_TIMEOUT_US);
    return 0;
}

int main(void)
{
    srand((unsigned)getpid());
    int port = 17000 + (rand() % 300);
    moq_pq_threaded_cfg_t srv;
    moq_pq_threaded_cfg_init_sized(&srv, sizeof(srv));
    srv.alloc = moq_alloc_default();
    srv.perspective = MOQ_PERSPECTIVE_SERVER;
    srv.cert_path = MOQ_TEST_CERT_PATH;
    srv.key_path = MOQ_TEST_KEY_PATH;
    srv.port = port;
    srv.on_lane_pump = server_pump;
    moq_pq_threaded_t *server = NULL;
    CHECK(moq_pq_threaded_create(&srv, &server) == MOQ_OK);
    if (!server) return 1;

    moq_pq_threaded_cfg_t cfg;
    moq_pq_threaded_cfg_init_sized(&cfg, sizeof(cfg));
    cfg.alloc = moq_alloc_default();
    cfg.perspective = MOQ_PERSPECTIVE_CLIENT;
    cfg.host = "127.0.0.1";
    cfg.port = port;
    cfg.insecure_skip_verify = true;
    cfg.on_lane_pump = client_pump;
    cfg.configure_quic = short_handshake;
    moq_pq_threaded_t *cli = NULL;
    CHECK(moq_pq_threaded_create(&cfg, &cli) == MOQ_OK);   /* blocks for the lookup */
    CHECK(lookups == 1);
    if (!cli) {
        moq_pq_threaded_stop(server);
        moq_pq_threaded_destroy(server);
        return 1;
    }

    /* The handshake has its full timeout: SETUP completes. */
    for (int i = 0; i < 400; i++) {
        if (__atomic_load_n(&setups, __ATOMIC_ACQUIRE) > 0) break;
        if (moq_pq_threaded_is_fatal(cli)) break;
        moq_pq_threaded_wait(cli, 25000);
    }
    CHECK(__atomic_load_n(&setups, __ATOMIC_ACQUIRE) == 1);
    CHECK(!moq_pq_threaded_is_fatal(cli));

    moq_pq_threaded_stop(cli);
    moq_pq_threaded_destroy(cli);
    moq_pq_threaded_stop(server);
    moq_pq_threaded_destroy(server);

    printf("%s: test_threaded_slow_lookup\n", failures ? "FAIL" : "PASS");
    return failures ? 1 : 0;
}
