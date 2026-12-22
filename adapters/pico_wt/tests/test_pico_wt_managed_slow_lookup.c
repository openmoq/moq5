/*
 * A client whose name lookup outlasts the handshake timeout still connects.
 *
 * The managed WebTransport facade resolves the host inside
 * moq_pico_wt_managed_create(), then creates the connection. picoquic counts
 * the handshake timeout from the connection's start time, so that time is
 * taken after the lookup: a start time from before it would leave a slow
 * lookup no handshake time, and the new connection would close at once with
 * an idle timeout.
 *
 * The test supplies its own getaddrinfo, which answers after 1 s, and sets a
 * handshake timeout of 500 ms. Over a real loopback connection the client
 * must complete SETUP and must not become fatal.
 *
 * Usage: test_pico_wt_managed_slow_lookup CERT KEY
 */
#include <moq/pico_wt_managed.h>
#include <moq/session.h>
#include <moq/types.h>
#include <picoquic.h>
#include <arpa/inet.h>
#include <netdb.h>
#include <netinet/in.h>
#include <stdbool.h>
#include <stdint.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/socket.h>
#include <unistd.h>

static int failures;
#define CHECK(e) do { if (!(e)) { fprintf(stderr, "FAIL: %s:%d: %s\n", \
    __FILE__, __LINE__, #e); failures++; } } while (0)

#define LOOKUP_DELAY_US      1000000u
#define HANDSHAKE_TIMEOUT_US 500000u
#define PORT_ATTEMPTS        8

static int lookups;   /* calls of the slow getaddrinfo below */

/* The slow resolver: a numeric IPv4 host and port, answered after a delay. It
 * replaces the C library's for this executable; freeaddrinfo matches. */
int getaddrinfo(const char *node, const char *service,
                const struct addrinfo *hints, struct addrinfo **res)
{
    (void)hints;
    struct sockaddr_in v4;
    memset(&v4, 0, sizeof(v4));
    if (!node || !service || inet_pton(AF_INET, node, &v4.sin_addr) != 1)
        return EAI_NONAME;
    v4.sin_family = AF_INET;
    v4.sin_port = htons((uint16_t)atoi(service));
    struct addrinfo *ai = calloc(1, sizeof(*ai) + sizeof(v4));
    if (!ai) return EAI_MEMORY;
    ai->ai_family = AF_INET;
    ai->ai_socktype = SOCK_DGRAM;
    ai->ai_addrlen = sizeof(v4);
    ai->ai_addr = (struct sockaddr *)(ai + 1);
    memcpy(ai->ai_addr, &v4, sizeof(v4));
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

static int server_pump(moq_pico_wt_managed_t *m, uint64_t now, void *ctx)
{
    (void)now; (void)ctx;
    moq_session_t *s = moq_pico_wt_managed_session(m);
    if (!s) return 0;
    moq_event_t ev;
    while (moq_session_poll_events(s, &ev, 1) > 0) {
        if (ev.kind == MOQ_EVENT_SETUP_COMPLETE)
            __atomic_add_fetch(&setups, 1, __ATOMIC_ACQ_REL);
        moq_event_cleanup(&ev);
    }
    return 0;
}

static int client_pump(moq_pico_wt_managed_t *m, uint64_t now, void *ctx)
{
    (void)m; (void)now; (void)ctx;
    return 0;
}

static int short_handshake(picoquic_quic_t *quic, void *ctx)
{
    (void)ctx;
    picoquic_set_default_handshake_timeout(quic, HANDSHAKE_TIMEOUT_US);
    return 0;
}

int main(int argc, char **argv)
{
    if (argc != 3) {
        fprintf(stderr, "usage: %s CERT KEY\n", argv[0]);
        return 2;
    }
    moq_pico_wt_managed_cfg_t srv;
    moq_pico_wt_managed_cfg_init_sized(&srv, sizeof(srv));
    srv.alloc = moq_alloc_default();
    srv.perspective = MOQ_PERSPECTIVE_SERVER;
    srv.cert_path = argv[1];
    srv.key_path = argv[2];
    srv.on_pump = server_pump;
    srand((unsigned)getpid());
    /* Another process may hold the port. */
    moq_pico_wt_managed_t *server = NULL;
    for (int i = 0; i < PORT_ATTEMPTS && !server; i++) {
        srv.port = 18800 + (rand() % 400);
        if (moq_pico_wt_managed_create(&srv, &server) != MOQ_OK) server = NULL;
    }
    CHECK(server != NULL);
    if (!server) return 1;

    moq_pico_wt_managed_cfg_t cfg;
    moq_pico_wt_managed_cfg_init_sized(&cfg, sizeof(cfg));
    cfg.alloc = moq_alloc_default();
    cfg.perspective = MOQ_PERSPECTIVE_CLIENT;
    cfg.host = "127.0.0.1";
    cfg.port = srv.port;
    cfg.insecure_skip_verify = true;
    cfg.on_pump = client_pump;
    cfg.configure_quic = short_handshake;
    moq_pico_wt_managed_t *cli = NULL;
    CHECK(moq_pico_wt_managed_create(&cfg, &cli) == MOQ_OK);   /* blocks for the lookup */
    CHECK(lookups == 1);
    if (cli) {
        /* The handshake has its full timeout: SETUP completes. */
        for (int i = 0; i < 400; i++) {
            if (__atomic_load_n(&setups, __ATOMIC_ACQUIRE) > 0) break;
            if (moq_pico_wt_managed_is_fatal(cli)) break;
            moq_pico_wt_managed_wait(cli, 25000);
        }
        CHECK(__atomic_load_n(&setups, __ATOMIC_ACQUIRE) == 1);
        CHECK(!moq_pico_wt_managed_is_fatal(cli));
        CHECK(moq_pico_wt_managed_terminal_error(cli) == 0);
        moq_pico_wt_managed_stop(cli);
        moq_pico_wt_managed_destroy(cli);
    }
    moq_pico_wt_managed_stop(server);
    moq_pico_wt_managed_destroy(server);

    printf("%s: test_pico_wt_managed_slow_lookup\n", failures ? "FAIL" : "PASS");
    return failures ? 1 : 0;
}
