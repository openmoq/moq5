/*
 * Say when a program ends without ever having had a session. Connecting is
 * asynchronous, so moq_endpoint_connect() succeeding is no proof of one.
 */
#ifndef MOQ_EXAMPLE_CONNECT_H
#define MOQ_EXAMPLE_CONNECT_H

#include <moq/endpoint.h>

#include <stdbool.h>
#include <stdio.h>

/* Whether the endpoint reached a session; if not, why goes to stderr. */
static inline bool moq_example_had_session(const moq_endpoint_t *ep, const char *url)
{
    if (moq_endpoint_negotiated_version(ep) != 0) return true;
    moq_endpoint_terminal_t t = { .struct_size = sizeof(t) };
    const char *why = "no answer";
    if (moq_endpoint_get_terminal(ep, &t, sizeof(t)) == MOQ_OK) {
        if (t.reason == MOQ_ENDPOINT_TERMINAL_TLS_CERTIFICATE)
            why = "its certificate was not accepted";
        else if (t.reason == MOQ_ENDPOINT_TERMINAL_TLS)
            why = "the TLS handshake failed";
        else if (t.reason == MOQ_ENDPOINT_TERMINAL_PROTOCOL)
            why = "the session was refused";
    }
    fprintf(stderr, "could not connect to %s: %s\n", url, why);
    return false;
}

#endif
