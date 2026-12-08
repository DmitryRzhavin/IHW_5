#include "model.h"
#include "net.h"
#include <errno.h>
#include <poll.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/socket.h>
#include <unistd.h>
#define SILENCE_MS 3000
static void signal_handler(int signal_number) { interrupted = signal_number; }
static void out(const char *prefix, const char *text)
{
    char b[704];
    int n = snprintf(b, sizeof(b), "%s%s\n", prefix, text);
    if (n > 0 && write(STDOUT_FILENO, b, (size_t)n) < 0) return;
}
static int cli_number(const char *s, int low, int high)
{
    char *end; errno = 0;
    long n = strtol(s, &end, 10);
    return !*s || errno || *end || n < low || n > high ? -1 : (int)n;
}
static void usage(const char *name)
{
    printf("Usage: %s [--host ADDR] [--port N] [--name NAME] [--connect-timeout MS]\n"
           "Defaults: --host 127.0.0.1 --port 5320 --name observer (UDP observer)\n", name);
}
int main(int argc, char **argv)
{
    const char *host = "127.0.0.1", *name = "observer";
    int port = 5320, connect_timeout = 3000;
    for (int i = 1; i < argc; ++i) {
        if (!strcmp(argv[i], "--help")) { usage(argv[0]); return 0; }
        if (i + 1 >= argc) { usage(argv[0]); return 2; }
        const char *key = argv[i], *value = argv[++i];
        if (!strcmp(key, "--host")) host = value;
        else if (!strcmp(key, "--name")) {
            if (strlen(value) == 0 || strlen(value) > 40 || strpbrk(value, " \t\r\n")) return 2;
            name = value;
        }
        else if (!strcmp(key, "--port")) { port = cli_number(value, 1, 65535); if (port < 0) return 2; }
        else if (!strcmp(key, "--connect-timeout")) { connect_timeout = cli_number(value, 100, 600000); if (connect_timeout < 0) return 2; }
        else { usage(argv[0]); return 2; }
    }
    struct sigaction sa;
    memset(&sa, 0, sizeof(sa));
    sa.sa_handler = signal_handler; sigemptyset(&sa.sa_mask);
    sigaction(SIGINT, &sa, NULL); sigaction(SIGTERM, &sa, NULL);
    int fd = udp_client(host, port);
    if (fd < 0) { out("", "observer: cannot create a socket"); return 3; }
    char request[96];
    snprintf(request, sizeof(request), "W %s\n", name);
    uint64_t started = now_ms(), last_tx = 0, last_rx = 0;
    long expected = -1;
    int status = 0;
    for (;;) {
        uint64_t now = now_ms();
        if (interrupted) {
            status = 128 + interrupted;
            out("", "observer: disconnecting");
            snprintf(request, sizeof(request), "L %s\n", name);
            send(fd, request, strlen(request), MSG_NOSIGNAL);
            break;
        }
        /* Подписка повторяется до первого ответа, затем служит сигналом «наблюдатель жив». */
        if (!last_tx || now - last_tx >= (last_rx ? 1000u : 200u)) {
            send(fd, request, strlen(request), MSG_NOSIGNAL);
            last_tx = now;
        }
        if (!last_rx && now - started > (uint64_t)connect_timeout) { out("", "observer: no answer from the kitchen server"); status = 3; break; }
        if (last_rx && now - last_rx > SILENCE_MS) { out("", "observer: connection to server lost"); status = 3; break; }
        struct pollfd pf = { fd, POLLIN, 0 };
        int rc = poll(&pf, 1, 100);
        if (rc <= 0) continue;
        char line[704];
        ssize_t n = recv(fd, line, sizeof(line) - 1, MSG_DONTWAIT);
        if (n < 0) { if (errno == ECONNREFUSED) pause_ms(20); continue; }
        line[n] = 0;
        line[strcspn(line, "\r\n")] = 0;
        last_rx = now_ms();
        if (!strncmp(line, "W ", 2)) out("== kitchen connected: ", line + 2);
        else if (!strncmp(line, "E ", 2)) {
            char *text = strchr(line + 2, ' ');
            long number = strtol(line + 2, NULL, 10);
            if (!text) continue;
            if (expected >= 0 && number < expected) continue;
            if (expected >= 0 && number > expected) {
                char note[96];
                snprintf(note, sizeof(note), "observer: %ld event(s) missed (datagrams lost)", number - expected);
                out("!! ", note);
            }
            expected = number + 1;
            out("", text + 1);
        }
        else if (!strncmp(line, "S ", 2)) out("---- STATUS ", line + 2);
        else if (!strncmp(line, "X ", 2)) { out("== kitchen closed: ", line + 2); break; }
        else if (!strncmp(line, "ERR", 3)) { out("observer: rejected: ", line); status = 1; break; }
    }
    close(fd);
    return status;
}
