#include "model.h"
#include "net.h"
#include <errno.h>
#include <poll.h>
#include <stdarg.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/socket.h>
#include <unistd.h>
#define RETRY_MS 200
#define MAX_TRIES 10
#define PING_MS 500
typedef struct { int fd; unsigned seq; } Link;
static const char *role_name = "";
static int actor_id;
static uint64_t started_at;
static void signal_handler(int signal_number) { interrupted = signal_number; }
/* Клиент выводит только то, что получил от сервера в ходе обмена. */
static void say(const char *format, ...)
{
    char b[512];
    int n = snprintf(b, sizeof(b), "[%6llu ms] %s %d: ", (unsigned long long)(now_ms() - started_at), role_name, actor_id);
    va_list ap; va_start(ap, format);
    int m = vsnprintf(b + n, sizeof(b) - (size_t)n, format, ap); va_end(ap);
    size_t len = (size_t)n + (size_t)(m > 0 ? m : 0);
    if (len > sizeof(b) - 2) len = sizeof(b) - 2;
    b[len++] = '\n';
    if (write(STDOUT_FILENO, b, len) < 0) return;
}
enum { RPC_OK = 0, RPC_SHUTDOWN = 1, RPC_LOST = -1, RPC_SIGNAL = -2, RPC_EXPIRED = -3 };
static void copy_reason(const char *line, char *reason, size_t size)
{
    snprintf(reason, size, "%s", line + 2);
    reason[strcspn(reason, "\r\n")] = 0;
}
/* Запрос с номером: при отсутствии ответа повторяется. Сервер узнаёт повтор по номеру и
   повторно отправляет прежний ответ, не выполняя действие второй раз. */
static int rpc(Link *l, const char *body, Reply *out, char *reason, size_t reason_size, int tries)
{
    char msg[160];
    int len = snprintf(msg, sizeof(msg), "Q %u %s\n", ++l->seq, body);
    for (int attempt = 0; attempt < tries; ++attempt) {
        send(l->fd, msg, (size_t)len, MSG_NOSIGNAL);
        uint64_t until = now_ms() + RETRY_MS;
        for (;;) {
            uint64_t t = now_ms();
            if (t >= until) break;
            struct pollfd pf = { l->fd, POLLIN, 0 };
            int rc = poll(&pf, 1, (int)(until - t));
            if (rc < 0) {
                if (errno == EINTR) { if (interrupted) return RPC_SIGNAL; continue; }
                return RPC_LOST;
            }
            if (!rc) break;
            char buf[256];
            ssize_t n = recv(l->fd, buf, sizeof(buf) - 1, MSG_DONTWAIT);
            if (n < 0) { if (errno == ECONNREFUSED) pause_ms(10); continue; }
            buf[n] = 0;
            unsigned seq; Reply r;
            if (!strncmp(buf, "X ", 2)) { copy_reason(buf, reason, reason_size); return RPC_SHUTDOWN; }
            if (!strncmp(buf, "ERR session", 11)) return RPC_EXPIRED;
            if (!strncmp(buf, "ERR", 3)) { out->code = -2; return RPC_OK; }
            if (sscanf(buf, "R %u %d %d %d %d", &seq, &r.code, &r.value, &r.duration, &r.info) == 5 && seq == l->seq) {
                *out = r;
                return RPC_OK;
            }
        }
    }
    return RPC_LOST;
}
/* Ожидание без запросов: слушаем сообщение о завершении сервера. */
static int listen_for(Link *l, int milliseconds, char *reason, size_t reason_size)
{
    uint64_t until = now_ms() + (uint64_t)milliseconds;
    for (;;) {
        uint64_t t = now_ms();
        if (t >= until) return RPC_OK;
        struct pollfd pf = { l->fd, POLLIN, 0 };
        int rc = poll(&pf, 1, (int)(until - t));
        if (rc < 0) { if (errno == EINTR) return RPC_OK; return RPC_LOST; }
        if (!rc) return RPC_OK;
        char buf[256];
        ssize_t n = recv(l->fd, buf, sizeof(buf) - 1, MSG_DONTWAIT);
        if (n < 0) { if (errno == ECONNREFUSED) pause_ms(10); continue; }
        buf[n] = 0;
        if (!strncmp(buf, "X ", 2)) { copy_reason(buf, reason, reason_size); return RPC_SHUTDOWN; }
    }
}
/* Приготовление: сервер считает клиента отключённым, если тот долго молчит,
   поэтому во время ожидания повар периодически отправляет PING. */
static int cook_wait(Link *l, int milliseconds, char *reason, size_t reason_size)
{
    uint64_t until = now_ms() + (uint64_t)milliseconds;
    while (now_ms() < until) {
        if (interrupted) return RPC_SIGNAL;
        int slice = (int)(until - now_ms());
        if (slice > PING_MS) slice = PING_MS;
        int rc = listen_for(l, slice, reason, reason_size);
        if (rc != RPC_OK) return rc;
        if (now_ms() < until) {
            Reply ignored;
            rc = rpc(l, "PING", &ignored, reason, reason_size, MAX_TRIES);
            if (rc != RPC_OK) return rc;
        }
    }
    return RPC_OK;
}
static int cli_number(const char *s, int low, int high)
{
    char *end; errno = 0;
    long n = strtol(s, &end, 10);
    return !*s || errno || *end || n < low || n > high ? -1 : (int)n;
}
static void usage(const char *name)
{
    printf("Usage: %s --role visitor|waiter|cook --id N [--host ADDR] [--port N] [--connect-timeout MS]\n"
           "Defaults: --host 127.0.0.1 --port 5320 --connect-timeout 3000; ids start at 1 (UDP client)\n", name);
}
int main(int argc, char **argv)
{
    const char *host = "127.0.0.1";
    int port = 5320, role = -1, id = -1, connect_timeout = 3000;
    for (int i = 1; i < argc; ++i) {
        if (!strcmp(argv[i], "--help")) { usage(argv[0]); return 0; }
        if (i + 1 >= argc) { usage(argv[0]); return 2; }
        const char *key = argv[i], *value = argv[++i];
        if (!strcmp(key, "--host")) host = value;
        else if (!strcmp(key, "--port")) { port = cli_number(value, 1, 65535); if (port < 0) return 2; }
        else if (!strcmp(key, "--id")) { id = cli_number(value, 1, MAX_VISITORS); if (id < 0) return 2; }
        else if (!strcmp(key, "--connect-timeout")) { connect_timeout = cli_number(value, 100, 600000); if (connect_timeout < 0) return 2; }
        else if (!strcmp(key, "--role")) {
            role = !strcmp(value, "visitor") ? VISITOR : !strcmp(value, "waiter") ? WAITER : !strcmp(value, "cook") ? COOK : -1;
            if (role < 0) return 2;
        } else { usage(argv[0]); return 2; }
    }
    if (role < 0 || id < 0) { usage(argv[0]); return 2; }
    role_name = role == VISITOR ? "visitor" : role == WAITER ? "waiter" : "cook";
    actor_id = id;
    started_at = now_ms();
    struct sigaction sa;
    memset(&sa, 0, sizeof(sa));
    sa.sa_handler = signal_handler; sigemptyset(&sa.sa_mask);
    sigaction(SIGINT, &sa, NULL); sigaction(SIGTERM, &sa, NULL);
    Link link = { udp_client(host, port), 0 };
    if (link.fd < 0) { say("cannot create a socket for %s:%d", host, port); return 3; }
    char reason[64] = "", request[96];
    Reply rep = {0, 0, 0, 0};
    snprintf(request, sizeof(request), "HELLO %s %d %d", role_name, id, (int)getpid());
    int rc = rpc(&link, request, &rep, reason, sizeof(reason), connect_timeout / RETRY_MS + 1);
    if (rc == RPC_SIGNAL) { close(link.fd); return 128 + interrupted; }
    if (rc != RPC_OK || rep.code < 0) {
        say(rc == RPC_OK ? "server refused the registration (id busy or out of range)" : "no answer from %s:%d", host, port);
        close(link.fd);
        return rc == RPC_OK ? 1 : 3;
    }
    say("registered at %s:%d (UDP)", host, port);
    int status = 0, job = -1, arrived = role == VISITOR && rep.value == 1;
    uint64_t arrival = now_ms() + (uint64_t)rep.duration;
    if (role == VISITOR && arrived) say("returned to restaurant, order already placed");
    for (;;) {
        if (interrupted) { status = 128 + interrupted; say("interrupted, disconnecting"); break; }
        if (role == VISITOR) {
            if (!arrived && now_ms() >= arrival) {
                rc = rpc(&link, "REQ 1 0", &rep, reason, sizeof(reason), MAX_TRIES);
                if (rc == RPC_OK && rep.code >= 0) { arrived = 1; say("arrived and placed order"); }
            } else rc = rpc(&link, "REQ 2 0", &rep, reason, sizeof(reason), MAX_TRIES);
            if (rc == RPC_OK && rep.code == 2) {
                say(rep.value == 5 ? "received the order, leaving" : "order canceled, leaving without service");
                break;
            }
        } else if (role == WAITER) {
            rc = rpc(&link, "REQ 3 0", &rep, reason, sizeof(reason), MAX_TRIES);
            if (rc == RPC_OK && rep.value == 1) say("accepted order %d", rep.info);
            if (rc == RPC_OK && rep.value == 2) say("handed order %d to its visitor", rep.info);
            if (rc == RPC_OK && rep.value == 3) say("took over order %d from a disconnected waiter", rep.info);
            if (rc == RPC_OK && rep.code == 2) { say("all orders closed"); break; }
        } else if (job < 0) {
            rc = rpc(&link, "REQ 4 0", &rep, reason, sizeof(reason), MAX_TRIES);
            if (rc == RPC_OK && rep.code == 2) { say("no more work"); break; }
            if (rc == RPC_OK && rep.code == 1) {
                job = rep.value;
                say("took job %d for order %d, cooking %d ms", job, rep.info, rep.duration);
                rc = cook_wait(&link, rep.duration, reason, sizeof(reason));
            }
        } else {
            snprintf(request, sizeof(request), "REQ 5 %d", job);
            rc = rpc(&link, request, &rep, reason, sizeof(reason), MAX_TRIES);
            if (rc == RPC_OK && rep.code == 1) { say("finished job %d", job); job = -1; }
        }
        if (rc == RPC_SHUTDOWN) { say("server finished: %s", reason); break; }
        if (rc == RPC_LOST) { say("no answer from the server, giving up"); status = 3; break; }
        if (rc == RPC_EXPIRED) { say("session was closed by the server (silence timeout)"); status = 3; break; }
        if (rc == RPC_SIGNAL) continue;
        if (rc == RPC_OK && rep.code < 0) { say("server stopped or rejected the request (code %d)", rep.code); status = rep.code == -1 ? 0 : 1; break; }
        pause_ms(3);
    }
    if (status != 3 && rc != RPC_SHUTDOWN && rc != RPC_EXPIRED) {
        Reply ignored;
        char ignored_reason[16];
        rpc(&link, "REQ 6 0", &ignored, ignored_reason, sizeof(ignored_reason), 3);
    }
    close(link.fd);
    return status;
}
