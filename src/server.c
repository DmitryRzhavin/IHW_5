#include "model.h"
#include "net.h"
#include <errno.h>
#include <fcntl.h>
#include <netinet/in.h>
#include <poll.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/socket.h>
#include <unistd.h>
#define MAX_SESSIONS 256
#define MAX_WATCHERS 64
#define RING 100
#define GRACE_MS 2000
#define WATCHER_TIMEOUT_MS 5000
/* UDP не имеет соединений, поэтому участник определяется адресом отправителя.
   Сессия хранит последний номер запроса и ответ на него: повтор запроса получает
   тот же ответ, и действие в модели не выполняется второй раз. */
typedef struct {
    int active, helloed, role, id;
    struct sockaddr_in addr;
    unsigned last_seq;
    char reply[128];
    uint64_t seen;
} Session;
typedef struct {
    int active;
    struct sockaddr_in addr;
    char name[48];
    uint64_t seen;
} Watcher;
static Session sessions[MAX_SESSIONS];
static Watcher watchers[MAX_WATCHERS];
static char ring[RING][512];
static unsigned ring_no[RING], event_counter;
static int ring_start, ring_count, observer_count, udp_fd, client_timeout_ms = 3000;
static Model model;
static void signal_handler(int signal_number) { interrupted = signal_number; }
static void send_to(const struct sockaddr_in *to, const char *text, size_t length)
{
    sendto(udp_fd, text, length, MSG_DONTWAIT, (const struct sockaddr *)to, sizeof(*to));
}
static void send_text(const struct sockaddr_in *to, const char *text) { send_to(to, text, strlen(text)); }
static int same_peer(const struct sockaddr_in *a, const struct sockaddr_in *b)
{
    return a->sin_addr.s_addr == b->sin_addr.s_addr && a->sin_port == b->sin_port;
}
static void to_watchers(const char *text, size_t length)
{
    for (int i = 0; i < MAX_WATCHERS; ++i)
        if (watchers[i].active) send_to(&watchers[i].addr, text, length);
}
/* Каждое событие кухни получает номер, попадает в журнал, на экран и всем наблюдателям. */
static void on_event(const char *line, size_t length)
{
    int slot = (ring_start + ring_count) % RING;
    if (ring_count == RING) ring_start = (ring_start + 1) % RING; else ++ring_count;
    size_t n = length && line[length - 1] == '\n' ? length - 1 : length;
    if (n >= sizeof(ring[0])) n = sizeof(ring[0]) - 1;
    memcpy(ring[slot], line, n); ring[slot][n] = 0;
    ring_no[slot] = event_counter++;
    char b[640];
    int k = snprintf(b, sizeof(b), "E %u %s\n", ring_no[slot], ring[slot]);
    to_watchers(b, (size_t)k);
}
static void close_session(Session *s)
{
    if (s->helloed) model_drop(&model, s->role, s->id);
    memset(s, 0, sizeof(*s));
}
static void drop_watcher(Watcher *w)
{
    char name[48];
    snprintf(name, sizeof(name), "%s", w->name);
    memset(w, 0, sizeof(*w));
    --observer_count;
    event(&model, "OBSERVER_LEAVE name=%s observers=%d", name, observer_count);
}
static Session *find_session(const struct sockaddr_in *from)
{
    for (int i = 0; i < MAX_SESSIONS; ++i)
        if (sessions[i].active && same_peer(&sessions[i].addr, from)) return &sessions[i];
    return NULL;
}
static void answer(Session *s, unsigned seq, Reply r)
{
    int n = snprintf(s->reply, sizeof(s->reply), "R %u %d %d %d %d\n", seq, r.code, r.value, r.duration, r.info);
    s->last_seq = seq;
    send_to(&s->addr, s->reply, (size_t)n);
}
static void handle_watch(const char *line, const struct sockaddr_in *from)
{
    char name[48];
    if (sscanf(line + 1, " %47s", name) != 1) return;
    Watcher *w = NULL, *spare = NULL;
    for (int i = 0; i < MAX_WATCHERS; ++i) {
        if (watchers[i].active && same_peer(&watchers[i].addr, from)) w = &watchers[i];
        if (!watchers[i].active && !spare) spare = &watchers[i];
    }
    if (line[0] == 'L') { if (w) drop_watcher(w); return; }
    if (w) { w->seen = now_ms(); return; }
    if (!spare) { send_text(from, "ERR full\n"); return; }
    spare->active = 1; spare->addr = *from; spare->seen = now_ms();
    snprintf(spare->name, sizeof(spare->name), "%s", name);
    ++observer_count;
    char b[640];
    int k = snprintf(b, sizeof(b), "W visitors=%d waiters=%d cooks=%d unit_ms=%d\n",
        model.config.visitor_count, model.config.waiter_count, model.config.cook_count, model.config.unit_ms);
    send_to(from, b, (size_t)k);
    for (int i = 0; i < ring_count; ++i) {
        int slot = (ring_start + i) % RING;
        k = snprintf(b, sizeof(b), "E %u %s\n", ring_no[slot], ring[slot]);
        send_to(from, b, (size_t)k);
    }
    event(&model, "OBSERVER_JOIN name=%s observers=%d", spare->name, observer_count);
}
static void handle_request(const char *line, const struct sockaddr_in *from)
{
    unsigned seq;
    char verb[16];
    if (sscanf(line, "Q %u %15s", &seq, verb) != 2) { send_text(from, "ERR protocol\n"); return; }
    Session *s = find_session(from);
    if (!s) {
        if (strcmp(verb, "HELLO")) { send_text(from, "ERR session\n"); return; }
        if (seq != 1) return;
        for (int i = 0; i < MAX_SESSIONS && !s; ++i) if (!sessions[i].active) s = &sessions[i];
        if (!s) { send_text(from, "ERR full\n"); return; }
        memset(s, 0, sizeof(*s));
        s->active = 1; s->addr = *from;
    } else {
        if (seq == s->last_seq && s->reply[0]) { s->seen = now_ms(); send_text(from, s->reply); return; }
        if (seq != s->last_seq + 1) return;
    }
    s->seen = now_ms();
    Reply r = {0, 0, 0, 0};
    if (!strcmp(verb, "HELLO")) {
        char word[16];
        int id = 0, pid = 0;
        if (s->helloed || sscanf(line, "Q %*u HELLO %15s %d %d", word, &id, &pid) != 3) {
            send_text(from, "ERR protocol\n");
            if (!s->helloed) close_session(s);
            return;
        }
        int role = !strcmp(word, "visitor") ? VISITOR : !strcmp(word, "waiter") ? WAITER :
            !strcmp(word, "cook") ? COOK : -1;
        if (role < 0) { send_text(from, "ERR role\n"); close_session(s); return; }
        r = model_apply(&model, (Request){HELLO, role, id - 1, pid});
        if (r.code < 0) {
            char b[64];
            int k = snprintf(b, sizeof(b), "R %u %d 0 0 0\n", seq, r.code);
            send_to(from, b, (size_t)k);
            close_session(s);
            return;
        }
        s->helloed = 1; s->role = role; s->id = id - 1;
        answer(s, seq, r);
    } else if (!strcmp(verb, "REQ") && s->helloed) {
        int action, value;
        if (sscanf(line, "Q %*u REQ %d %d", &action, &value) != 2 || action <= HELLO || action > BYE) {
            send_text(from, "ERR protocol\n");
            return;
        }
        r = model_apply(&model, (Request){action, s->role, s->id, value});
        answer(s, seq, r);
        if (action == BYE) close_session(s);
    } else if (!strcmp(verb, "PING") && s->helloed) {
        answer(s, seq, r);
    } else {
        send_text(from, "ERR protocol\n");
    }
}
static void handle_datagram(char *buf, size_t n, const struct sockaddr_in *from)
{
    buf[n] = 0;
    while (n && (buf[n - 1] == '\n' || buf[n - 1] == '\r')) buf[--n] = 0;
    if ((buf[0] == 'W' || buf[0] == 'L') && buf[1] == ' ') handle_watch(buf, from);
    else if (buf[0] == 'Q' && buf[1] == ' ') handle_request(buf, from);
    else send_text(from, "ERR protocol\n");
}
static void expire_peers(void)
{
    uint64_t now = now_ms();
    for (int i = 0; i < MAX_SESSIONS; ++i) {
        Session *s = &sessions[i];
        if (s->active && now - s->seen > (uint64_t)client_timeout_ms) {
            if (s->helloed) event(&model, "CLIENT_TIMEOUT role=%d id=%d", s->role, s->id + 1);
            close_session(s);
        }
    }
    for (int i = 0; i < MAX_WATCHERS; ++i)
        if (watchers[i].active && now - watchers[i].seen > WATCHER_TIMEOUT_MS) drop_watcher(&watchers[i]);
}
static void status_line(void)
{
    int count[3] = {0, 0, 0}, running = 0;
    for (int r = 0; r < 3; ++r) for (int i = 0; i < MAX_VISITORS; ++i) count[r] += model.connected[r][i];
    for (int i = 0; i < MAX_WORKERS; ++i) running += model.cook_job[i] >= 0;
    char b[512];
    int n = snprintf(b, sizeof(b),
        "S t=%llu arrived=%d accepted=%d delivered=%d/%d canceled=%d queued=%d ready=%d cooking=%d visitors=%d waiters=%d cooks=%d observers=%d\n",
        (unsigned long long)(now_ms() - model.epoch_ms), model.arrived, model.accepted, model.delivered,
        model.config.visitor_count, model.canceled, model.queued, model.ready, running,
        count[0], count[1], count[2], observer_count);
    to_watchers(b, (size_t)n);
}
static int participants(void)
{
    int n = 0;
    for (int i = 0; i < MAX_SESSIONS; ++i) n += sessions[i].active && sessions[i].helloed;
    return n;
}
static int cli_number(const char *s, int low, int high)
{
    char *end; errno = 0;
    long n = strtol(s, &end, 10);
    return !*s || errno || *end || n < low || n > high ? -1 : (int)n;
}
static void usage(const char *name)
{
    printf("Usage: %s [--host ADDR] [--port 1..65535] [--config FILE] [--unit-ms 1..10000]\n"
           "          [--timeout 1..86400] [--client-timeout 500..60000] [--log FILE|--no-log]\n"
           "Defaults: --host 127.0.0.1 --port 5320 --config configs/demo.conf --timeout 300\n"
           "          --client-timeout 3000 (UDP server)\n", name);
}
int main(int argc, char **argv)
{
    const char *host = "127.0.0.1", *config_path = "configs/demo.conf", *log_path = "kitchen.log";
    int port = 5320, unit = 0, timeout = 300;
    for (int i = 1; i < argc; ++i) {
        if (!strcmp(argv[i], "--help")) { usage(argv[0]); return 0; }
        if (!strcmp(argv[i], "--no-log")) { log_path = NULL; continue; }
        if (i + 1 >= argc) { usage(argv[0]); return 2; }
        const char *key = argv[i], *value = argv[++i];
        if (!strcmp(key, "--host")) host = value;
        else if (!strcmp(key, "--config")) config_path = value;
        else if (!strcmp(key, "--log")) log_path = value;
        else if (!strcmp(key, "--port")) { port = cli_number(value, 1, 65535); if (port < 0) return 2; }
        else if (!strcmp(key, "--unit-ms")) { unit = cli_number(value, 1, 10000); if (unit < 0) return 2; }
        else if (!strcmp(key, "--timeout")) { timeout = cli_number(value, 1, 86400); if (timeout < 0) return 2; }
        else if (!strcmp(key, "--client-timeout")) { client_timeout_ms = cli_number(value, 500, 60000); if (client_timeout_ms < 0) return 2; }
        else { usage(argv[0]); return 2; }
    }
    Config config;
    if (config_load_file(config_path, &config)) return 2;
    if (unit) config.unit_ms = unit;
    struct sigaction sa;
    memset(&sa, 0, sizeof(sa));
    sa.sa_handler = signal_handler; sigemptyset(&sa.sa_mask);
    sigaction(SIGINT, &sa, NULL); sigaction(SIGTERM, &sa, NULL);
    udp_fd = udp_server(host, port);
    if (udp_fd < 0) { fprintf(stderr, "Cannot bind UDP %s:%d: %s\n", host, port, strerror(errno)); return 1; }
    if (log_path) {
        log_fd = open(log_path, O_WRONLY | O_CREAT | O_APPEND, 0644);
        if (log_fd < 0) { perror(log_path); close(udp_fd); return 1; }
    }
    model_init(&model, &config);
    event_hook = on_event;
    event(&model, "SERVER listening=udp://%s:%d visitors=%d waiters=%d cooks=%d",
        host, port, config.visitor_count, config.waiter_count, config.cook_count);
    uint64_t deadline = now_ms() + (uint64_t)timeout * 1000, next_status = now_ms() + 1000, finished_at = 0;
    int status = 0;
    for (;;) {
        struct pollfd pf = { udp_fd, POLLIN, 0 };
        poll(&pf, 1, 5);
        if (interrupted) {
            model.stop = 1; model.signal_number = interrupted;
            status = interrupted == SIGINT ? 130 : 143;
            break;
        }
        if (now_ms() >= deadline) {
            model.stop = 1; model.signal_number = 1; status = 1;
            event(&model, "TIMEOUT seconds=%d", timeout);
            break;
        }
        for (int guard = 0; guard < 1024; ++guard) {
            char buf[1024];
            struct sockaddr_in from;
            socklen_t len = sizeof(from);
            ssize_t n = recvfrom(udp_fd, buf, sizeof(buf) - 1, MSG_DONTWAIT, (struct sockaddr *)&from, &len);
            if (n < 0) break;
            handle_datagram(buf, (size_t)n, &from);
        }
        expire_peers();
        model_tick(&model);
        if (model_check(&model)) {
            event(&model, "INVARIANT_FAILURE");
            model.stop = 1; model.signal_number = 1; status = 1;
            break;
        }
        if (now_ms() >= next_status) { status_line(); next_status += 1000; }
        if (model.finished == config.visitor_count) {
            if (!finished_at) finished_at = now_ms();
            if (!participants() || now_ms() > finished_at + GRACE_MS) break;
        }
    }
    model_summary(&model);
    /* Сообщение о завершении отправляется всем, трижды: UDP не гарантирует доставку. */
    const char *reason = status == 0 ? "normal" : status == 1 ? "failure" : "interrupted";
    char bye[64];
    int k = snprintf(bye, sizeof(bye), "X %s\n", reason);
    for (int round = 0; round < 3; ++round) {
        for (int i = 0; i < MAX_SESSIONS; ++i) if (sessions[i].active) send_to(&sessions[i].addr, bye, (size_t)k);
        for (int i = 0; i < MAX_WATCHERS; ++i) if (watchers[i].active) send_to(&watchers[i].addr, bye, (size_t)k);
        pause_ms(20);
    }
    event_hook = NULL;
    close(udp_fd);
    if (log_fd >= 0) close(log_fd);
    return status;
}
