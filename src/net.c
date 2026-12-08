#include "net.h"
#include <fcntl.h>
#include <netdb.h>
#include <stdio.h>
#include <string.h>
#include <sys/socket.h>
#include <unistd.h>
int net_set_nonblocking(int fd)
{
    int flags = fcntl(fd, F_GETFL, 0);
    return flags < 0 ? -1 : fcntl(fd, F_SETFL, flags | O_NONBLOCK);
}
static struct addrinfo *resolve(const char *host, int port, int passive)
{
    struct addrinfo hints, *list = NULL;
    char service[16];
    memset(&hints, 0, sizeof(hints));
    hints.ai_family = AF_INET; hints.ai_socktype = SOCK_DGRAM;
    hints.ai_flags = passive ? AI_PASSIVE : 0;
    snprintf(service, sizeof(service), "%d", port);
    return getaddrinfo(host, service, &hints, &list) ? NULL : list;
}
int udp_server(const char *host, int port)
{
    struct addrinfo *list = resolve(host, port, 1), *p;
    int fd = -1;
    for (p = list; p; p = p->ai_next) {
        fd = socket(p->ai_family, p->ai_socktype, p->ai_protocol);
        if (fd < 0) continue;
        if (!bind(fd, p->ai_addr, p->ai_addrlen) && !net_set_nonblocking(fd)) break;
        close(fd); fd = -1;
    }
    freeaddrinfo(list);
    return fd;
}
int udp_client(const char *host, int port)
{
    struct addrinfo *list = resolve(host, port, 0), *p;
    int fd = -1;
    for (p = list; p; p = p->ai_next) {
        fd = socket(p->ai_family, p->ai_socktype, p->ai_protocol);
        if (fd < 0) continue;
        if (!connect(fd, p->ai_addr, p->ai_addrlen)) break;
        close(fd); fd = -1;
    }
    freeaddrinfo(list);
    return fd;
}
