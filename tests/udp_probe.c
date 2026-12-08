/* Вспомогательная программа тестов: отправляет датаграммы одним сокетом (один адрес
   отправителя) и печатает ответ на каждую либо TIMEOUT. Использование: udp_probe ПОРТ СООБЩЕНИЕ... */
#include "net.h"
#include <poll.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/socket.h>
#include <unistd.h>
int main(int argc, char **argv)
{
    if (argc < 3) return 2;
    int fd = udp_client("127.0.0.1", atoi(argv[1]));
    if (fd < 0) return 3;
    for (int i = 2; i < argc; ++i) {
        char msg[600], reply[600];
        int len = snprintf(msg, sizeof(msg), "%s\n", argv[i]);
        send(fd, msg, (size_t)len, 0);
        struct pollfd pf = { fd, POLLIN, 0 };
        ssize_t n = poll(&pf, 1, 1000) > 0 ? recv(fd, reply, sizeof(reply) - 1, MSG_DONTWAIT) : -1;
        if (n < 0) { puts("TIMEOUT"); continue; }
        reply[n] = 0;
        reply[strcspn(reply, "\r\n")] = 0;
        puts(reply);
    }
    close(fd);
    return 0;
}
