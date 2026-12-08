#ifndef NET_H
#define NET_H
/* Вспомогательные функции для UDP-сокетов (только IPv4). */
int net_set_nonblocking(int fd);
/* Сокет сервера: привязан к адресу и порту, неблокирующий. -1 при ошибке. */
int udp_server(const char *host, int port);
/* Сокет клиента: connect() фиксирует адрес сервера, пакеты чужих адресов отбрасываются. */
int udp_client(const char *host, int port);
#endif
